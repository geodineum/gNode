//! Out-of-Process Ed25519-Verified Extension Supervisor (`gnode-ext-ipc-v1`).
//!
//! Isolates signed extensions outside `gnode-daemon`'s address space so an
//! extension bug, panic, recursive macro, stack overflow, or OOM cannot crash
//! or bloat the core daemon — while keeping **zero `unsafe` Rust** in `gNode`.
//!
//! ## Security Guarantees
//! 1. **Strict Ed25519 Verification**: Every extension directory is verified
//!    against `AUTHOR_PUBKEY` (format-version 2: `extension.yaml` + exact
//!    SHA-256 of the worker binary + Lua libs) using `verify_strict`.
//! 2. **TOCTOU Elimination**: Verified binary bytes are staged into a private
//!    daemon-owned `0700` directory with `0500` permissions (read + exec only),
//!    re-hashed, and executed ONLY from that immutable staged copy.
//! 3. **Kernel Resource Ceilings**: Workers launch under `/usr/bin/prlimit`
//!    (`--as`, `--stack=4194304`, `--nofile`, `--core=0`, plus `--cpu` on
//!    `oneshot` workers; `persistent` workers rely on per-request `timeout_ms`
//!    so cumulative CPU never kills healthy long-lived traffic) clamped
//!    against hard daemon ceilings (`WorkerLimits::clamped`).
//! 4. **Zero Credential Leakage**: `Command::env_clear()` strips every daemon
//!    environment variable (`VALKEY_PASSWORD`, `GNODE_REDIS_AUTH`, HMAC keys);
//!    workers receive ONLY `GNODE_EXT_NAME` and `GNODE_EXT_PROTOCOL`.
//! 5. **Anti-Shadowing**: Extensions cannot register or override any core
//!    command name or any command already owned by another extension.
//! 6. **Hard Timeout + Circuit Breaker**: Hung, crashed, OOM-killed, or
//!    oversized-output workers are `SIGKILL`'d and reaped cleanly; consecutive
//!    failures trip a per-extension circuit breaker to prevent crash-loop DoS.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command as ProcessCommand, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use log::{info, warn};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::daemon::Command;
use crate::ext_author::{AuthorKeyEntry, AUTHOR_KEYSET, AUTHOR_PUBKEY};
use crate::ext_verify::{
    require_pq_from_env, verify_worker_extension_with_key, verify_worker_extension_with_keyset,
    VerifiedWorkerExtension, WorkerLimits, WorkerMode,
};
use crate::integration::handlers::types::CommandResult;

/// IPC protocol version string carried on every stdin/stdout NDJSON frame.
pub const EXT_IPC_PROTOCOL: &str = "gnode-ext-ipc-v1";
/// Fixed stack limit for out-of-process worker binaries (4 MiB).
const WORKER_STACK_BYTES: u64 = 4 * 1024 * 1024;
/// Maximum stderr bytes retained per worker invocation/crash for diagnostics.
const WORKER_STDERR_CAP: u64 = 4096;
/// Default consecutive crashes/timeouts before opening the circuit breaker.
pub const DEFAULT_CIRCUIT_THRESHOLD: u32 = 3;
/// Default circuit-breaker cooldown duration before allowing a recovery probe.
pub const DEFAULT_CIRCUIT_COOLDOWN: Duration = Duration::from_secs(10);

/// Wire request frame written to a worker's `stdin` (single NDJSON line).
#[derive(Debug, Serialize)]
struct IpcRequest<'a> {
    protocol: &'static str,
    id: &'a str,
    command: &'a str,
    site_id: &'a str,
    node_id: &'a str,
    parameters: &'a Value,
}

/// Wire response frame read from a worker's `stdout` (single NDJSON line).
#[derive(Debug, Deserialize)]
struct IpcResponse {
    #[serde(default)]
    id: String,
    status: String,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<String>,
}

/// Read one `\n`-delimited frame from `reader` without ever allocating more
/// than `max_bytes + 1` bytes (prevents worker stdout OOM against daemon).
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, String> {
    let mut buf = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .map_err(|e| format!("worker stdout read error: {}", e))?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| format!("worker stdout invalid UTF-8: {}", e));
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(pos) > max_bytes {
                return Err(format!(
                    "worker output exceeds {} byte limit",
                    max_bytes
                ));
            }
            buf.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            if buf.ends_with(b"\r") {
                buf.pop();
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| format!("worker stdout invalid UTF-8: {}", e));
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > max_bytes {
            return Err(format!(
                "worker output exceeds {} byte limit",
                max_bytes
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

struct LivePersistentWorker {
    child: Child,
    stdin: ChildStdin,
    resp_rx: mpsc::Receiver<Result<String, String>>,
    _stdout_thread: JoinHandle<()>,
    _stderr_thread: JoinHandle<()>,
}

impl LivePersistentWorker {
    fn kill_and_reap(mut self) {
        drop(self.stdin);
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct CircuitState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

struct ConcurrencyPermit<'a> {
    slots: &'a (Mutex<usize>, Condvar),
}

impl<'a> ConcurrencyPermit<'a> {
    fn acquire(
        slots: &'a (Mutex<usize>, Condvar),
        max: usize,
        deadline: Instant,
        ext_name: &str,
    ) -> Result<Self, String> {
        let (lock, cvar) = slots;
        let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *active >= max {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return Err(format!(
                    "extension '{}' concurrency limit ({}) exhausted",
                    ext_name, max
                ));
            };
            let (guard, timeout) = cvar
                .wait_timeout(active, rem)
                .unwrap_or_else(|e| e.into_inner());
            active = guard;
            if timeout.timed_out() && *active >= max {
                return Err(format!(
                    "extension '{}' concurrency limit ({}) exhausted",
                    ext_name, max
                ));
            }
        }
        *active += 1;
        Ok(Self { slots })
    }
}

impl Drop for ConcurrencyPermit<'_> {
    fn drop(&mut self) {
        let (lock, cvar) = self.slots;
        let mut active = lock.lock().unwrap_or_else(|e| e.into_inner());
        *active = active.saturating_sub(1);
        cvar.notify_one();
    }
}

struct SupervisedExtension {
    name: String,
    version: String,
    description: String,
    staged_binary: PathBuf,
    sha256_hex: String,
    mode: WorkerMode,
    commands: Vec<String>,
    limits: WorkerLimits,
    circuit_threshold: u32,
    circuit_cooldown: Duration,
    live: Mutex<Option<LivePersistentWorker>>,
    oneshot_slots: (Mutex<usize>, Condvar),
    circuit: Mutex<CircuitState>,
    requests_total: AtomicU64,
    requests_ok: AtomicU64,
    requests_failed: AtomicU64,
    crashes: AtomicU64,
    timeouts: AtomicU64,
    restarts: AtomicU64,
}

impl SupervisedExtension {
    fn build_worker_command(&self) -> ProcessCommand {
        let as_bytes = self.limits.max_memory_mb.saturating_mul(1024 * 1024);
        let mut cmd = if Path::new("/usr/bin/prlimit").is_file() {
            let mut c = ProcessCommand::new("/usr/bin/prlimit");
            c.arg(format!("--as={}", as_bytes));
            c.arg(format!("--stack={}", WORKER_STACK_BYTES));
            // RLIMIT_CPU is cumulative over the entire process lifetime, so applying
            // it to persistent workers kills healthy workers after normal traffic.
            // Persistent workers are bounded per-request by `timeout_ms` instead.
            if matches!(self.mode, WorkerMode::Oneshot) {
                c.arg(format!("--cpu={}", self.limits.max_cpu_secs));
            }
            c.arg(format!("--nofile={}", self.limits.max_fds));
            c.args(["--core=0", "--"]);
            c.arg(&self.staged_binary);
            c
        } else {
            ProcessCommand::new(&self.staged_binary)
        };

        // Strip EVERY parent environment variable (ValKey passwords, HMAC keys, etc.).
        cmd.env_clear()
            .env("GNODE_EXT_NAME", &self.name)
            .env("GNODE_EXT_PROTOCOL", EXT_IPC_PROTOCOL)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd
    }

    fn check_circuit(&self) -> Result<(), String> {
        let mut c = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(until) = c.open_until {
            let now = Instant::now();
            if now < until {
                let rem_ms = until.duration_since(now).as_millis();
                return Err(format!(
                    "extension '{}' circuit breaker is open ({}ms remaining after {} consecutive failures)",
                    self.name, rem_ms, c.consecutive_failures
                ));
            }
            // Cooldown elapsed: allow a half-open recovery probe.
            c.open_until = None;
        }
        Ok(())
    }

    fn record_success(&self) {
        self.requests_ok.fetch_add(1, Ordering::Relaxed);
        let mut c = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        c.consecutive_failures = 0;
        c.open_until = None;
    }

    fn record_fault(&self, is_timeout: bool) {
        self.requests_failed.fetch_add(1, Ordering::Relaxed);
        if is_timeout {
            self.timeouts.fetch_add(1, Ordering::Relaxed);
        } else {
            self.crashes.fetch_add(1, Ordering::Relaxed);
        }
        let mut c = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        c.consecutive_failures = c.consecutive_failures.saturating_add(1);
        if c.consecutive_failures >= self.circuit_threshold {
            c.open_until = Some(Instant::now() + self.circuit_cooldown);
            warn!(
                "Extension '{}' circuit breaker OPEN for {:?} after {} consecutive worker faults",
                self.name, self.circuit_cooldown, c.consecutive_failures
            );
        }
    }

    fn spawn_persistent(&self) -> Result<LivePersistentWorker, String> {
        let mut child = self
            .build_worker_command()
            .spawn()
            .map_err(|e| format!("failed to spawn extension '{}' worker: {}", self.name, e))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| format!("extension '{}' missing stdin pipe", self.name))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| format!("extension '{}' missing stdout pipe", self.name))?;
        let stderr = child.stderr.take();

        let (tx, rx) = mpsc::sync_channel::<Result<String, String>>(1);
        let max_out = self.limits.max_output_bytes;
        let stdout_thread = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                match read_bounded_line(&mut reader, max_out) {
                    Ok(Some(line)) => {
                        if tx.send(Ok(line)).is_err() {
                            break;
                        }
                    }
                    Ok(None) => break, // EOF -> receiver sees Disconnected
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            }
        });

        let stderr_thread = thread::spawn(move || {
            if let Some(mut s) = stderr {
                // Keep first WORKER_STDERR_CAP bytes, then drain remaining stderr
                // so chatty workers do not die from SIGPIPE while keeping O(1) RAM.
                let mut retained = Vec::new();
                let _ = s.by_ref().take(WORKER_STDERR_CAP).read_to_end(&mut retained);
                let _ = std::io::copy(&mut s, &mut std::io::sink());
            }
        });

        Ok(LivePersistentWorker {
            child,
            stdin,
            resp_rx: rx,
            _stdout_thread: stdout_thread,
            _stderr_thread: stderr_thread,
        })
    }

    fn execute(
        &self,
        command: &Command,
        site_id: &str,
        conn: Option<&mut redis::Connection>,
    ) -> CommandResult {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        if let Err(msg) = self.check_circuit() {
            self.requests_failed.fetch_add(1, Ordering::Relaxed);
            return CommandResult::error(msg);
        }

        let req = IpcRequest {
            protocol: EXT_IPC_PROTOCOL,
            id: &command.id,
            command: &command.command,
            site_id,
            node_id: &command.node_id,
            parameters: &command.parameters,
        };
        let mut frame = match serde_json::to_vec(&req) {
            Ok(v) => v,
            Err(e) => {
                self.requests_failed.fetch_add(1, Ordering::Relaxed);
                return CommandResult::error(format!("failed to encode extension request: {}", e));
            }
        };
        frame.push(b'\n');

        let mut conn_opt = conn;
        let run = || match self.mode {
            WorkerMode::Persistent => {
                self.execute_persistent(&frame, &command.id, site_id, conn_opt.as_deref_mut())
            }
            WorkerMode::Oneshot => self.execute_oneshot(frame, &command.id),
        };

        match tokio::runtime::Handle::try_current() {
            Ok(h) if matches!(h.runtime_flavor(), tokio::runtime::RuntimeFlavor::MultiThread) => {
                tokio::task::block_in_place(run)
            }
            _ => run(),
        }
    }

    fn execute_persistent(
        &self,
        frame: &[u8],
        expected_id: &str,
        site_id: &str,
        mut conn: Option<&mut redis::Connection>,
    ) -> CommandResult {
        const MAX_HOST_RPCS_PER_REQUEST: usize = 16;

        let mut guard = self.live.lock().unwrap_or_else(|e| e.into_inner());
        let need_spawn = match guard.as_mut() {
            Some(w) => matches!(w.child.try_wait(), Ok(Some(_)) | Err(_)),
            None => true,
        };
        if need_spawn {
            if let Some(old) = guard.take() {
                old.kill_and_reap();
                self.restarts.fetch_add(1, Ordering::Relaxed);
            }
            match self.spawn_persistent() {
                Ok(w) => *guard = Some(w),
                Err(e) => {
                    self.record_fault(false);
                    return CommandResult::error(e);
                }
            }
        }

        let worker = guard.as_mut().unwrap();
        if let Err(e) = worker.stdin.write_all(frame).and_then(|()| worker.stdin.flush()) {
            if let Some(dead) = guard.take() {
                dead.kill_and_reap();
            }
            self.record_fault(false);
            return CommandResult::error(format!(
                "extension '{}' worker write failed (isolated): {}",
                self.name, e
            ));
        }

        let deadline = Instant::now() + Duration::from_millis(self.limits.timeout_ms);
        let mut rpc_count = 0usize;
        loop {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                if let Some(hung) = guard.take() {
                    hung.kill_and_reap();
                }
                self.record_fault(true);
                return CommandResult::error(format!(
                    "extension '{}' exceeded {}ms execution timeout (worker terminated)",
                    self.name, self.limits.timeout_ms
                ));
            };

            let line = match worker.resp_rx.recv_timeout(remaining) {
                Ok(Ok(line)) => line,
                Ok(Err(limit_err)) => {
                    if let Some(bad) = guard.take() {
                        bad.kill_and_reap();
                    }
                    self.record_fault(false);
                    return CommandResult::error(format!("extension '{}': {}", self.name, limit_err));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(hung) = guard.take() {
                        hung.kill_and_reap();
                    }
                    self.record_fault(true);
                    return CommandResult::error(format!(
                        "extension '{}' exceeded {}ms execution timeout (worker terminated)",
                        self.name, self.limits.timeout_ms
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    if let Some(crashed) = guard.take() {
                        crashed.kill_and_reap();
                    }
                    self.record_fault(false);
                    return CommandResult::error(format!(
                        "extension '{}' worker crashed or exceeded kernel memory/CPU limits (isolated)",
                        self.name
                    ));
                }
            };

            // Check for bidirectional host-mediated ValKey RPC (`{"rpc":"valkey_fcall",...}`).
            if let Ok(val) = serde_json::from_str::<Value>(&line) {
                if val.get("rpc").and_then(Value::as_str) == Some("valkey_fcall") {
                    rpc_count += 1;
                    if rpc_count > MAX_HOST_RPCS_PER_REQUEST {
                        if let Some(bad) = guard.take() {
                            bad.kill_and_reap();
                        }
                        self.record_fault(false);
                        return CommandResult::error(format!(
                            "extension '{}' exceeded max {} host ValKey RPCs per request",
                            self.name, MAX_HOST_RPCS_PER_REQUEST
                        ));
                    }
                    let reply = execute_host_valkey_fcall(&val, site_id, conn.as_deref_mut());
                    let mut reply_bytes = match serde_json::to_vec(&reply) {
                        Ok(b) => b,
                        Err(e) => {
                            return CommandResult::error(format!("encode rpc reply: {}", e));
                        }
                    };
                    reply_bytes.push(b'\n');
                    if let Err(e) = worker
                        .stdin
                        .write_all(&reply_bytes)
                        .and_then(|()| worker.stdin.flush())
                    {
                        if let Some(dead) = guard.take() {
                            dead.kill_and_reap();
                        }
                        self.record_fault(false);
                        return CommandResult::error(format!(
                            "extension '{}' worker RPC write failed: {}",
                            self.name, e
                        ));
                    }
                    continue;
                }
            }

            let (res, framing_desync) = self.decode_ipc_response(&line, expected_id);
            if framing_desync {
                if let Some(desynced) = guard.take() {
                    desynced.kill_and_reap();
                }
            }
            return res;
        }
    }

    fn execute_oneshot(&self, frame: Vec<u8>, expected_id: &str) -> CommandResult {
        let deadline = Instant::now() + Duration::from_millis(self.limits.timeout_ms);
        let _permit = match ConcurrencyPermit::acquire(
            &self.oneshot_slots,
            self.limits.max_concurrent,
            deadline,
            &self.name,
        ) {
            Ok(p) => p,
            Err(e) => {
                self.requests_failed.fetch_add(1, Ordering::Relaxed);
                return CommandResult::error(e);
            }
        };

        let mut child = match self.build_worker_command().spawn() {
            Ok(c) => c,
            Err(e) => {
                self.record_fault(false);
                return CommandResult::error(format!(
                    "failed to spawn oneshot extension '{}': {}",
                    self.name, e
                ));
            }
        };

        let mut stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();

        let writer = thread::spawn(move || {
            if let Some(mut s) = stdin.take() {
                let _ = s.write_all(&frame);
                let _ = s.flush();
            }
        });

        let max_out = self.limits.max_output_bytes;
        let stdout_reader = thread::spawn(move || -> Result<Option<String>, String> {
            match stdout {
                Some(s) => {
                    let mut br = BufReader::new(s);
                    read_bounded_line(&mut br, max_out)
                }
                None => Ok(None),
            }
        });
        let stderr_reader = thread::spawn(move || -> Vec<u8> {
            let mut buf = Vec::new();
            if let Some(s) = stderr {
                let _ = s.take(WORKER_STDERR_CAP).read_to_end(&mut buf);
            }
            buf
        });

        let mut timed_out = false;
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) => {
                    if Instant::now() >= deadline {
                        timed_out = true;
                        let _ = child.kill();
                        let _ = child.wait();
                        break None;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
            }
        };

        let _ = writer.join();
        let out_res = stdout_reader
            .join()
            .unwrap_or_else(|_| Err("stdout reader panicked".to_string()));
        let _err_bytes = stderr_reader.join().unwrap_or_default();

        if timed_out {
            self.record_fault(true);
            return CommandResult::error(format!(
                "extension '{}' exceeded {}ms execution timeout (worker terminated)",
                self.name, self.limits.timeout_ms
            ));
        }

        match status {
            Some(st) if st.success() => match out_res {
                Ok(Some(line)) => self.decode_ipc_response(&line, expected_id).0,
                Ok(None) => {
                    self.record_fault(false);
                    CommandResult::error(format!(
                        "extension '{}' produced empty response",
                        self.name
                    ))
                }
                Err(limit_err) => {
                    self.record_fault(false);
                    CommandResult::error(format!("extension '{}': {}", self.name, limit_err))
                }
            },
            _ => {
                self.record_fault(false);
                CommandResult::error(format!(
                    "extension '{}' worker crashed or exceeded kernel memory/CPU limits (isolated)",
                    self.name
                ))
            }
        }
    }

    /// Decode one NDJSON response frame. Returns `(result, framing_desync)`.
    /// When `framing_desync` is `true` (malformed JSON, empty `id`, or mismatched `id`),
    /// persistent callers MUST kill and drop the child process so subsequent requests
    /// spawn a clean worker pipe.
    fn decode_ipc_response(&self, line: &str, expected_id: &str) -> (CommandResult, bool) {
        let resp: IpcResponse = match serde_json::from_str(line) {
            Ok(r) => r,
            Err(e) => {
                self.record_fault(false);
                return (
                    CommandResult::error(format!(
                        "extension '{}' returned malformed JSON frame: {}",
                        self.name, e
                    )),
                    true,
                );
            }
        };
        if !expected_id.is_empty() && (resp.id.is_empty() || resp.id != expected_id) {
            self.record_fault(false);
            return (
                CommandResult::error(format!(
                    "extension '{}' response id mismatch (got {:?}, expected {:?})",
                    self.name, resp.id, expected_id
                )),
                true,
            );
        }
        if resp.status == "ok" {
            self.record_success();
            (
                CommandResult::success(resp.result.unwrap_or(Value::Null)),
                false,
            )
        } else {
            // Logical command error (worker stayed healthy) — does NOT trip crash breaker.
            self.requests_failed.fetch_add(1, Ordering::Relaxed);
            (
                CommandResult::error(
                    resp.error
                        .unwrap_or_else(|| format!("extension '{}' returned error", self.name)),
                ),
                false,
            )
        }
    }

    fn telemetry(&self) -> Value {
        let circuit = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        let state = match circuit.open_until {
            Some(until) if Instant::now() < until => "circuit_open",
            _ => "healthy",
        };
        json!({
            "name": self.name,
            "version": self.version,
            "description": self.description,
            "mode": self.mode,
            "sha256": self.sha256_hex,
            "commands": self.commands,
            "state": state,
            "consecutive_failures": circuit.consecutive_failures,
            "requests_total": self.requests_total.load(Ordering::Relaxed),
            "requests_ok": self.requests_ok.load(Ordering::Relaxed),
            "requests_failed": self.requests_failed.load(Ordering::Relaxed),
            "crashes": self.crashes.load(Ordering::Relaxed),
            "timeouts": self.timeouts.load(Ordering::Relaxed),
            "restarts": self.restarts.load(Ordering::Relaxed),
            "limits": self.limits,
        })
    }
}

impl Drop for SupervisedExtension {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.live.lock() {
            if let Some(w) = guard.take() {
                w.kill_and_reap();
            }
        }
        let _ = std::fs::remove_file(&self.staged_binary);
    }
}

/// Manages Ed25519 / hybrid ML-DSA-65 verified, kernel-isolated out-of-process extension workers.
pub struct ExtensionSupervisor {
    staging_dir: PathBuf,
    _owned_temp_dir: Option<tempfile::TempDir>,
    pubkey: [u8; 32],
    keyset: Option<&'static [AuthorKeyEntry]>,
    require_pq: bool,
    circuit_threshold: u32,
    circuit_cooldown: Duration,
    extensions: RwLock<HashMap<String, Arc<SupervisedExtension>>>,
    command_map: RwLock<HashMap<String, Arc<SupervisedExtension>>>,
}

impl ExtensionSupervisor {
    /// Create a supervisor backed by an atomic daemon-owned `0700` temp directory
    /// verifying against the versioned `AUTHOR_KEYSET` (honoring `GNODE_EXT_REQUIRE_PQ`).
    pub fn new_ephemeral() -> Result<Self, String> {
        let mut sup = Self::with_pubkey_ephemeral(AUTHOR_PUBKEY)?;
        sup.keyset = Some(AUTHOR_KEYSET);
        sup.require_pq = require_pq_from_env();
        Ok(sup)
    }

    /// Create an ephemeral `0700` supervisor verifying against an explicit Ed25519 public key.
    pub fn with_pubkey_ephemeral(pubkey: [u8; 32]) -> Result<Self, String> {
        let td = tempfile::Builder::new()
            .prefix("gnode-ext-stage-")
            .tempdir()
            .map_err(|e| format!("failed to create ephemeral supervisor staging dir: {}", e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(td.path(), std::fs::Permissions::from_mode(0o700))
                .map_err(|e| format!("failed to chmod supervisor staging dir: {}", e))?;
        }
        let staging_dir = td.path().to_path_buf();
        Ok(Self {
            staging_dir,
            _owned_temp_dir: Some(td),
            pubkey,
            keyset: None,
            require_pq: false,
            circuit_threshold: DEFAULT_CIRCUIT_THRESHOLD,
            circuit_cooldown: DEFAULT_CIRCUIT_COOLDOWN,
            extensions: RwLock::new(HashMap::new()),
            command_map: RwLock::new(HashMap::new()),
        })
    }

    /// Create a supervisor using the versioned `AUTHOR_KEYSET` at an explicit directory.
    pub fn new(staging_dir: impl AsRef<Path>) -> Result<Self, String> {
        let mut sup = Self::with_pubkey(staging_dir, AUTHOR_PUBKEY)?;
        sup.keyset = Some(AUTHOR_KEYSET);
        sup.require_pq = require_pq_from_env();
        Ok(sup)
    }

    /// Create a supervisor verifying extensions against an explicit 32-byte Ed25519 public key.
    pub fn with_pubkey(staging_dir: impl AsRef<Path>, pubkey: [u8; 32]) -> Result<Self, String> {
        let dir = staging_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create supervisor staging dir {:?}: {}", dir, e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| format!("failed to chmod supervisor staging dir {:?}: {}", dir, e))?;
        }
        Ok(Self {
            staging_dir: dir,
            _owned_temp_dir: None,
            pubkey,
            keyset: None,
            require_pq: false,
            circuit_threshold: DEFAULT_CIRCUIT_THRESHOLD,
            circuit_cooldown: DEFAULT_CIRCUIT_COOLDOWN,
            extensions: RwLock::new(HashMap::new()),
            command_map: RwLock::new(HashMap::new()),
        })
    }

    /// Override per-extension circuit-breaker threshold & cooldown.
    pub fn with_circuit_policy(mut self, threshold: u32, cooldown: Duration) -> Self {
        self.circuit_threshold = threshold.max(1);
        self.circuit_cooldown = cooldown;
        self
    }

    /// Verify a format-v2 extension directory against `self.keyset` (or `self.pubkey`),
    /// stage an immutable `0500` copy of its worker binary, and register its commands
    /// (refusing any command that shadows `reserved_commands` or another extension).
    pub fn load_extension_dir(
        &self,
        ext_dir: &Path,
        reserved_commands: &HashSet<String>,
    ) -> Result<Vec<String>, String> {
        let verified = match self.keyset {
            Some(ks) => {
                let now_s = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0);
                verify_worker_extension_with_keyset(ext_dir, ks, now_s, self.require_pq)?
            }
            None => verify_worker_extension_with_key(ext_dir, &self.pubkey)?,
        };
        self.register_verified(verified, reserved_commands)
    }

    /// Scan every subdirectory of `root_dir`, loading all valid format-v2 worker
    /// extensions and logging warnings for any invalid/rejected ones (fail-closed
    /// per extension: an invalid extension is never loaded).
    pub fn load_directory(
        &self,
        root_dir: &Path,
        reserved_commands: &HashSet<String>,
    ) -> Vec<String> {
        let mut loaded_commands = Vec::new();
        let Ok(entries) = std::fs::read_dir(root_dir) else {
            return loaded_commands;
        };
        let mut subdirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir() && p.join("extension.yaml").is_file())
            .collect();
        subdirs.sort();

        for dir in subdirs {
            match self.load_extension_dir(&dir, reserved_commands) {
                Ok(cmds) => {
                    info!(
                        "Supervised out-of-process extension from {} registered {} command(s)",
                        dir.display(),
                        cmds.len()
                    );
                    loaded_commands.extend(cmds);
                }
                Err(e) => {
                    warn!(
                        "Skipping out-of-process extension {}: {}",
                        dir.display(),
                        e
                    );
                }
            }
        }
        loaded_commands
    }

    fn register_verified(
        &self,
        verified: VerifiedWorkerExtension,
        reserved_commands: &HashSet<String>,
    ) -> Result<Vec<String>, String> {
        let mut exts = self.extensions.write().unwrap_or_else(|e| e.into_inner());
        let mut cmap = self.command_map.write().unwrap_or_else(|e| e.into_inner());

        if exts.contains_key(&verified.name) {
            return Err(format!(
                "extension '{}' is already loaded in supervisor",
                verified.name
            ));
        }

        // Refuse shadowing ANY core daemon command (including camelCase/UPPERCASE spellings)
        // or another extension's command.
        let canonical_reserved: HashSet<String> = reserved_commands
            .iter()
            .map(|c| crate::integration::tenant_guard::canonical(c))
            .collect();
        let canonical_existing: HashSet<String> = cmap
            .keys()
            .map(|c| crate::integration::tenant_guard::canonical(c))
            .collect();
        let mut expanded_tokens = Vec::new();
        for cmd in &verified.commands {
            let lower = cmd.to_ascii_lowercase();
            let upper = cmd.to_ascii_uppercase();
            let canon = crate::integration::tenant_guard::canonical(cmd);
            if reserved_commands.contains(cmd)
                || reserved_commands.contains(&lower)
                || reserved_commands.contains(&upper)
                || canonical_reserved.contains(&canon)
            {
                return Err(format!(
                    "extension '{}' may not shadow reserved core command {:?}",
                    verified.name, cmd
                ));
            }
            if cmap.contains_key(cmd)
                || cmap.contains_key(&lower)
                || cmap.contains_key(&upper)
                || canonical_existing.contains(&canon)
            {
                return Err(format!(
                    "extension '{}' command {:?} collides with an already-registered extension command",
                    verified.name, cmd
                ));
            }
            expanded_tokens.push(cmd.clone());
            if upper != *cmd {
                expanded_tokens.push(upper);
            }
        }

        // Stage immutable verified binary bytes into daemon-owned 0700 directory (mode 0500).
        let sha_hex = hex_encode(&verified.worker_binary_sha256);
        let staged_path = self.staging_dir.join(format!(
            "{}-{}-{}",
            verified.name,
            std::process::id(),
            &sha_hex[..16]
        ));
        // Remove any stale staged file first so OpenOptions writes a fresh inode.
        let _ = std::fs::remove_file(&staged_path);
        std::fs::write(&staged_path, &verified.worker_binary_bytes).map_err(|e| {
            format!(
                "failed to stage verified binary for '{}': {}",
                verified.name, e
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&staged_path, std::fs::Permissions::from_mode(0o500))
                .map_err(|e| format!("failed to chmod staged binary {:?}: {}", staged_path, e))?;
        }

        // Re-verify staged bytes on disk before trusting them (closes write/filesystem anomalies).
        let staged_bytes = std::fs::read(&staged_path)
            .map_err(|e| format!("failed to re-read staged binary {:?}: {}", staged_path, e))?;
        let mut hasher = Sha256::new();
        hasher.update(&staged_bytes);
        let actual: [u8; 32] = hasher.finalize().into();
        if actual != verified.worker_binary_sha256 {
            let _ = std::fs::remove_file(&staged_path);
            return Err(format!(
                "staged binary hash mismatch for extension '{}'",
                verified.name
            ));
        }

        let sup_ext = Arc::new(SupervisedExtension {
            name: verified.name.clone(),
            version: verified.version,
            description: verified.description,
            staged_binary: staged_path,
            sha256_hex: sha_hex,
            mode: verified.worker_mode,
            commands: verified.commands.clone(),
            limits: verified.limits,
            circuit_threshold: self.circuit_threshold,
            circuit_cooldown: self.circuit_cooldown,
            live: Mutex::new(None),
            oneshot_slots: (Mutex::new(0), Condvar::new()),
            circuit: Mutex::new(CircuitState {
                consecutive_failures: 0,
                open_until: None,
            }),
            requests_total: AtomicU64::new(0),
            requests_ok: AtomicU64::new(0),
            requests_failed: AtomicU64::new(0),
            crashes: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
        });

        for tok in &expanded_tokens {
            cmap.insert(tok.clone(), Arc::clone(&sup_ext));
        }
        exts.insert(verified.name, sup_ext);
        Ok(expanded_tokens)
    }

    /// Dispatch a command to the owning out-of-process supervised worker (without ValKey RPC).
    pub fn dispatch(&self, command: &Command, site_id: &str) -> Option<CommandResult> {
        self.dispatch_with_conn(command, None, site_id)
    }

    /// Dispatch a command to the owning out-of-process supervised worker with
    /// optional host-mediated site-scoped ValKey RPC (`valkey_fcall`).
    pub fn dispatch_with_conn(
        &self,
        command: &Command,
        conn: Option<&mut redis::Connection>,
        site_id: &str,
    ) -> Option<CommandResult> {
        let ext = {
            let cmap = self.command_map.read().unwrap_or_else(|e| e.into_inner());
            cmap.get(&command.command).cloned()
        }?;
        Some(ext.execute(command, site_id, conn))
    }

    /// Return all registered supervised command tokens.
    pub fn registered_tokens(&self) -> Vec<String> {
        let cmap = self.command_map.read().unwrap_or_else(|e| e.into_inner());
        let mut keys: Vec<String> = cmap.keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Return live telemetry snapshot across all supervised extensions.
    pub fn status(&self) -> Value {
        let exts = self.extensions.read().unwrap_or_else(|e| e.into_inner());
        let mut items: Vec<Value> = exts.values().map(|e| e.telemetry()).collect();
        items.sort_by(|a, b| {
            a["name"]
                .as_str()
                .unwrap_or("")
                .cmp(b["name"].as_str().unwrap_or(""))
        });
        json!({
            "protocol": EXT_IPC_PROTOCOL,
            "extension_count": items.len(),
            "extensions": items,
        })
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

// ============================================================================
// Global Supervisor Instance & Registry Trampoline
// ============================================================================

static GLOBAL_SUPERVISOR: OnceLock<Arc<ExtensionSupervisor>> = OnceLock::new();

/// Initialize or retrieve the daemon's global out-of-process extension supervisor.
pub fn global_supervisor() -> Arc<ExtensionSupervisor> {
    Arc::clone(GLOBAL_SUPERVISOR.get_or_init(|| {
        Arc::new(
            ExtensionSupervisor::new_ephemeral()
                .expect("failed to initialize global ExtensionSupervisor"),
        )
    }))
}

/// Idempotently discover and register all Ed25519-verified out-of-process worker
/// extensions from `GNODE_EXT_WORKER_DIR` (if set), returning ALL registered
/// supervised command tokens so repeated `CommandHandlerRegistry::new()` calls
/// always see the full supervised command surface.
pub fn discover_from_env(reserved_commands: &HashSet<String>) -> Vec<String> {
    let sup = global_supervisor();
    if let Ok(dir) = std::env::var("GNODE_EXT_WORKER_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let _ = sup.load_directory(Path::new(trimmed), reserved_commands);
        }
    }
    sup.registered_tokens()
}

/// Stateless `CommandHandlerFn` trampoline registered in `CommandHandlerRegistry`
/// for every verified out-of-process extension command.
pub fn dispatch_supervised_command(
    command: &Command,
    conn: &mut redis::Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    global_supervisor()
        .dispatch_with_conn(command, Some(conn), site_id)
        .unwrap_or_else(|| {
            CommandResult::error(format!(
                "supervised extension command '{}' is not registered",
                command.command
            ))
        })
}

/// Strict allowlist of ValKey Lua functions an out-of-process worker may invoke
/// through host-mediated RPC (`valkey_fcall`). Never permits admin/ACL/system writes.
fn is_allowed_worker_fcall(func: &str) -> bool {
    const PREFIXES: [&str; 7] = [
        "GNODE_ASSET_",
        "GNODE_CACHE_",
        "GNODE_CORE_",
        "GNODE_HASH_",
        "GNODE_CONTENT_",
        "GNODE_REGISTRY_",
        "GNODE_CROSS_",
    ];
    const EXPLICIT_TOPO: [&str; 9] = [
        "GNODE_TOPO_CREATE",
        "GNODE_TOPO_DELETE",
        "GNODE_TOPO_LIST",
        "GNODE_TOPO_STATS",
        "GNODE_TOPO_EXISTS",
        "GNODE_TOPO_GET_ENTITY",
        "GNODE_TOPO_GET_ENTITIES",
        "GNODE_TOPO_GET_EDGE",
        "GNODE_TOPO_GET_EDGES",
    ];
    let allowed = PREFIXES.iter().any(|p| func.starts_with(p))
        || EXPLICIT_TOPO.contains(&func);
    allowed
        && func
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn redis_value_to_json(v: redis::Value) -> Value {
    match v {
        redis::Value::Nil => Value::Null,
        redis::Value::Int(i) => json!(i),
        redis::Value::Double(d) => json!(d),
        redis::Value::Boolean(b) => json!(b),
        redis::Value::SimpleString(s) => Value::String(s),
        redis::Value::BulkString(bytes) => Value::String(String::from_utf8_lossy(&bytes).into_owned()),
        redis::Value::Array(items) => Value::Array(items.into_iter().map(redis_value_to_json).collect()),
        redis::Value::Map(pairs) => {
            let mut m = serde_json::Map::new();
            for (k, val) in pairs {
                let ks = match redis_value_to_json(k) {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                m.insert(ks, redis_value_to_json(val));
            }
            Value::Object(m)
        }
        other => Value::String(format!("{:?}", other)),
    }
}

/// Execute one host-mediated `valkey_fcall` on behalf of an isolated worker.
/// Enforces function allowlist and tenant `{site_id}:` key-prefix isolation.
fn execute_host_valkey_fcall(
    req: &Value,
    site_id: &str,
    conn: Option<&mut redis::Connection>,
) -> Value {
    let id = req.get("id").and_then(Value::as_str).unwrap_or("");
    let fail = |msg: String| {
        json!({
            "rpc_reply": "valkey_fcall",
            "id": id,
            "ok": false,
            "error": msg,
        })
    };
    let Some(conn) = conn else {
        return fail("ValKey connection unavailable for host RPC".into());
    };
    let Some(func) = req.get("function").and_then(Value::as_str) else {
        return fail("missing 'function' in valkey_fcall RPC".into());
    };
    if !is_allowed_worker_fcall(func) {
        return fail(format!(
            "function '{}' is not allowlisted for out-of-process worker RPC",
            func
        ));
    }
    let read_only = req.get("read_only").and_then(Value::as_bool).unwrap_or(false);
    let keys: Vec<String> = req
        .get("keys")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let args: Vec<String> = req
        .get("args")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect()
        })
        .unwrap_or_default();

    // Enforce strict tenant keyspace prefix on all keys for non-operator callers
    if !site_id.is_empty() && !crate::integration::handlers::introspection::is_operator_caller(site_id) {
        let required_prefix = format!("{{{}}}:", site_id);
        for k in &keys {
            if !k.starts_with(&required_prefix) {
                return fail(format!(
                    "worker RPC key '{}' escapes tenant prefix '{}'",
                    k, required_prefix
                ));
            }
        }
    }

    let mut cmd = redis::cmd(if read_only { "FCALL_RO" } else { "FCALL" });
    cmd.arg(func).arg(keys.len());
    for k in &keys {
        cmd.arg(k);
    }
    for a in &args {
        cmd.arg(a);
    }
    match cmd.query::<redis::Value>(conn) {
        Ok(val) => json!({
            "rpc_reply": "valkey_fcall",
            "id": id,
            "ok": true,
            "value": redis_value_to_json(val),
        }),
        Err(e) => fail(format!("ValKey {} failed: {}", func, e)),
    }
}

/// Operator-only introspection handler (`extension_supervisor_status`).
pub fn handle_supervisor_status(
    _command: &Command,
    _conn: &mut redis::Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    if !crate::integration::handlers::introspection::is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not inspect extension_supervisor_status: supervisor telemetry belongs to the operator",
            site_id
        ));
    }
    CommandResult::success(global_supervisor().status())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_supervised_ext(staged_binary: PathBuf, mode: WorkerMode) -> SupervisedExtension {
        SupervisedExtension {
            name: "test_ext".to_string(),
            version: "2.0.0".to_string(),
            description: "test".to_string(),
            staged_binary,
            sha256_hex: "00".repeat(32),
            mode,
            commands: vec!["test_cmd".to_string()],
            limits: WorkerLimits {
                max_memory_mb: 128,
                max_cpu_secs: 5,
                timeout_ms: 2_000,
                max_output_bytes: 65_536,
                max_fds: 16,
                max_concurrent: 2,
            },
            circuit_threshold: 5,
            circuit_cooldown: Duration::from_secs(1),
            live: Mutex::new(None),
            oneshot_slots: (Mutex::new(0), Condvar::new()),
            circuit: Mutex::new(CircuitState {
                consecutive_failures: 0,
                open_until: None,
            }),
            requests_total: AtomicU64::new(0),
            requests_ok: AtomicU64::new(0),
            requests_failed: AtomicU64::new(0),
            crashes: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
        }
    }

    #[test]
    fn prlimit_applies_cpu_limit_only_to_oneshot_workers() {
        if !Path::new("/usr/bin/prlimit").is_file() {
            return;
        }
        let dummy = PathBuf::from("/nonexistent/worker-bin");
        let oneshot = test_supervised_ext(dummy.clone(), WorkerMode::Oneshot);
        let persistent = test_supervised_ext(dummy, WorkerMode::Persistent);

        let oneshot_args: Vec<String> = oneshot
            .build_worker_command()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(
            oneshot_args.iter().any(|a| a == "--cpu=5"),
            "oneshot worker must enforce --cpu=5, got: {:?}",
            oneshot_args
        );
        assert!(oneshot_args.iter().any(|a| a.starts_with("--as=")));

        let persistent_args: Vec<String> = persistent
            .build_worker_command()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert!(
            !persistent_args.iter().any(|a| a.starts_with("--cpu=")),
            "persistent worker must NOT enforce cumulative RLIMIT_CPU, got: {:?}",
            persistent_args
        );
        assert!(persistent_args.iter().any(|a| a.starts_with("--as=")));
        assert!(persistent_args.iter().any(|a| a == "--core=0"));
    }

    #[test]
    fn decode_ipc_response_rejects_empty_and_mismatched_id_as_framing_desync() {
        let ext = test_supervised_ext(PathBuf::from("/nonexistent/worker"), WorkerMode::Persistent);

        // Empty id must NOT bypass expected_id check
        let (res, desync) =
            ext.decode_ipc_response(r#"{"id":"","status":"ok","result":{"v":1}}"#, "req-42");
        assert_ne!(res.status, "ok");
        assert!(desync, "empty id response must flag framing desync");
        assert!(res
            .error
            .as_deref()
            .unwrap_or("")
            .contains("response id mismatch"));

        // Omitted id defaults to "" and must also flag framing desync
        let (res, desync) =
            ext.decode_ipc_response(r#"{"status":"ok","result":{"v":1}}"#, "req-42");
        assert_ne!(res.status, "ok");
        assert!(desync, "omitted id response must flag framing desync");

        // Mismatched id must flag framing desync
        let (res, desync) =
            ext.decode_ipc_response(r#"{"id":"req-99","status":"ok","result":{}}"#, "req-42");
        assert_ne!(res.status, "ok");
        assert!(desync, "mismatched id response must flag framing desync");

        // Malformed JSON must flag framing desync
        let (res, desync) = ext.decode_ipc_response("not-valid-json", "req-42");
        assert_ne!(res.status, "ok");
        assert!(desync, "malformed JSON must flag framing desync");
        assert_eq!(ext.crashes.load(Ordering::Relaxed), 4);

        // Matching id + logical error stays healthy (not a framing desync, not a crash)
        let (res, desync) = ext.decode_ipc_response(
            r#"{"id":"req-42","status":"error","error":"bad input"}"#,
            "req-42",
        );
        assert_ne!(res.status, "ok");
        assert!(!desync);
        assert_eq!(ext.crashes.load(Ordering::Relaxed), 4);

        // Matching id + ok succeeds
        let (res, desync) =
            ext.decode_ipc_response(r#"{"id":"req-42","status":"ok","result":{"ok":true}}"#, "req-42");
        assert_eq!(res.status, "ok");
        assert!(!desync);
    }

    #[cfg(unix)]
    #[test]
    fn persistent_worker_is_killed_and_respawned_on_empty_id_desync() {
        use std::os::unix::fs::PermissionsExt;

        let td = tempfile::tempdir().unwrap();
        let script = td.path().join("mock_desync_worker.sh");
        // Emits matching id + PID for normal commands, empty id for "bad_id" command.
        std::fs::write(
            &script,
            "#!/bin/sh\n\
             while IFS= read -r line; do\n\
               case \"$line\" in\n\
                 *\"bad_id\"*)\n\
                   printf '{\"id\":\"\",\"status\":\"ok\",\"result\":{\"pid\":%s}}\\n' \"$$\"\n\
                   ;;\n\
                 *)\n\
                   id=$(printf '%s' \"$line\" | sed -n 's/.*\"id\":\"\\([^\"]*\\)\".*/\\1/p')\n\
                   printf '{\"id\":\"%s\",\"status\":\"ok\",\"result\":{\"pid\":%s}}\\n' \"$id\" \"$$\"\n\
                   ;;\n\
               esac\n\
             done\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();

        let ext = test_supervised_ext(script, WorkerMode::Persistent);
        let make_cmd = |id: &str, cmd: &str| Command {
            id: id.to_string(),
            command: cmd.to_string(),
            parameters: json!({}),
            site_id: "s".to_string(),
            node_id: "n".to_string(),
            timestamp: 0.0,
        };

        // 1. Healthy call establishes pid1
        let r1 = ext.execute(&make_cmd("id-1", "good"), "s", None);
        assert_eq!(r1.status, "ok", "r1 failed: {:?}", r1.error);
        let pid1 = r1.result.unwrap()["pid"].as_u64().unwrap();

        // 2. Worker replies with empty id -> rejected AND persistent child killed
        let r2 = ext.execute(&make_cmd("id-2", "bad_id"), "s", None);
        assert_ne!(r2.status, "ok", "empty-id frame must be refused");
        assert!(r2
            .error
            .as_deref()
            .unwrap_or("")
            .contains("response id mismatch"));
        assert!(
            ext.live.lock().unwrap().is_none(),
            "desynced persistent child must be dropped immediately"
        );

        // 3. Next healthy call spawns a fresh worker with a new PID
        let r3 = ext.execute(&make_cmd("id-3", "good"), "s", None);
        assert_eq!(r3.status, "ok", "r3 failed: {:?}", r3.error);
        let pid2 = r3.result.unwrap()["pid"].as_u64().unwrap();
        assert_ne!(pid1, pid2, "respawned worker must have a fresh PID");
    }
}
