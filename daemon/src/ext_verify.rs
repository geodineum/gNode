//! Runtime verification of signed extensions — supporting BOTH:
//! - **Format v1** (legacy compile-time staged handlers + Lua libs, matching
//!   `build.rs::build_canonical_hashes` byte-for-byte), and
//! - **Format v2** (out-of-process Ed25519-verified worker binaries executed
//!   under kernel resource isolation by `ext_supervisor`).
//!
//! Both verifiers use strict RFC 8032 Ed25519 verification (`verify_strict`,
//! rejecting malleable and small-order signatures) against `ext_author::AUTHOR_PUBKEY`
//! (or an explicit verifying key in tests).

use std::path::{Component, Path, PathBuf};

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ext_author::{AuthorKeyEntry, AuthorKeyStatus, AUTHOR_KEYSET, AUTHOR_PUBKEY};

/// Execution isolation mode for an out-of-process extension worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerMode {
    /// Long-lived supervised child process exchanging NDJSON (`gnode-ext-ipc-v1`)
    /// frames over stdin/stdout; auto-restarted on crash/timeout with circuit breaker.
    #[default]
    Persistent,
    /// Fresh OS process spawned per command invocation (zero cross-request state).
    Oneshot,
}

/// Optional resource limits declared in `extension.yaml` for a v2 worker.
///
/// The supervisor clamps every limit against hard daemon ceilings so an
/// extension manifest can ONLY tighten limits, never widen them beyond policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerLimits {
    #[serde(default = "default_max_memory_mb")]
    pub max_memory_mb: u64,
    #[serde(default = "default_max_cpu_secs")]
    pub max_cpu_secs: u64,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_output_bytes")]
    pub max_output_bytes: usize,
    #[serde(default = "default_max_fds")]
    pub max_fds: u64,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: usize,
}

fn default_max_memory_mb() -> u64 {
    128
}
fn default_max_cpu_secs() -> u64 {
    5
}
fn default_timeout_ms() -> u64 {
    2_000
}
fn default_max_output_bytes() -> usize {
    4 * 1024 * 1024
}
fn default_max_fds() -> u64 {
    32
}
fn default_max_concurrent() -> usize {
    4
}

impl Default for WorkerLimits {
    fn default() -> Self {
        Self {
            max_memory_mb: default_max_memory_mb(),
            max_cpu_secs: default_max_cpu_secs(),
            timeout_ms: default_timeout_ms(),
            max_output_bytes: default_max_output_bytes(),
            max_fds: default_max_fds(),
            max_concurrent: default_max_concurrent(),
        }
    }
}

impl WorkerLimits {
    /// Hard daemon ceilings that no extension manifest may exceed.
    pub const CEILING_MEMORY_MB: u64 = 512;
    pub const FLOOR_MEMORY_MB: u64 = 32;
    pub const CEILING_CPU_SECS: u64 = 30;
    pub const CEILING_TIMEOUT_MS: u64 = 15_000;
    pub const FLOOR_TIMEOUT_MS: u64 = 50;
    pub const CEILING_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
    pub const FLOOR_OUTPUT_BYTES: usize = 1024;
    pub const CEILING_FDS: u64 = 128;
    pub const FLOOR_FDS: u64 = 8;
    pub const CEILING_CONCURRENT: usize = 32;

    /// Clamp manifest-declared limits to daemon policy bounds.
    pub fn clamped(&self) -> Self {
        Self {
            max_memory_mb: self
                .max_memory_mb
                .clamp(Self::FLOOR_MEMORY_MB, Self::CEILING_MEMORY_MB),
            max_cpu_secs: self.max_cpu_secs.clamp(1, Self::CEILING_CPU_SECS),
            timeout_ms: self
                .timeout_ms
                .clamp(Self::FLOOR_TIMEOUT_MS, Self::CEILING_TIMEOUT_MS),
            max_output_bytes: self
                .max_output_bytes
                .clamp(Self::FLOOR_OUTPUT_BYTES, Self::CEILING_OUTPUT_BYTES),
            max_fds: self.max_fds.clamp(Self::FLOOR_FDS, Self::CEILING_FDS),
            max_concurrent: self.max_concurrent.clamp(1, Self::CEILING_CONCURRENT),
        }
    }
}

/// Verified metadata for a format-v2 out-of-process worker extension.
#[derive(Debug, Clone)]
pub struct VerifiedWorkerExtension {
    pub name: String,
    pub version: String,
    pub description: String,
    pub ext_dir: PathBuf,
    pub worker_binary_rel: String,
    pub worker_binary_path: PathBuf,
    pub worker_binary_sha256: [u8; 32],
    pub worker_binary_bytes: Vec<u8>,
    pub worker_mode: WorkerMode,
    pub commands: Vec<String>,
    pub lua_libraries: Vec<String>,
    pub limits: WorkerLimits,
}

/// Subset of `extension.yaml` participating in v1/v2 verification.
#[derive(Debug, Deserialize)]
struct ExtensionManifest {
    name: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    handler_files: Vec<String>,
    #[serde(default)]
    lua_libraries: Vec<String>,
    #[serde(default)]
    worker_binary: Option<String>,
    #[serde(default)]
    worker_mode: WorkerMode,
    #[serde(default)]
    commands: Vec<String>,
    #[serde(default)]
    limits: WorkerLimits,
    #[serde(default = "default_true")]
    enabled: bool,
    /// Optional `key_id` pinning verification to a specific entry in `AUTHOR_KEYSET`.
    #[serde(default)]
    signer_key_id: Option<String>,
}

fn default_true() -> bool {
    true
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

pub(crate) fn validate_identifier(s: &str) -> Result<(), String> {
    if s.is_empty() {
        return Err("empty identifier".into());
    }
    let first = s.chars().next().unwrap();
    if !(first.is_ascii_lowercase() || first == '_') {
        return Err(format!(
            "identifier '{}' must start with lowercase ASCII letter or underscore",
            s
        ));
    }
    if !s
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(format!("identifier '{}' must match [a-z0-9_]+", s));
    }
    Ok(())
}

fn validate_command_name(s: &str) -> Result<(), String> {
    if s.is_empty() || s.len() > 64 {
        return Err(format!("invalid command name {:?}", s));
    }
    if !s
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!(
            "command name {:?} must match [A-Za-z0-9_-]+",
            s
        ));
    }
    Ok(())
}

fn validate_handler_filename(name: &str) -> Result<(), String> {
    if name.contains('/') || name.contains('\\') || name.contains("..") {
        return Err(format!("handler filename '{}' contains path separators", name));
    }
    if !name.ends_with(".rs") {
        return Err(format!("handler filename '{}' must end with .rs", name));
    }
    validate_identifier(name.trim_end_matches(".rs"))
}

fn validate_relative_binary_path(rel: &str) -> Result<PathBuf, String> {
    if rel.is_empty() || rel.contains('\\') || rel.contains('\0') {
        return Err(format!("invalid worker_binary path {:?}", rel));
    }
    let p = Path::new(rel);
    if p.is_absolute() {
        return Err(format!(
            "worker_binary '{}' must be relative to the extension directory",
            rel
        ));
    }
    let mut clean = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            _ => {
                return Err(format!(
                    "worker_binary '{}' contains disallowed path component",
                    rel
                ))
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err("worker_binary path cannot be empty".into());
    }
    Ok(clean)
}

/// Build the canonical-hashes text for format-version 1 (compile-time staged handlers).
/// MUST match `build.rs::build_canonical_hashes` byte-for-byte.
fn build_canonical_hashes_v1(
    manifest: &ExtensionManifest,
    manifest_bytes: &[u8],
    ext_dir: &Path,
) -> Result<String, String> {
    let mut out = String::new();
    out.push_str("format-version: 1\n");
    out.push_str(&format!("extension: {}\n", manifest.name));
    out.push_str(&format!(
        "extension-yaml-sha256: {}\n",
        hex(&sha256(manifest_bytes))
    ));

    let mut handlers = manifest.handler_files.clone();
    handlers.sort();
    for handler in &handlers {
        validate_handler_filename(handler)?;
        let path = ext_dir.join("src/handlers").join(handler);
        let bytes = std::fs::read(&path)
            .map_err(|e| format!("read handler {}: {}", path.display(), e))?;
        out.push_str(&format!("handler: {} {}\n", handler, hex(&sha256(&bytes))));
    }

    let mut lua_libs = manifest.lua_libraries.clone();
    lua_libs.sort();
    for lua in &lua_libs {
        validate_identifier(lua)?;
        let path = ext_dir.join("functions").join(format!("{}.lua", lua));
        let bytes = std::fs::read(&path)
            .map_err(|e| format!("read lua library {}: {}", path.display(), e))?;
        out.push_str(&format!("lua-library: {} {}\n", lua, hex(&sha256(&bytes))));
    }

    Ok(out)
}

/// Build the canonical-hashes text for format-version 2 (out-of-process worker binary).
/// Returns `(canonical_text, binary_path, binary_sha256, binary_bytes)`.
fn build_canonical_hashes_v2(
    manifest: &ExtensionManifest,
    manifest_bytes: &[u8],
    ext_dir: &Path,
    worker_rel: &str,
) -> Result<(String, PathBuf, [u8; 32], Vec<u8>), String> {
    let clean_rel = validate_relative_binary_path(worker_rel)?;
    let bin_path = ext_dir.join(&clean_rel);

    // Refuse symlinked worker binaries so an attacker cannot redirect exec outside ext_dir.
    let sym_meta = std::fs::symlink_metadata(&bin_path)
        .map_err(|e| format!("stat worker_binary {}: {}", bin_path.display(), e))?;
    if sym_meta.file_type().is_symlink() {
        return Err(format!(
            "worker_binary {} must not be a symlink",
            bin_path.display()
        ));
    }
    if !sym_meta.is_file() {
        return Err(format!(
            "worker_binary {} must be a regular file",
            bin_path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = sym_meta.permissions().mode();
        if mode & 0o002 != 0 {
            return Err(format!(
                "worker_binary {} must not be world-writable (mode {:o})",
                bin_path.display(),
                mode
            ));
        }
    }

    let bin_bytes = std::fs::read(&bin_path)
        .map_err(|e| format!("read worker_binary {}: {}", bin_path.display(), e))?;
    if bin_bytes.is_empty() {
        return Err(format!("worker_binary {} is empty", bin_path.display()));
    }
    let bin_hash = sha256(&bin_bytes);

    let mut out = String::new();
    out.push_str("format-version: 2\n");
    out.push_str(&format!("extension: {}\n", manifest.name));
    out.push_str(&format!(
        "extension-yaml-sha256: {}\n",
        hex(&sha256(manifest_bytes))
    ));
    out.push_str(&format!("worker-binary: {} {}\n", worker_rel, hex(&bin_hash)));

    let mut lua_libs = manifest.lua_libraries.clone();
    lua_libs.sort();
    for lua in &lua_libs {
        validate_identifier(lua)?;
        let path = ext_dir.join("functions").join(format!("{}.lua", lua));
        let bytes = std::fs::read(&path)
            .map_err(|e| format!("read lua library {}: {}", path.display(), e))?;
        out.push_str(&format!("lua-library: {} {}\n", lua, hex(&sha256(&bytes))));
    }

    Ok((out, bin_path, bin_hash, bin_bytes))
}

fn read_signature(ext_dir: &Path) -> Result<Signature, String> {
    let sig_path = ext_dir.join("extension.sig");
    if !sig_path.is_file() {
        return Err("extension.sig missing".into());
    }
    let sig_bytes = std::fs::read(&sig_path).map_err(|e| format!("read extension.sig: {}", e))?;
    if sig_bytes.len() != Signature::BYTE_SIZE {
        return Err(format!(
            "signature is {} bytes; Ed25519 expects {}",
            sig_bytes.len(),
            Signature::BYTE_SIZE
        ));
    }
    let sig_arr: [u8; 64] = sig_bytes
        .as_slice()
        .try_into()
        .map_err(|_| "signature byte count mismatch".to_string())?;
    Ok(Signature::from_bytes(&sig_arr))
}

/// Verify a signed extension directory (either format v1 or format v2) against
/// the versioned `AUTHOR_KEYSET` (honoring `GNODE_EXT_REQUIRE_PQ=true`).
pub fn verify_extension(ext_dir: &Path) -> Result<String, String> {
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let require_pq = require_pq_from_env();
    verify_extension_with_keyset(ext_dir, AUTHOR_KEYSET, now_s, require_pq)
}

/// Whether `GNODE_EXT_REQUIRE_PQ` mandates hybrid ML-DSA-65 signatures.
pub fn require_pq_from_env() -> bool {
    std::env::var("GNODE_EXT_REQUIRE_PQ")
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn key_entry_usable(entry: &AuthorKeyEntry, now_epoch_s: u64) -> Result<(), String> {
    match entry.status {
        AuthorKeyStatus::Active => Ok(()),
        AuthorKeyStatus::Deprecated {
            sunset_epoch_s: Some(sunset),
        } if now_epoch_s >= sunset => Err(format!(
            "author key '{}' passed deprecation sunset ({} >= {})",
            entry.key_id, now_epoch_s, sunset
        )),
        AuthorKeyStatus::Deprecated { .. } => Ok(()),
        AuthorKeyStatus::Revoked => Err(format!("author key '{}' is revoked", entry.key_id)),
    }
}

fn verify_canonical_against_keyset(
    ext_dir: &Path,
    canonical: &str,
    signature: &Signature,
    signer_key_id: Option<&str>,
    keyset: &[AuthorKeyEntry],
    now_epoch_s: u64,
    require_pq: bool,
) -> Result<&'static str, String> {
    let candidates: Vec<&AuthorKeyEntry> = match signer_key_id {
        Some(kid) => {
            let entry = keyset
                .iter()
                .find(|k| k.key_id == kid)
                .ok_or_else(|| format!("unknown signer_key_id '{}'", kid))?;
            key_entry_usable(entry, now_epoch_s)?;
            vec![entry]
        }
        None => keyset
            .iter()
            .filter(|k| key_entry_usable(k, now_epoch_s).is_ok())
            .collect(),
    };

    if candidates.is_empty() {
        return Err("no active/non-expired keys in author keyset".into());
    }

    let mut last_err = String::from("signature rejected by every key in author keyset");
    for entry in candidates {
        let vk = match VerifyingKey::from_bytes(&entry.ed25519_pubkey) {
            Ok(v) => v,
            Err(e) => {
                last_err = format!("key '{}' invalid: {}", entry.key_id, e);
                continue;
            }
        };
        if vk.verify_strict(canonical.as_bytes(), signature).is_err() {
            continue;
        }
        // Ed25519 verified! Now check ML-DSA-65 PQ signature when required or present.
        let pq_sig_path = ext_dir.join("extension.pq.sig");
        if require_pq || (entry.mldsa65_pubkey.is_some() && pq_sig_path.is_file()) {
            let pq_pk = entry.mldsa65_pubkey.ok_or_else(|| {
                format!(
                    "PQ verification required, but author key '{}' has no ML-DSA-65 public key",
                    entry.key_id
                )
            })?;
            if !pq_sig_path.is_file() {
                return Err(format!(
                    "post-quantum extension.pq.sig required for author key '{}'",
                    entry.key_id
                ));
            }
            let pq_sig = std::fs::read(&pq_sig_path)
                .map_err(|e| format!("read extension.pq.sig: {}", e))?;
            if !crate::pq_crypto::mldsa65_verify(pq_pk, canonical.as_bytes(), &pq_sig) {
                return Err(format!(
                    "post-quantum ML-DSA-65 signature rejected for author key '{}'",
                    entry.key_id
                ));
            }
        }
        return Ok(entry.key_id);
    }
    Err(last_err)
}

/// Verify a signed extension directory (v1 or v2) against a versioned [`AuthorKeyEntry`] slice.
pub fn verify_extension_with_keyset(
    ext_dir: &Path,
    keyset: &[AuthorKeyEntry],
    now_epoch_s: u64,
    require_pq: bool,
) -> Result<String, String> {
    let manifest_path = ext_dir.join("extension.yaml");
    if !manifest_path.is_file() {
        return Err("extension.yaml missing".into());
    }
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let signature = read_signature(ext_dir)?;

    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;

    let canonical = match &manifest.worker_binary {
        Some(rel) => build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, rel)?.0,
        None => build_canonical_hashes_v1(&manifest, &manifest_bytes, ext_dir)?,
    };

    verify_canonical_against_keyset(
        ext_dir,
        &canonical,
        &signature,
        manifest.signer_key_id.as_deref(),
        keyset,
        now_epoch_s,
        require_pq,
    )?;
    Ok(manifest.name)
}

/// Strictly verify a format-v2 worker extension against a versioned [`AuthorKeyEntry`] slice.
pub fn verify_worker_extension_with_keyset(
    ext_dir: &Path,
    keyset: &[AuthorKeyEntry],
    now_epoch_s: u64,
    require_pq: bool,
) -> Result<VerifiedWorkerExtension, String> {
    let manifest_path = ext_dir.join("extension.yaml");
    if !manifest_path.is_file() {
        return Err("extension.yaml missing".into());
    }
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let signature = read_signature(ext_dir)?;

    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;
    if !manifest.enabled {
        return Err(format!("extension '{}' is disabled in manifest", manifest.name));
    }
    let worker_rel = manifest.worker_binary.clone().ok_or_else(|| {
        format!(
            "extension '{}' does not declare worker_binary (not a format-v2 out-of-process worker)",
            manifest.name
        )
    })?;
    if manifest.commands.is_empty() {
        return Err(format!(
            "worker extension '{}' declares no commands",
            manifest.name
        ));
    }
    for cmd in &manifest.commands {
        validate_command_name(cmd)?;
    }

    let (canonical, bin_path, bin_hash, bin_bytes) =
        build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, &worker_rel)?;

    verify_canonical_against_keyset(
        ext_dir,
        &canonical,
        &signature,
        manifest.signer_key_id.as_deref(),
        keyset,
        now_epoch_s,
        require_pq,
    )?;

    Ok(VerifiedWorkerExtension {
        name: manifest.name,
        version: manifest.version,
        description: manifest.description,
        ext_dir: ext_dir.to_path_buf(),
        worker_binary_rel: worker_rel,
        worker_binary_path: bin_path,
        worker_binary_sha256: bin_hash,
        worker_binary_bytes: bin_bytes,
        worker_mode: manifest.worker_mode,
        commands: manifest.commands,
        lua_libraries: manifest.lua_libraries,
        limits: manifest.limits.clamped(),
    })
}

/// Verify a signed extension directory (format v1 or v2) against an explicit
/// 32-byte Ed25519 verifying key.
pub fn verify_extension_with_key(ext_dir: &Path, pubkey: &[u8; 32]) -> Result<String, String> {
    let manifest_path = ext_dir.join("extension.yaml");
    if !manifest_path.is_file() {
        return Err("extension.yaml missing".into());
    }
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let signature = read_signature(ext_dir)?;

    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;

    let canonical = match &manifest.worker_binary {
        Some(rel) => build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, rel)?.0,
        None => build_canonical_hashes_v1(&manifest, &manifest_bytes, ext_dir)?,
    };

    let verifying_key = VerifyingKey::from_bytes(pubkey)
        .map_err(|e| format!("verifying key rejected by ed25519-dalek: {}", e))?;
    verifying_key
        .verify_strict(canonical.as_bytes(), &signature)
        .map_err(|e| format!("signature rejected over canonical hashes: {}", e))?;

    Ok(manifest.name)
}

/// Strictly verify a format-v2 out-of-process worker extension against `AUTHOR_PUBKEY`.
pub fn verify_worker_extension(ext_dir: &Path) -> Result<VerifiedWorkerExtension, String> {
    verify_worker_extension_with_key(ext_dir, &AUTHOR_PUBKEY)
}

/// Strictly verify a format-v2 out-of-process worker extension against an explicit
/// 32-byte Ed25519 verifying key, returning the immutable verified binary bytes
/// ready for daemon-owned `0500` staging (eliminating TOCTOU races).
pub fn verify_worker_extension_with_key(
    ext_dir: &Path,
    pubkey: &[u8; 32],
) -> Result<VerifiedWorkerExtension, String> {
    let manifest_path = ext_dir.join("extension.yaml");
    if !manifest_path.is_file() {
        return Err("extension.yaml missing".into());
    }
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let signature = read_signature(ext_dir)?;

    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;

    if !manifest.enabled {
        return Err(format!("extension '{}' is disabled in manifest", manifest.name));
    }

    let worker_rel = manifest.worker_binary.clone().ok_or_else(|| {
        format!(
            "extension '{}' does not declare worker_binary (not a format-v2 out-of-process worker)",
            manifest.name
        )
    })?;
    if manifest.commands.is_empty() {
        return Err(format!(
            "worker extension '{}' declares no commands",
            manifest.name
        ));
    }
    for cmd in &manifest.commands {
        validate_command_name(cmd)?;
    }

    let (canonical, bin_path, bin_hash, bin_bytes) =
        build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, &worker_rel)?;

    let verifying_key = VerifyingKey::from_bytes(pubkey)
        .map_err(|e| format!("verifying key rejected by ed25519-dalek: {}", e))?;
    verifying_key
        .verify_strict(canonical.as_bytes(), &signature)
        .map_err(|e| format!("signature rejected over canonical hashes: {}", e))?;

    Ok(VerifiedWorkerExtension {
        name: manifest.name,
        version: manifest.version,
        description: manifest.description,
        ext_dir: ext_dir.to_path_buf(),
        worker_binary_rel: worker_rel,
        worker_binary_path: bin_path,
        worker_binary_sha256: bin_hash,
        worker_binary_bytes: bin_bytes,
        worker_mode: manifest.worker_mode,
        commands: manifest.commands,
        lua_libraries: manifest.lua_libraries,
        limits: manifest.limits.clamped(),
    })
}

/// Sign a format-v2 worker extension directory with a 32-byte Ed25519 signing seed,
/// returning the 64-byte raw signature bytes (for writing `extension.sig`).
pub fn sign_worker_extension(ext_dir: &Path, signing_seed: &[u8; 32]) -> Result<[u8; 64], String> {
    let manifest_path = ext_dir.join("extension.yaml");
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;
    let worker_rel = manifest
        .worker_binary
        .as_deref()
        .ok_or_else(|| "extension.yaml missing worker_binary".to_string())?;
    let (canonical, _, _, _) =
        build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, worker_rel)?;
    let sk = SigningKey::from_bytes(signing_seed);
    Ok(sk.sign(canonical.as_bytes()).to_bytes())
}

/// Sign a format-v2 worker extension directory with a 32-byte ML-DSA-65 (FIPS 204)
/// seed, returning the 3,309-byte PQ signature (for writing `extension.pq.sig`).
pub fn sign_worker_extension_pq(ext_dir: &Path, mldsa65_seed: &[u8; 32]) -> Result<Vec<u8>, String> {
    let manifest_path = ext_dir.join("extension.yaml");
    let manifest_bytes =
        std::fs::read(&manifest_path).map_err(|e| format!("read extension.yaml: {}", e))?;
    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    validate_identifier(&manifest.name)?;
    let worker_rel = manifest
        .worker_binary
        .as_deref()
        .ok_or_else(|| "extension.yaml missing worker_binary".to_string())?;
    let (canonical, _, _, _) =
        build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, worker_rel)?;
    crate::pq_crypto::mldsa65_sign(mldsa65_seed, canonical.as_bytes())
}

/// Strictly verify a format-v2 out-of-process worker extension against BOTH
/// Ed25519 (`extension.sig`) AND ML-DSA-65 (`extension.pq.sig`).
///
/// Fails closed if either signature is missing, malformed, or invalid.
pub fn verify_worker_extension_hybrid(
    ext_dir: &Path,
    ed25519_pubkey: &[u8; 32],
    mldsa65_pubkey: &[u8],
) -> Result<VerifiedWorkerExtension, String> {
    let verified = verify_worker_extension_with_key(ext_dir, ed25519_pubkey)?;
    let pq_sig_path = ext_dir.join("extension.pq.sig");
    if !pq_sig_path.is_file() {
        return Err("post-quantum extension.pq.sig missing".into());
    }
    let pq_sig =
        std::fs::read(&pq_sig_path).map_err(|e| format!("read extension.pq.sig: {}", e))?;
    let manifest_bytes = std::fs::read(ext_dir.join("extension.yaml"))
        .map_err(|e| format!("read extension.yaml: {}", e))?;
    let manifest: ExtensionManifest = serde_yaml::from_slice(&manifest_bytes)
        .map_err(|e| format!("parse extension.yaml: {}", e))?;
    let (canonical, _, _, _) =
        build_canonical_hashes_v2(&manifest, &manifest_bytes, ext_dir, &verified.worker_binary_rel)?;
    if !crate::pq_crypto::mldsa65_verify(mldsa65_pubkey, canonical.as_bytes(), &pq_sig) {
        return Err("post-quantum ML-DSA-65 signature rejected over canonical hashes".into());
    }
    Ok(verified)
}
