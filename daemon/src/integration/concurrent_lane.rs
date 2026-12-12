// Concurrent Lane — async-spawned command dispatch
//
// The "Concurrent lane" is one of two execution lanes the daemon supports (the
// other is "Ordered", which runs handlers synchronously inline in the
// consumer-group thread). The lane choice is declared per command via
// `CommandDescriptor.lane` (see handlers/types.rs::Lane) — most commands
// are idempotent FCALL wrappers or read-only and live on the Concurrent lane;
// a small set with cross-request causal semantics opt into Ordered.
//
// This module owns a single multi-threaded tokio runtime, lazily
// initialized at daemon startup via `init()`. Worker threads in the
// consumer-group dispatch loop call `try_spawn_concurrent()` to hand a
// command's async handler over to this runtime. The spawn is
// fire-and-forget: the handler writes its own response to the
// `{ss}:res:{request_id}` polling key and the worker thread immediately
// reads the next stream message without waiting.
//
// Why a single static runtime instead of one-per-worker:
//   - Reduces total thread count (one shared async worker pool vs. one
//     per consumer thread).
//   - Simpler graceful-shutdown story — the daemon owns the runtime,
//     drops it once during teardown.
//   - Async tasks can outlive the consumer thread that spawned them
//     (useful for slow-but-not-blocking commands like geometric_discover
//     against a large topology).
//
// Why fail-soft (init() is optional):
//   - Tests, single-shot CLI tools, and the asset_builder path call
//     process_command_batch without setting up a runtime — they should
//     keep working, just always-synchronous. `try_spawn_concurrent` returns
//     false in that case and the caller falls back to the sync handler.

use std::sync::Arc;
use std::sync::OnceLock;
use std::future::Future;

use log::{debug, error, info, warn};
use redis::aio::MultiplexedConnection;
use redis::Client;
use tokio::runtime::Runtime;
use tokio::sync::Mutex as AsyncMutex;

use crate::daemon::Command;

/// The Concurrent-lane runtime. Initialized once at daemon startup via `init()`.
static CONCURRENT_LANE_RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// Shared redis::Client for async-connection construction inside spawned
/// tasks. Cheap to clone (just an Arc<...> internally). Initialized
/// alongside the runtime.
static CONCURRENT_LANE_CLIENT: OnceLock<Arc<Client>> = OnceLock::new();

/// Cached shared multiplexed ValKey connection so Concurrent-lane commands
/// reuse a single TCP socket instead of opening a fresh connection per command
/// (audit performance finding: 305 connections for 300 pings).
static CONCURRENT_LANE_CONN: OnceLock<AsyncMutex<Option<MultiplexedConnection>>> = OnceLock::new();

async fn acquire_shared_conn(client: &Client) -> redis::RedisResult<MultiplexedConnection> {
    let slot = CONCURRENT_LANE_CONN.get_or_init(|| AsyncMutex::new(None));
    let mut guard = slot.lock().await;
    if let Some(ref conn) = *guard {
        return Ok(conn.clone());
    }
    let conn = client.get_multiplexed_async_connection().await?;
    *guard = Some(conn.clone());
    Ok(conn)
}

async fn invalidate_shared_conn() {
    if let Some(slot) = CONCURRENT_LANE_CONN.get() {
        let mut guard = slot.lock().await;
        *guard = None;
    }
}

async fn refresh_shared_conn(client: &Client) -> redis::RedisResult<MultiplexedConnection> {
    invalidate_shared_conn().await;
    acquire_shared_conn(client).await
}

fn is_transient_conn_error(e: &redis::RedisError) -> bool {
    e.is_io_error()
        || e.is_connection_dropped()
        || e.is_connection_refusal()
        || e.to_string().to_ascii_lowercase().contains("broken pipe")
}

/// Run an async Redis write closure on `conn`; if it fails with a broken/dropped
/// socket (e.g. idle ValKey TCP close), run `reconnect` once and retry the write
/// on the fresh connection. Kept generic so unit tests can pin retry semantics
/// without requiring a live ValKey socket.
async fn write_with_single_retry<C, T, E, F, Fut, R, RFut>(
    conn: &mut C,
    mut write_fn: F,
    mut reconnect_fn: R,
    should_retry: impl Fn(&E) -> bool,
) -> Result<(T, bool), E>
where
    C: Clone,
    F: FnMut(C) -> Fut,
    Fut: Future<Output = Result<T, E>>,
    R: FnMut() -> RFut,
    RFut: Future<Output = Result<C, E>>,
{
    match write_fn(conn.clone()).await {
        Ok(val) => Ok((val, false)),
        Err(first_err) if should_retry(&first_err) => {
            let fresh = reconnect_fn().await?;
            let val = write_fn(fresh.clone()).await?;
            *conn = fresh;
            Ok((val, true))
        }
        Err(err) => Err(err),
    }
}

/// Initialize the Concurrent-lane runtime + client. Call ONCE at daemon
/// startup, before any consumer worker spawns.
///
/// Idempotent: subsequent calls are no-ops (logs a warning).
///
/// # Arguments
///
/// * `client` - Shared redis::Client; spawned tasks use this to acquire
///   MultiplexedConnections for response writes.
/// * `worker_threads` - Size of the runtime's worker pool. 2-4 is
///   typically sufficient — Concurrent-lane handlers are
///   mostly I/O-bound FCALLs.
///
/// # Returns
///
/// `Ok(())` on success, `Err(...)` if the runtime couldn't be built.
pub fn init(client: Arc<Client>, worker_threads: usize) -> Result<(), String> {
    if CONCURRENT_LANE_RUNTIME.get().is_some() {
        warn!("concurrent_lane::init() called more than once — ignoring");
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads.max(1))
        .thread_name("gnode-concurrent-lane")
        .enable_all()
        .build()
        .map_err(|e| format!("Failed to build Concurrent-lane tokio runtime: {}", e))?;

    CONCURRENT_LANE_RUNTIME
        .set(rt)
        .map_err(|_| "Concurrent-lane runtime was set concurrently".to_string())?;
    CONCURRENT_LANE_CLIENT
        .set(client)
        .map_err(|_| "Concurrent-lane client was set concurrently".to_string())?;

    info!("Concurrent lane initialized ({} worker threads)", worker_threads);
    Ok(())
}

/// Check whether the Concurrent lane has been initialized.
pub fn is_initialized() -> bool {
    CONCURRENT_LANE_RUNTIME.get().is_some()
}

/// Spawn a future onto the Concurrent-lane runtime. Returns `true` if the
/// runtime was available and the future was queued, `false` otherwise
/// (caller should fall back to synchronous dispatch).
///
/// The future must be `'static + Send` — own everything it uses.
pub fn try_spawn_concurrent<F>(future: F) -> bool
where
    F: Future<Output = ()> + Send + 'static,
{
    match CONCURRENT_LANE_RUNTIME.get() {
        Some(rt) => {
            rt.spawn(future);
            true
        }
        None => false,
    }
}

/// Dispatch a command via the Concurrent lane. Used by command_processor's
/// dispatch loop for `Lane::Concurrent` commands that have an async handler
/// registered.
///
/// The function:
///   1. Acquires an async connection from the shared client.
///   2. Looks up the async handler in the global registry.
///   3. Awaits the handler.
///   4. Writes the response JSON to the `{ss}:res:{request_id}` polling
///      key (10 s TTL) — same key shape PHP clients poll on.
///   5. Emits a signed receipt to `{ss}:gnode:receipts:{env}` (receipt.rs;
///      suppressed when no ReceiptContext or signing fails).
///
/// Errors are logged but never propagated — the worker thread that
/// spawned this task has already moved on, so there's no caller to
/// surface to. Failures here are operationally visible via the
/// "[concurrent_lane]" log prefix.
pub async fn dispatch(
    command: Command,
    site_id: String,
    environment: Option<String>,
    debug_mode: bool,
) {
    let client = match CONCURRENT_LANE_CLIENT.get() {
        Some(c) => c,
        None => {
            error!("[concurrent_lane] dispatch called but client not initialized — dropping command {}", command.command);
            return;
        }
    };

    let mut conn = match acquire_shared_conn(client).await {
        Ok(c) => c,
        Err(e) => {
            error!(
                "[concurrent_lane] failed to acquire async connection for command {}: {}",
                command.command, e
            );
            return;
        }
    };

    let registry = crate::integration::command_handler::get_command_registry();

    let started = std::time::Instant::now();
    let result = match registry.get_async_handler(&command.command) {
        Some(handler) => {
            if debug_mode {
                debug!(
                    "[concurrent_lane] dispatching {} (id={}, site={})",
                    command.command, command.id, site_id
                );
            }
            handler(&command, &mut conn, &site_id, debug_mode).await
        }
        None => {
            // Defensive: try_spawn_concurrent should only be reached after
            // has_async() returned true, so this is a logic bug.
            error!(
                "[concurrent_lane] no async handler for {} despite has_async=true at dispatch time",
                command.command
            );
            return;
        }
    };

    // The work this estate actually serves arrives on this lane — every
    // template_fragment quimba_cafe renders — so a sampler fed only by the Ordered
    // lane measured nothing and the load axis stayed `unknown` for a node that was
    // serving. Same builder as the Ordered lane, so the lane stays invisible in the
    // measurement.
    if let Some(obs) = crate::integration::sampler::node_observation_cmd(
        &command.command,
        started.elapsed().as_millis() as u64,
        result.status != "error",
    ) {
        if let Err(e) = obs.query_async::<String>(&mut conn).await {
            if is_transient_conn_error(&e) {
                if let Ok(fresh) = refresh_shared_conn(client).await {
                    conn = fresh;
                    let _: redis::RedisResult<String> = obs.query_async(&mut conn).await;
                }
            }
        }
    }

    let response = result.to_response(&command.id);

    // Where the reply goes, what it contains and how long it lives are decided
    // in integration::response_key, which the Ordered lane also calls. The lane
    // a command took must not be observable to the caller, and that only stays
    // true if neither lane owns a copy of this rule.
    if let Some(plan) = crate::integration::response_key::plan(&command, site_id.as_str(), &response)
    {
        let write = plan.command();
        let request_id = plan.request_id;
        let response_key = plan.key;
        let response_json = plan.json;
        let key_site = if command.site_id.is_empty() {
            site_id.as_str()
        } else {
            command.site_id.as_str()
        };

        let write_result: redis::RedisResult<(Option<String>, bool)> = write_with_single_retry(
            &mut conn,
            |mut c| {
                let cmd = write.clone();
                async move { cmd.query_async(&mut c).await }
            },
            || refresh_shared_conn(client),
            |_| true,
        )
        .await;

        match write_result {
            Ok((_, true)) => {
                warn!(
                    "[concurrent_lane] reconnected stale ValKey socket and wrote response to {}",
                    response_key
                );
            }
            Ok((_, false)) => {
                if debug_mode {
                    debug!("[concurrent_lane] response written to {}", response_key);
                }
            }
            Err(e) => {
                invalidate_shared_conn().await;
                error!(
                    "[concurrent_lane] failed to write response to {} (after reconnect retry): {}",
                    response_key, e
                );
            }
        }

        // Durable channel: a signed receipt beside the ephemeral reply
        // (additive; see contract §6, emit-then-remove).
        let now = crate::integration::receipt::now_ms();
        let env = environment.or_else(|| {
            crate::integration::receipt::receipt_context().map(|c| c.environment.clone())
        });
        if let (Some(env), Some(receipt)) = (env, crate::integration::receipt::signed_response_receipt(
            &request_id,
            &command.command,
            &response.status,
            response.error.clone(),
            key_site,
            &response_key,
            &response_json,
            now,
        )) {
            match crate::integration::receipt::emit_receipt_async(&mut conn, &receipt, &env, now).await
            {
                Ok(id) => crate::integration::receipt::log_first_emission(
                    &crate::integration::receipt::receipt_stream_key(key_site, &env), &id),
                Err(e) if is_transient_conn_error(&e) => {
                    if let Ok(fresh) = refresh_shared_conn(client).await {
                        conn = fresh;
                        match crate::integration::receipt::emit_receipt_async(&mut conn, &receipt, &env, now).await {
                            Ok(id) => crate::integration::receipt::log_first_emission(
                                &crate::integration::receipt::receipt_stream_key(key_site, &env), &id),
                            Err(e2) => warn!("[concurrent_lane] receipt emit failed for {} after reconnect: {}", request_id, e2),
                        }
                    } else {
                        warn!("[concurrent_lane] receipt emit failed for {}: {}", request_id, e);
                    }
                }
                Err(e) => warn!("[concurrent_lane] receipt emit failed for {}: {}", request_id, e),
            }
        }
    } else {
        if debug_mode {
            debug!(
                "[concurrent_lane] command {} had no id and no _request_id — skipping response write",
                command.command
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_retries_once_after_broken_pipe_and_replaces_connection() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let mut conn = "stale-socket";
            let mut reconnects = 0usize;

            let res = write_with_single_retry(
                &mut conn,
                |cur| async move {
                    if cur == "stale-socket" {
                        Err("broken pipe")
                    } else {
                        Ok("OK")
                    }
                },
                || {
                    reconnects += 1;
                    async { Ok("fresh-socket") }
                },
                |e| *e == "broken pipe",
            )
            .await;

            assert_eq!(res, Ok(("OK", true)));
            assert_eq!(reconnects, 1);
            assert_eq!(conn, "fresh-socket");
        });
    }

    #[test]
    fn write_does_not_reconnect_when_first_attempt_succeeds() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let mut conn = "healthy-socket";
            let mut reconnects = 0usize;

            let res = write_with_single_retry(
                &mut conn,
                |_| async { Ok::<_, &str>("OK") },
                || {
                    reconnects += 1;
                    async { Ok("fresh-socket") }
                },
                |_| true,
            )
            .await;

            assert_eq!(res, Ok(("OK", false)));
            assert_eq!(reconnects, 0);
            assert_eq!(conn, "healthy-socket");
        });
    }
}
