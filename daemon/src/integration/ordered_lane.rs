//! Ordered-lane per-command timeout & per-tenant bulkhead.
//!
//! `Lane::Ordered` commands (`channel_open`, `channel_close`, `config_set`,
//! `topology_edge_*`) run synchronously on the consumer thread to preserve
//! strict FIFO ordering. Without a hard per-command deadline and per-tenant
//! bulkhead, a stalled ValKey call or abusive tenant on an Ordered command
//! could block every other tenant sharing the consumer thread.
//!
//! This module closes that availability gap with two complementary layers:
//! 1. **Kernel socket deadlines**: sets `SO_RCVTIMEO` and `SO_SNDTIMEO` on the
//!    `redis::Connection` to `GNODE_ORDERED_TIMEOUT_MS` (default 5,000 ms,
//!    clamped 250..=30,000 ms) for the duration of every Ordered handler and
//!    restores them on exit.
//! 2. **Per-tenant Ordered bulkhead**: tracks consecutive Ordered timeouts per
//!    tenant; after `GNODE_ORDERED_BULKHEAD_THRESHOLD` (default 3) consecutive
//!    timeouts, that tenant's Ordered commands fail fast for
//!    `GNODE_ORDERED_BULKHEAD_COOLDOWN_MS` (default 10,000 ms) while all other
//!    tenants continue executing with zero delay.

use std::collections::HashMap;
use std::sync::{mpsc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use log::warn;
use redis::Connection;

use crate::daemon::Command;
use crate::integration::handlers::types::{CommandHandlerFn, CommandResult};

pub const DEFAULT_ORDERED_TIMEOUT_MS: u64 = 5_000;
pub const MIN_ORDERED_TIMEOUT_MS: u64 = 250;
pub const MAX_ORDERED_TIMEOUT_MS: u64 = 30_000;

pub const DEFAULT_BULKHEAD_THRESHOLD: u32 = 3;
pub const DEFAULT_BULKHEAD_COOLDOWN_MS: u64 = 10_000;

/// Resolve the configured per-command timeout for `Lane::Ordered`.
pub fn ordered_timeout() -> Duration {
    let ms = std::env::var("GNODE_ORDERED_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_ORDERED_TIMEOUT_MS)
        .clamp(MIN_ORDERED_TIMEOUT_MS, MAX_ORDERED_TIMEOUT_MS);
    Duration::from_millis(ms)
}

fn bulkhead_threshold() -> u32 {
    std::env::var("GNODE_ORDERED_BULKHEAD_THRESHOLD")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(DEFAULT_BULKHEAD_THRESHOLD)
        .clamp(1, 50)
}

fn bulkhead_cooldown() -> Duration {
    let ms = std::env::var("GNODE_ORDERED_BULKHEAD_COOLDOWN_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_BULKHEAD_COOLDOWN_MS)
        .clamp(100, 120_000);
    Duration::from_millis(ms)
}

#[derive(Debug, Default, Clone)]
struct TenantBulkheadState {
    consecutive_timeouts: u32,
    open_until: Option<Instant>,
    total_timeouts: u64,
    total_rejected: u64,
}

/// Per-tenant circuit bulkhead isolating slow/stalled Ordered-lane callers.
pub struct OrderedBulkhead {
    tenants: Mutex<HashMap<String, TenantBulkheadState>>,
    threshold: u32,
    cooldown: Duration,
}

impl OrderedBulkhead {
    pub fn new(threshold: u32, cooldown: Duration) -> Self {
        Self {
            tenants: Mutex::new(HashMap::new()),
            threshold: threshold.max(1),
            cooldown,
        }
    }

    /// Fail fast if `tenant` currently has an open Ordered-lane bulkhead.
    pub fn check(&self, tenant: &str) -> Result<(), String> {
        let mut map = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = map.get_mut(tenant) else {
            return Ok(());
        };
        if let Some(until) = state.open_until {
            let now = Instant::now();
            if now < until {
                state.total_rejected = state.total_rejected.saturating_add(1);
                let rem_ms = until.duration_since(now).as_millis();
                return Err(format!(
                    "ordered lane bulkhead open for tenant '{}' ({}ms remaining after {} consecutive timeouts)",
                    tenant, rem_ms, state.consecutive_timeouts
                ));
            }
            // Cooldown elapsed: allow a half-open recovery probe.
            state.open_until = None;
        }
        Ok(())
    }

    pub fn record_success(&self, tenant: &str) {
        let mut map = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = map.get_mut(tenant) {
            state.consecutive_timeouts = 0;
            state.open_until = None;
        }
    }

    pub fn record_timeout(&self, tenant: &str) {
        let mut map = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
        let state = map.entry(tenant.to_string()).or_default();
        state.consecutive_timeouts = state.consecutive_timeouts.saturating_add(1);
        state.total_timeouts = state.total_timeouts.saturating_add(1);
        if state.consecutive_timeouts >= self.threshold {
            state.open_until = Some(Instant::now() + self.cooldown);
            warn!(
                "Ordered-lane bulkhead OPEN for tenant '{}' for {:?} after {} consecutive timeouts",
                tenant, self.cooldown, state.consecutive_timeouts
            );
        }
    }

    pub fn telemetry(&self) -> serde_json::Value {
        let map = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let open_tenants: Vec<&str> = map
            .iter()
            .filter(|(_, s)| s.open_until.is_some_and(|u| u > now))
            .map(|(k, _)| k.as_str())
            .collect();
        let total_timeouts: u64 = map.values().map(|s| s.total_timeouts).sum();
        let total_rejected: u64 = map.values().map(|s| s.total_rejected).sum();
        serde_json::json!({
            "timeout_ms": ordered_timeout().as_millis(),
            "bulkhead_threshold": self.threshold,
            "bulkhead_cooldown_ms": self.cooldown.as_millis(),
            "open_tenants": open_tenants,
            "total_timeouts": total_timeouts,
            "total_rejected": total_rejected,
        })
    }
}

static GLOBAL_BULKHEAD: OnceLock<OrderedBulkhead> = OnceLock::new();

pub fn global_bulkhead() -> &'static OrderedBulkhead {
    GLOBAL_BULKHEAD.get_or_init(|| OrderedBulkhead::new(bulkhead_threshold(), bulkhead_cooldown()))
}

/// Detect whether a handler error was caused by a kernel socket timeout.
fn looks_like_timeout(err: Option<&str>) -> bool {
    let Some(msg) = err else {
        return false;
    };
    let lower = msg.to_ascii_lowercase();
    lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("would block")
        || lower.contains("resource temporarily unavailable")
}

/// Execute a synchronous `Lane::Ordered` handler with:
/// 1. Per-tenant bulkhead admission check (fail-fast if tenant is in cooldown),
/// 2. Kernel socket `SO_RCVTIMEO` + `SO_SNDTIMEO` bounded to `ordered_timeout()`,
/// 3. Guaranteed socket timeout restoration and bulkhead state update.
pub fn execute_ordered(
    handler: CommandHandlerFn,
    command: &Command,
    conn: &mut Connection,
    tenant: &str,
    debug_mode: bool,
) -> CommandResult {
    let bulkhead = global_bulkhead();
    if let Err(msg) = bulkhead.check(tenant) {
        return CommandResult::error(msg);
    }

    let timeout = ordered_timeout();
    let _ = conn.set_read_timeout(Some(timeout));
    let _ = conn.set_write_timeout(Some(timeout));

    let started = Instant::now();
    let result = handler(command, conn, tenant, debug_mode);
    let elapsed = started.elapsed();

    // Always restore unbounded blocking defaults for consumer-group XREADGROUP loops.
    let _ = conn.set_read_timeout(None);
    let _ = conn.set_write_timeout(None);

    let timed_out = elapsed >= timeout
        || (result.status == "error" && looks_like_timeout(result.error.as_deref()));

    if timed_out {
        bulkhead.record_timeout(tenant);
        if result.status != "error" || !looks_like_timeout(result.error.as_deref()) {
            return CommandResult::error(format!(
                "ordered command '{}' exceeded {}ms timeout budget (elapsed {}ms)",
                command.command,
                timeout.as_millis(),
                elapsed.as_millis()
            ));
        }
    } else {
        bulkhead.record_success(tenant);
    }

    result
}

/// Run an arbitrary non-socket Ordered operation with a hard thread watchdog
/// deadline and per-tenant bulkhead isolation.
pub fn execute_with_watchdog<F>(
    bulkhead: &OrderedBulkhead,
    tenant: &str,
    command_name: &str,
    timeout: Duration,
    work: F,
) -> CommandResult
where
    F: FnOnce() -> CommandResult + Send + 'static,
{
    if let Err(msg) = bulkhead.check(tenant) {
        return CommandResult::error(msg);
    }

    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = tx.send(work());
    });

    match rx.recv_timeout(timeout) {
        Ok(res) => {
            bulkhead.record_success(tenant);
            res
        }
        Err(_) => {
            bulkhead.record_timeout(tenant);
            CommandResult::error(format!(
                "ordered command '{}' timed out after {}ms (bulkhead recorded)",
                command_name,
                timeout.as_millis()
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ordered_watchdog_enforces_timeout_and_isolates_tenants_via_bulkhead() {
        let bh = OrderedBulkhead::new(2, Duration::from_millis(120));

        // Fast ordered commands succeed in FIFO order.
        let ok1 = execute_with_watchdog(&bh, "site_a", "config_set", Duration::from_millis(200), || {
            CommandResult::success(json!({"seq": 1}))
        });
        assert_eq!(ok1.status, "ok");

        // Two consecutive hangs for site_bad trip site_bad's bulkhead.
        let t0 = Instant::now();
        let h1 = execute_with_watchdog(&bh, "site_bad", "channel_open", Duration::from_millis(40), || {
            std::thread::sleep(Duration::from_millis(250));
            CommandResult::success(json!({}))
        });
        assert_eq!(h1.status, "error");
        assert!(h1.error.as_deref().unwrap().contains("timed out"));
        assert!(t0.elapsed() < Duration::from_millis(150));

        let h2 = execute_with_watchdog(&bh, "site_bad", "channel_open", Duration::from_millis(40), || {
            std::thread::sleep(Duration::from_millis(250));
            CommandResult::success(json!({}))
        });
        assert_eq!(h2.status, "error");

        // 3rd call for site_bad fails IMMEDIATELY (bulkhead open) without sleeping!
        let t_fast = Instant::now();
        let rejected = execute_with_watchdog(&bh, "site_bad", "channel_open", Duration::from_millis(200), || {
            CommandResult::success(json!({"should_not_run": true}))
        });
        assert_eq!(rejected.status, "error");
        assert!(rejected.error.as_deref().unwrap().contains("bulkhead open"));
        assert!(t_fast.elapsed() < Duration::from_millis(20));

        // Meanwhile, site_a is 100% unaffected and runs immediately!
        let other = execute_with_watchdog(&bh, "site_a", "topology_edge_add", Duration::from_millis(200), || {
            CommandResult::success(json!({"isolated": true}))
        });
        assert_eq!(other.status, "ok");
        assert_eq!(other.result.unwrap()["isolated"], true);

        // After cooldown elapses, site_bad recovers cleanly.
        std::thread::sleep(Duration::from_millis(140));
        let recovered = execute_with_watchdog(&bh, "site_bad", "channel_open", Duration::from_millis(200), || {
            CommandResult::success(json!({"recovered": true}))
        });
        assert_eq!(recovered.status, "ok");
    }
}
