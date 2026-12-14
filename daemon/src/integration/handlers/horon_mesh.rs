//! Native `horon 0.20.1` Mesh Orchestrator Command Handlers & Persistent Projection Registry.
//!
//! Commands:
//! - `stratified_discover` / `STRATIFIED_DISCOVER`: two-stage Stage-1 categorical +
//!   Stage-2 Q64.64 asymmetric shortfall ranking + SHA3-256 `QueryReceipt` (tenant-isolated).
//! - `pareto_discover` / `PARETO_DISCOVER`: exact multi-objective Pareto non-dominated
//!   frontier + SHA3-256 `QueryReceipt` (tenant-isolated).
//! - `topology_checkpoint` / `TOPOLOGY_CHECKPOINT`: compact, seal epoch, verify `fsck`,
//!   and emit an Ed25519 C2SP-style `SignedCheckpoint` for zero-credential edge mirrors
//!   (operator-only).
//! - `topology_what_if` / `TOPOLOGY_WHAT_IF`: speculative dry-run simulation on an
//!   isolated `.htt` clone returning baseline vs. simulated routing diff and receipts
//!   with zero live mutation (operator-only).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use lazy_static::lazy_static;
use log::{debug, warn};
use redis::aio::MultiplexedConnection as AsyncConnection;
use redis::Connection;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::constellation::Constellation;
use crate::daemon::Command;
use crate::horon_mesh::{
    load_or_generate_signing_seed, HoronTopologyProjection, MeshQueryParams, WhatIfMutation,
};

use super::types::{
    AsyncCommandHandlerFn, CommandDescriptor, CommandHandlerFn, CommandResult, Lane,
};

lazy_static! {
    static ref SIGNING_SEED: [u8; 32] = load_or_generate_signing_seed();
    static ref PROJECTIONS: Mutex<HashMap<(PathBuf, String), Arc<HoronTopologyProjection>>> =
        Mutex::new(HashMap::new());
}

static EPHEMERAL_HORON_DIR: OnceLock<tempfile::TempDir> = OnceLock::new();

/// Resolve the persistent Horon topology directory:
/// 1. `GNODE_HORON_DIR` environment variable (recommended in production `daemon.env`)
/// 2. `./.gnode/horon` when the daemon's `.gnode` state directory already exists and is writable
/// 3. Ephemeral process-scoped `TempDir` fallback (for isolated unit tests / dev runs)
pub fn projection_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("GNODE_HORON_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir.trim());
        }
    }
    let default_state_parent = PathBuf::from(".gnode");
    if default_state_parent.is_dir() {
        let candidate = default_state_parent.join("horon");
        if std::fs::create_dir_all(&candidate).is_ok() {
            return candidate;
        }
    }
    EPHEMERAL_HORON_DIR
        .get_or_init(|| {
            let td = tempfile::Builder::new()
                .prefix("gnode-horon-")
                .tempdir()
                .expect("failed to create ephemeral Horon topology directory");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(td.path(), std::fs::Permissions::from_mode(0o700));
            }
            warn!(
                "GNODE_HORON_DIR not set and .gnode/ unavailable; using ephemeral Horon topology dir {}",
                td.path().display()
            );
            td
        })
        .path()
        .to_path_buf()
}

/// Obtain (or lazily open) the persistent `HoronTopologyProjection` for `constellation_name`.
pub fn projection_for(constellation_name: &str) -> Result<Arc<HoronTopologyProjection>, String> {
    let dir = projection_dir();
    let cache_key = (dir.clone(), constellation_name.to_string());
    let mut map = PROJECTIONS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = map.get(&cache_key) {
        return Ok(Arc::clone(existing));
    }
    let safe_name: String = constellation_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let path = dir.join(format!("{}-topology.htt", safe_name));
    let origin = format!("gnode/{}/topology.htt", safe_name);
    let proj = Arc::new(HoronTopologyProjection::open(path, origin, *SIGNING_SEED)?);
    map.insert(cache_key, Arc::clone(&proj));
    Ok(proj)
}

/// Remove the cached Horon projection for `constellation_name` (in the current
/// `projection_dir()`) so its underlying `.htt` file handle and exclusive lock
/// are released once any outstanding `Arc` references are dropped.
pub fn evict_projection(constellation_name: &str) {
    let dir = projection_dir();
    let cache_key = (dir, constellation_name.to_string());
    let mut map = PROJECTIONS.lock().unwrap_or_else(|e| e.into_inner());
    map.remove(&cache_key);
}

/// Sync (O(1) generation fast-path) and return the Horon projection for `c`.
pub fn sync_constellation(
    conn: &mut Connection,
    c: &Constellation,
) -> Result<Arc<HoronTopologyProjection>, String> {
    let proj = projection_for(&c.name)?;
    proj.sync_from_valkey(conn, &c.key())?;
    Ok(proj)
}

/// Async twin of [`sync_constellation`].
pub async fn sync_constellation_async(
    conn: &mut AsyncConnection,
    c: &Constellation,
) -> Result<Arc<HoronTopologyProjection>, String> {
    let proj = projection_for(&c.name)?;
    proj.sync_from_valkey_async(conn, &c.key()).await?;
    Ok(proj)
}

/// Push-sync newly registered/placed entities into the local Horon projection immediately
/// after ValKey accepts the write. Never fails the already-committed ValKey write: on
/// local I/O error, logs a warning and invalidates the sync cache so the next read reconciles.
pub fn push_sync_after_register(
    conn: &mut Connection,
    c: &Constellation,
    entity_ids: &[&str],
    expected_gen_steps: u64,
) {
    match projection_for(&c.name) {
        Ok(proj) => {
            if let Err(e) = proj.push_sync_entities_from_valkey(
                conn,
                &c.key(),
                entity_ids,
                expected_gen_steps,
            ) {
                warn!("Horon push-sync after register ({}) failed: {}", c.name, e);
                proj.invalidate_sync_cache();
            }
        }
        Err(e) => warn!("Horon projection_for({}) unavailable for push-sync: {}", c.name, e),
    }
}

/// Async twin of [`push_sync_after_register`].
pub async fn push_sync_after_register_async(
    conn: &mut AsyncConnection,
    c: &Constellation,
    entity_ids: &[&str],
    expected_gen_steps: u64,
) {
    match projection_for(&c.name) {
        Ok(proj) => {
            if let Err(e) = proj
                .push_sync_entities_from_valkey_async(conn, &c.key(), entity_ids, expected_gen_steps)
                .await
            {
                warn!("Horon async push-sync after register ({}) failed: {}", c.name, e);
                proj.invalidate_sync_cache();
            }
        }
        Err(e) => warn!("Horon projection_for({}) unavailable for async push-sync: {}", c.name, e),
    }
}

/// Push-remove a deregistered entity (and its cascaded placements) from the local Horon projection.
pub fn push_sync_after_deregister(conn: &mut Connection, c: &Constellation, entity_id: &str) {
    match projection_for(&c.name) {
        Ok(proj) => {
            if let Err(e) = proj.push_remove_entity_from_valkey(conn, &c.key(), entity_id) {
                warn!("Horon push-remove after deregister ({}) failed: {}", c.name, e);
                proj.invalidate_sync_cache();
            }
        }
        Err(e) => warn!("Horon projection_for({}) unavailable for push-remove: {}", c.name, e),
    }
}

/// Async twin of [`push_sync_after_deregister`].
pub async fn push_sync_after_deregister_async(
    conn: &mut AsyncConnection,
    c: &Constellation,
    entity_id: &str,
) {
    match projection_for(&c.name) {
        Ok(proj) => {
            if let Err(e) = proj
                .push_remove_entity_from_valkey_async(conn, &c.key(), entity_id)
                .await
            {
                warn!("Horon async push-remove after deregister ({}) failed: {}", c.name, e);
                proj.invalidate_sync_cache();
            }
        }
        Err(e) => warn!("Horon projection_for({}) unavailable for async push-remove: {}", c.name, e),
    }
}

/// Register all Horon mesh orchestrator command handlers.
pub fn register(
    handlers: &mut HashMap<String, CommandHandlerFn>,
    _async_handlers: &mut HashMap<String, AsyncCommandHandlerFn>,
    descriptors: &mut Vec<CommandDescriptor>,
) {
    handlers.insert(
        "stratified_discover".to_string(),
        handle_stratified_discover as CommandHandlerFn,
    );
    handlers.insert(
        "STRATIFIED_DISCOVER".to_string(),
        handle_stratified_discover as CommandHandlerFn,
    );
    handlers.insert(
        "pareto_discover".to_string(),
        handle_pareto_discover as CommandHandlerFn,
    );
    handlers.insert(
        "PARETO_DISCOVER".to_string(),
        handle_pareto_discover as CommandHandlerFn,
    );
    handlers.insert(
        "topology_checkpoint".to_string(),
        handle_topology_checkpoint as CommandHandlerFn,
    );
    handlers.insert(
        "TOPOLOGY_CHECKPOINT".to_string(),
        handle_topology_checkpoint as CommandHandlerFn,
    );
    handlers.insert(
        "topology_what_if".to_string(),
        handle_topology_what_if as CommandHandlerFn,
    );
    handlers.insert(
        "TOPOLOGY_WHAT_IF".to_string(),
        handle_topology_what_if as CommandHandlerFn,
    );

    descriptors.push(CommandDescriptor {
        name: "stratified_discover",
        category: "orchestration",
        description: "Two-stage stratified geometric discovery over the Horon topology projection: exact Stage-1 categorical predicates followed by Stage-2 Q64.64 asymmetric SLA shortfall ranking with replayable SHA3-256 QueryReceipt.",
        params_schema: json!({
            "type": "object",
            "properties": {
                "shape": {"type": "string"},
                "environment": {"type": "string"},
                "filters": {"type": "array"},
                "objectives": {"type": "array"},
                "norm": {"type": "string", "enum": ["l1", "l2", "chebyshev"]},
                "prefer_headroom": {"type": "boolean"},
                "limit": {"type": "integer"}
            }
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string"},
                "engine": {"type": "string"},
                "total_matches": {"type": "integer"},
                "results": {"type": "array"},
                "receipt": {"type": "object"}
            }
        }),
        example: r#"{"cmd":"stratified_discover","params":{"filters":[{"key":"region","op":"eq","value":"eu-central"},{"key":"tee","op":"eq","value":"tdx"}],"objectives":[{"axis":"vram_gb","direction":"at_least","target":"80","weight":"2"},{"axis":"latency_ms","direction":"at_most","target":"50","weight":"1"}],"limit":3}}"#,
        async_capable: false,
        lane: Lane::Concurrent,
    });

    descriptors.push(CommandDescriptor {
        name: "pareto_discover",
        category: "orchestration",
        description: "Compute the exact multi-objective Pareto non-dominated frontier over Stage-1 surviving constellation entities using Q64.64 arithmetic, with a replayable SHA3-256 QueryReceipt.",
        params_schema: json!({
            "type": "object",
            "properties": {
                "shape": {"type": "string"},
                "environment": {"type": "string"},
                "filters": {"type": "array"},
                "objectives": {"type": "array"},
                "limit": {"type": "integer"}
            }
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string"},
                "engine": {"type": "string"},
                "total_matches": {"type": "integer"},
                "results": {"type": "array"},
                "receipt": {"type": "object"}
            }
        }),
        example: r#"{"cmd":"pareto_discover","params":{"filters":[{"key":"domain","op":"eq","value":"inference"}],"objectives":[{"axis":"latency_ms","direction":"at_most","target":"30"},{"axis":"cost_per_unit","direction":"at_most","target":"0.01"}]}}"#,
        async_capable: false,
        lane: Lane::Concurrent,
    });

    descriptors.push(CommandDescriptor {
        name: "topology_checkpoint",
        category: "orchestration",
        description: "Sync, compact, seal a Horon epoch, verify fsck health, and emit an Ed25519 C2SP-style SignedCheckpoint for zero-credential edge mirror pullers (operator-only).",
        params_schema: json!({
            "type": "object",
            "properties": {
                "constellation": {"type": "string"},
                "sync": {"type": "boolean"}
            }
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "origin": {"type": "string"},
                "epoch": {"type": "integer"},
                "next_seq": {"type": "integer"},
                "file_bytes": {"type": "integer"},
                "sha256": {"type": "string"},
                "public_key_hex": {"type": "string"},
                "x_horon_signature": {"type": "string"},
                "note": {"type": "string"},
                "fsck_status": {"type": "string"}
            }
        }),
        example: r#"{"cmd":"topology_checkpoint","params":{"sync":true}}"#,
        async_capable: false,
        lane: Lane::Concurrent,
    });

    descriptors.push(CommandDescriptor {
        name: "topology_what_if",
        category: "orchestration",
        description: "Speculative dry-run routing simulation on an isolated Horon clone: applies hypothetical drains, load spikes, or placements and returns baseline vs. simulated rankings, Pareto frontier, and diff without mutating live topology (operator-only).",
        params_schema: json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string", "enum": ["stratified", "pareto"]},
                "query": {"type": "object"},
                "mutations": {"type": "array"}
            },
            "required": ["query", "mutations"]
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "mode": {"type": "string"},
                "mutations_applied": {"type": "integer"},
                "live_mutated": {"type": "boolean"},
                "baseline": {"type": "object"},
                "simulated": {"type": "object"},
                "diff": {"type": "object"}
            }
        }),
        example: r#"{"cmd":"topology_what_if","params":{"mode":"stratified","query":{"objectives":[{"axis":"health","target":"1"},{"axis":"load","target":"0.5"}]},"mutations":[{"op":"drain","entity_id":"gpu-eu-1"}]}}"#,
        async_capable: false,
        lane: Lane::Concurrent,
    });
}

fn sync_projection_from_valkey(
    conn: &mut Connection,
    site_id: &str,
    constellation_override: Option<&str>,
) -> Result<(Arc<HoronTopologyProjection>, String), String> {
    let c = match constellation_override {
        Some(name) if !name.is_empty() => crate::constellation::Constellation::new(name),
        _ => crate::constellation::for_entity(conn, site_id),
    };
    let proj = projection_for(&c.name)?;
    proj.sync_from_valkey(conn, &c.key())?;
    Ok((proj, c.name))
}

pub fn handle_stratified_discover(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling stratified_discover command: {}", command.id);
    }
    let params: MeshQueryParams = match serde_json::from_value(command.parameters.clone()) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(format!("Invalid stratified_discover parameters: {}", e)),
    };
    if params.entities.is_some() {
        return CommandResult::error(
            "stratified_discover does not accept caller-supplied entities (use operator topology_what_if for speculative runs)",
        );
    }
    let (proj, _) = match sync_projection_from_valkey(conn, site_id, None) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    match proj.stratified_discover(site_id, &params) {
        Ok(val) => CommandResult::success(val),
        Err(e) => CommandResult::error(e),
    }
}

pub fn handle_pareto_discover(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling pareto_discover command: {}", command.id);
    }
    let params: MeshQueryParams = match serde_json::from_value(command.parameters.clone()) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(format!("Invalid pareto_discover parameters: {}", e)),
    };
    if params.entities.is_some() {
        return CommandResult::error(
            "pareto_discover does not accept caller-supplied entities (use operator topology_what_if for speculative runs)",
        );
    }
    let (proj, _) = match sync_projection_from_valkey(conn, site_id, None) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    match proj.pareto_discover(site_id, &params) {
        Ok(val) => CommandResult::success(val),
        Err(e) => CommandResult::error(e),
    }
}

pub fn handle_topology_checkpoint(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling topology_checkpoint command: {}", command.id);
    }
    if !super::introspection::is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not issue topology_checkpoint: checkpoints belong to the operator",
            site_id
        ));
    }
    let constellation = command
        .parameters
        .get("constellation")
        .and_then(Value::as_str);
    let do_sync = command
        .parameters
        .get("sync")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let c = match constellation {
        Some(name) if !name.is_empty() => crate::constellation::Constellation::new(name),
        _ => crate::constellation::for_entity(conn, site_id),
    };
    let proj = match projection_for(&c.name) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    if do_sync {
        if let Err(e) = proj.sync_from_valkey(conn, &c.key()) {
            return CommandResult::error(e);
        }
    }
    match proj.export_signed_checkpoint() {
        Ok(bundle) => CommandResult::success(serde_json::to_value(bundle).unwrap_or_else(|_| json!({}))),
        Err(e) => CommandResult::error(e),
    }
}

#[derive(Debug, Deserialize)]
struct WhatIfParams {
    #[serde(default = "default_stratified")]
    mode: String,
    #[serde(default)]
    constellation: Option<String>,
    query: MeshQueryParams,
    #[serde(default)]
    mutations: Vec<WhatIfMutation>,
}

fn default_stratified() -> String {
    "stratified".to_string()
}

pub fn handle_topology_what_if(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling topology_what_if command: {}", command.id);
    }
    if !super::introspection::is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not run topology_what_if: speculative simulations belong to the operator",
            site_id
        ));
    }
    let params: WhatIfParams = match serde_json::from_value(command.parameters.clone()) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(format!("Invalid topology_what_if parameters: {}", e)),
    };
    let (proj, _) = match sync_projection_from_valkey(
        conn,
        site_id,
        params.constellation.as_deref(),
    ) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    match proj.simulate_what_if(site_id, &params.query, &params.mode, &params.mutations) {
        Ok(val) => CommandResult::success(val),
        Err(e) => CommandResult::error(e),
    }
}
