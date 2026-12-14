// Direct Channel Command Handlers
//
// Handles: channel_open, channel_close, channel_info, channel_list
// These commands provision and manage direct inter-service communication channels.
// gNode creates the stream + consumer groups, then clients talk directly.
//
// Two modes:
//   temporary  — TTL-based, auto-expires
//   persistent — no TTL, explicit close only

use std::collections::HashMap;
use std::pin::Pin;
use std::future::Future;
use redis::Connection;
use redis::aio::MultiplexedConnection as AsyncConnection;
use log::debug;
use serde_json::json;
use crate::daemon::{Command, GNodeDaemon};

use super::types::{CommandResult, CommandDescriptor, CommandHandlerFn, AsyncCommandHandlerFn, Lane};

/// Register all direct channel command handlers
pub fn register(
    handlers: &mut HashMap<String, CommandHandlerFn>,
    async_handlers: &mut HashMap<String, AsyncCommandHandlerFn>,
    descriptors: &mut Vec<CommandDescriptor>,
) {
    // Sync handlers
    handlers.insert("channel_open".to_string(), handle_channel_open as CommandHandlerFn);
    handlers.insert("direct_provision".to_string(), handle_channel_open as CommandHandlerFn);
    handlers.insert("channel_close".to_string(), handle_channel_close as CommandHandlerFn);
    handlers.insert("direct_close".to_string(), handle_channel_close as CommandHandlerFn);
    handlers.insert("channel_info".to_string(), handle_channel_info as CommandHandlerFn);
    handlers.insert("direct_info".to_string(), handle_channel_info as CommandHandlerFn);
    handlers.insert("channel_list".to_string(), handle_channel_list as CommandHandlerFn);
    handlers.insert("direct_list".to_string(), handle_channel_list as CommandHandlerFn);
    handlers.insert("pq_handshake".to_string(), handle_pq_handshake as CommandHandlerFn);
    handlers.insert("PQ_HANDSHAKE".to_string(), handle_pq_handshake as CommandHandlerFn);

    // Async handlers
    async_handlers.insert("channel_open".to_string(), handle_channel_open_async as AsyncCommandHandlerFn);
    async_handlers.insert("direct_provision".to_string(), handle_channel_open_async as AsyncCommandHandlerFn);
    async_handlers.insert("channel_close".to_string(), handle_channel_close_async as AsyncCommandHandlerFn);
    async_handlers.insert("direct_close".to_string(), handle_channel_close_async as AsyncCommandHandlerFn);
    async_handlers.insert("channel_info".to_string(), handle_channel_info_async as AsyncCommandHandlerFn);
    async_handlers.insert("direct_info".to_string(), handle_channel_info_async as AsyncCommandHandlerFn);
    async_handlers.insert("channel_list".to_string(), handle_channel_list_async as AsyncCommandHandlerFn);
    async_handlers.insert("direct_list".to_string(), handle_channel_list_async as AsyncCommandHandlerFn);
    async_handlers.insert("pq_handshake".to_string(), handle_pq_handshake_async as AsyncCommandHandlerFn);
    async_handlers.insert("PQ_HANDSHAKE".to_string(), handle_pq_handshake_async as AsyncCommandHandlerFn);

    // Descriptors
    descriptors.push(CommandDescriptor {
        name: "channel_open",
        category: "direct_channel",
        description: "Provision a direct inter-service channel (temporary or persistent)",
        params_schema: json!({
            "type": "object",
            "properties": {
                "target_site": {"type": "string", "description": "Target site ID"},
                "mode": {"type": "string", "enum": ["temporary", "persistent"], "default": "temporary"},
                "ttl_seconds": {"type": "integer", "description": "TTL for temporary channels (default 300)"},
                "max_idle_seconds": {"type": "integer", "description": "Inactivity timeout (default 3600)"},
                "environment": {"type": "string", "enum": ["testing", "staging", "acceptance", "production"], "default": "production", "description": "DTAP environment scope"},
                "metadata": {"type": "object", "description": "Arbitrary channel metadata"},
                "pq_encapsulation_key_hex": {"type": "string", "description": "Optional 1,184-byte ML-KEM-768 encapsulation key (hex) for 1-RTT PQ channel session key sealing"},
                "target_pq_encapsulation_key_hex": {"type": "string", "description": "Optional target site 1,184-byte ML-KEM-768 encapsulation key (hex)"}
            },
            "required": ["target_site"]
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "channel_id": {"type": "string"},
                "stream_key": {"type": "string"},
                "mode": {"type": "string"},
                "environment": {"type": "string"},
                "source_site": {"type": "string"},
                "target_site": {"type": "string"},
                "consumer_groups": {"type": "array"},
                "created_at": {"type": "integer"},
                "expires_at": {"type": ["integer", "null"]}
            }
        }),
        example: r#"{"cmd":"channel_open","params":{"target_site":"site_b","mode":"persistent"}}"#,
        async_capable: true,
        // Ordered: creates a channel resource (stream + consumer groups +
        // metadata key) that subsequent inter-service ops on this client
        // depend on. A Concurrent-lane channel_open could let a follow-up send
        // start before the stream exists.
        lane: Lane::Ordered,
    });

    descriptors.push(CommandDescriptor {
        name: "channel_close",
        category: "direct_channel",
        description: "Close and clean up a direct channel",
        params_schema: json!({
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "Channel ID to close"}
            },
            "required": ["channel_id"]
        }),
        returns_schema: json!({"type": "object", "properties": {"ok": {"type": "boolean"}, "channel_id": {"type": "string"}}}),
        example: r#"{"cmd":"channel_close","params":{"channel_id":"ch_a1b2c3d4"}}"#,
        async_capable: true,
        // Ordered: destructive cleanup. Pending sends on this channel
        // should observe the closed state; Concurrent lane could let a send
        // arrive against a half-deleted channel.
        lane: Lane::Ordered,
    });

    descriptors.push(CommandDescriptor {
        name: "channel_info",
        category: "direct_channel",
        description: "Get direct channel metadata and stream stats",
        params_schema: json!({
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "Channel ID to inspect"}
            },
            "required": ["channel_id"]
        }),
        returns_schema: json!({"type": "object"}),
        example: r#"{"cmd":"channel_info","params":{"channel_id":"ch_a1b2c3d4"}}"#,
        async_capable: true,
        lane: Lane::Concurrent,
    });

    descriptors.push(CommandDescriptor {
        name: "channel_list",
        category: "direct_channel",
        description: "List direct channels, optionally filtered by site and/or environment",
        params_schema: json!({
            "type": "object",
            "properties": {
                "site_id": {"type": "string", "description": "Filter by participant site (optional)"},
                "environment": {"type": "string", "enum": ["testing", "staging", "acceptance", "production"], "description": "Filter by DTAP environment (optional)"}
            }
        }),
        returns_schema: json!({"type": "object", "properties": {"channels": {"type": "array"}, "count": {"type": "integer"}}}),
        example: r#"{"cmd":"channel_list","params":{"site_id":"my_app"}}"#,
        async_capable: true,
        lane: Lane::Concurrent,
    });

    descriptors.push(CommandDescriptor {
        name: "pq_handshake",
        category: "direct_channel",
        description: "Perform a 1-RTT NIST FIPS 203 ML-KEM-768 post-quantum key-encapsulation handshake / re-key for a direct channel",
        params_schema: json!({
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "Direct channel identifier"},
                "pq_encapsulation_key_hex": {"type": "string", "description": "Caller's 1,184-byte ML-KEM-768 encapsulation key (hex)"},
                "target_pq_encapsulation_key_hex": {"type": "string", "description": "Optional peer 1,184-byte ML-KEM-768 encapsulation key (hex)"},
                "target_site": {"type": "string"},
                "environment": {"type": "string"}
            },
            "required": ["channel_id", "pq_encapsulation_key_hex"]
        }),
        returns_schema: json!({"type": "object", "properties": {"channel_id": {"type": "string"}, "pq_encryption": {"type": "object"}}}),
        example: r#"{"cmd":"pq_handshake","params":{"channel_id":"ch_a1b2c3d4","pq_encapsulation_key_hex":"..."}}"#,
        async_capable: true,
        lane: Lane::Concurrent,
    });
}


// ============================================================================
// Sync handlers
// ============================================================================

pub fn handle_channel_open(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling channel_open command: {}", command.id);
    }

    let ns = GNodeDaemon::get_topology_namespace();

    // Extract parameters
    let target_site = command.parameters.get("target_site")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if target_site.is_empty() {
        return CommandResult::error("Missing required parameter: target_site");
    }

    // Source site is the site that sent the command
    let source_site = if !command.site_id.is_empty() {
        command.site_id.as_str()
    } else {
        site_id
    };

    // Validate not opening channel to self
    if source_site == target_site {
        return CommandResult::error("Cannot open a direct channel to the same site");
    }

    let mode = command.parameters.get("mode")
        .and_then(|v| v.as_str())
        .unwrap_or("temporary");

    // Validate mode
    if mode != "temporary" && mode != "persistent" {
        return CommandResult::error("Invalid mode: must be 'temporary' or 'persistent'");
    }

    let ttl_seconds = command.parameters.get("ttl_seconds")
        .and_then(|v| v.as_u64())
        .unwrap_or(300);

    // Cap TTL at 24 hours
    let ttl_seconds = ttl_seconds.min(86400);

    let metadata = command.parameters.get("metadata")
        .cloned()
        .unwrap_or_else(|| json!({}));

    // DTAP environment — caller specifies or defaults to "production"
    let environment = command.parameters.get("environment")
        .and_then(|v| v.as_str())
        .unwrap_or("production");

    // Validate environment
    match environment {
        "testing" | "staging" | "acceptance" | "production" => {},
        _ => return CommandResult::error(
            "Invalid environment: must be 'testing', 'staging', 'acceptance', or 'production'"
        ),
    }

    let pq_caller_ek = command
        .parameters
        .get("pq_encapsulation_key_hex")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let pq_target_ek = command
        .parameters
        .get("target_pq_encapsulation_key_hex")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match crate::integration::direct::provision_channel(
        conn, ns, source_site, target_site, mode, ttl_seconds, &metadata, environment, debug_mode,
    ) {
        Ok(mut result) => {
            if let Some(caller_ek_hex) = pq_caller_ek {
                let channel_id = result
                    .get("channel_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("ch_ephemeral")
                    .to_string();
                match crate::pq_crypto::direct_channel_pq_handshake(
                    &channel_id,
                    source_site,
                    target_site,
                    environment,
                    caller_ek_hex,
                    pq_target_ek,
                ) {
                    Ok(pq_bundle) => {
                        if let Some(obj) = result.as_object_mut() {
                            obj.insert("pq_encryption".to_string(), pq_bundle);
                        }
                    }
                    Err(e) => {
                        return CommandResult::error(format!(
                            "Channel provisioned ({}) but ML-KEM-768 handshake failed: {}",
                            channel_id, e
                        ));
                    }
                }
            }
            CommandResult::success(result)
        }
        Err(e) => CommandResult::error(format!("Failed to provision channel: {}", e)),
    }
}

/// 1-RTT ML-KEM-768 (FIPS 203) post-quantum key-encapsulation handshake / re-key
/// for an existing direct channel or inter-service session.
pub fn handle_pq_handshake(
    command: &Command,
    _conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    let channel_id = command
        .parameters
        .get("channel_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("");
    if channel_id.is_empty() {
        return CommandResult::error("Missing required parameter: channel_id");
    }
    let caller_ek = match command
        .parameters
        .get("pq_encapsulation_key_hex")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(ek) => ek,
        None => return CommandResult::error("Missing required parameter: pq_encapsulation_key_hex"),
    };
    let target_ek = command
        .parameters
        .get("target_pq_encapsulation_key_hex")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let target_site = command
        .parameters
        .get("target_site")
        .and_then(|v| v.as_str())
        .unwrap_or("peer");
    let environment = command
        .parameters
        .get("environment")
        .and_then(|v| v.as_str())
        .unwrap_or("production");
    let source_site = if !site_id.is_empty() {
        site_id
    } else {
        command.site_id.as_str()
    };

    match crate::pq_crypto::direct_channel_pq_handshake(
        channel_id,
        source_site,
        target_site,
        environment,
        caller_ek,
        target_ek,
    ) {
        Ok(pq_bundle) => CommandResult::success(json!({
            "channel_id": channel_id,
            "source_site": source_site,
            "target_site": target_site,
            "environment": environment,
            "pq_encryption": pq_bundle,
        })),
        Err(e) => CommandResult::error(format!("ML-KEM-768 handshake failed: {}", e)),
    }
}

pub fn handle_pq_handshake_async<'a>(
    command: &'a Command,
    _conn: &'a mut AsyncConnection,
    site_id: &'a str,
    _debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        let channel_id = command
            .parameters
            .get("channel_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("");
        if channel_id.is_empty() {
            return CommandResult::error("Missing required parameter: channel_id");
        }
        let caller_ek = match command
            .parameters
            .get("pq_encapsulation_key_hex")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ek) => ek,
            None => {
                return CommandResult::error("Missing required parameter: pq_encapsulation_key_hex")
            }
        };
        let target_ek = command
            .parameters
            .get("target_pq_encapsulation_key_hex")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let target_site = command
            .parameters
            .get("target_site")
            .and_then(|v| v.as_str())
            .unwrap_or("peer");
        let environment = command
            .parameters
            .get("environment")
            .and_then(|v| v.as_str())
            .unwrap_or("production");
        let source_site = if !site_id.is_empty() {
            site_id
        } else {
            command.site_id.as_str()
        };
        match crate::pq_crypto::direct_channel_pq_handshake(
            channel_id,
            source_site,
            target_site,
            environment,
            caller_ek,
            target_ek,
        ) {
            Ok(pq_bundle) => CommandResult::success(json!({
                "channel_id": channel_id,
                "source_site": source_site,
                "target_site": target_site,
                "environment": environment,
                "pq_encryption": pq_bundle,
            })),
            Err(e) => CommandResult::error(format!("ML-KEM-768 handshake failed: {}", e)),
        }
    })
}

/// Decide whether `caller_site` may close a direct channel described by `channel_info`.
///
/// Operators (commands arriving on a served constellation's own stream) may close any channel.
/// A tenant site may close ONLY channels it opened itself (`source_site == caller_site`).
/// Lookup failures, missing metadata, or an unknown caller always fail closed.
pub(crate) fn authorize_channel_close(
    caller_site: &str,
    is_operator: bool,
    channel_info: Result<&serde_json::Value, &str>,
) -> Result<(), String> {
    if is_operator {
        return Ok(());
    }
    if caller_site.is_empty() {
        return Err("Cannot verify channel ownership: caller site is unknown".to_string());
    }
    let info = channel_info
        .map_err(|e| format!("Cannot verify channel ownership: {}", e))?;
    if info.get("ok").and_then(|v| v.as_bool()) == Some(false) {
        let msg = info
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("Channel not found");
        return Err(msg.to_string());
    }
    let ch_source = info
        .get("source_site")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if ch_source.is_empty() {
        return Err("Cannot verify channel ownership: channel has no owner".to_string());
    }
    if caller_site != ch_source {
        return Err("Only the site that opened the channel may close it".to_string());
    }
    Ok(())
}

pub fn handle_channel_close(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling channel_close command: {}", command.id);
    }

    let ns = GNodeDaemon::get_topology_namespace();

    let channel_id = command.parameters.get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if channel_id.is_empty() {
        return CommandResult::error("Missing required parameter: channel_id");
    }

    // Authoritative caller comes from the stream's tenant tag (`site_id`), falling back to
    // `command.site_id` only if `site_id` is empty. Served constellations act as operators.
    let caller = if !site_id.is_empty() {
        site_id
    } else {
        command.site_id.as_str()
    };
    let is_operator = !caller.is_empty()
        && crate::constellation::served()
            .iter()
            .any(|c| c.name == caller);

    if !is_operator {
        let info = crate::integration::direct::get_channel_info(conn, ns, channel_id, false);
        let verdict = match &info {
            Ok(val) => authorize_channel_close(caller, false, Ok(val)),
            Err(e) => {
                let msg = e.to_string();
                authorize_channel_close(caller, false, Err(&msg))
            }
        };
        if let Err(reason) = verdict {
            return CommandResult::error(reason);
        }
    }

    match crate::integration::direct::close_channel(conn, ns, channel_id, debug_mode) {
        Ok(result) => CommandResult::success(result),
        Err(e) => CommandResult::error(format!("Failed to close channel: {}", e)),
    }
}

pub fn handle_channel_info(
    command: &Command,
    conn: &mut Connection,
    _site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling channel_info command: {}", command.id);
    }

    let ns = GNodeDaemon::get_topology_namespace();

    let channel_id = command.parameters.get("channel_id")
        .and_then(|v| v.as_str())
        .unwrap_or("");

    if channel_id.is_empty() {
        return CommandResult::error("Missing required parameter: channel_id");
    }

    match crate::integration::direct::get_channel_info(conn, ns, channel_id, debug_mode) {
        Ok(result) => CommandResult::success(result),
        Err(e) => CommandResult::error(format!("Failed to get channel info: {}", e)),
    }
}

pub fn handle_channel_list(
    command: &Command,
    conn: &mut Connection,
    _site_id: &str,
    debug_mode: bool,
) -> CommandResult {
    if debug_mode {
        debug!("Handling channel_list command: {}", command.id);
    }

    let ns = GNodeDaemon::get_topology_namespace();

    let site_filter = command.parameters.get("site_id")
        .and_then(|v| v.as_str());

    let env_filter = command.parameters.get("environment")
        .and_then(|v| v.as_str());

    match crate::integration::direct::list_channels(conn, ns, site_filter, env_filter, debug_mode) {
        Ok(result) => CommandResult::success(result),
        Err(e) => CommandResult::error(format!("Failed to list channels: {}", e)),
    }
}


// ============================================================================
// Async handlers (delegate to sync — FCALL is synchronous in ValKey)
// ============================================================================

pub fn handle_channel_open_async<'a>(
    command: &'a Command,
    _conn: &'a mut AsyncConnection,
    site_id: &'a str,
    debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        // Direct channel provisioning uses FCALL which requires sync connection.
        // Get a sync connection from the pool for the FCALL call.
        match crate::integration::connection_manager::get_connection() {
            Ok(mut sync_conn) => {
                handle_channel_open(command, &mut sync_conn, site_id, debug_mode)
            },
            Err(e) => CommandResult::error(format!("Failed to get connection: {}", e)),
        }
    })
}

pub fn handle_channel_close_async<'a>(
    command: &'a Command,
    _conn: &'a mut AsyncConnection,
    site_id: &'a str,
    debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        match crate::integration::connection_manager::get_connection() {
            Ok(mut sync_conn) => {
                handle_channel_close(command, &mut sync_conn, site_id, debug_mode)
            },
            Err(e) => CommandResult::error(format!("Failed to get connection: {}", e)),
        }
    })
}

pub fn handle_channel_info_async<'a>(
    command: &'a Command,
    _conn: &'a mut AsyncConnection,
    site_id: &'a str,
    debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        match crate::integration::connection_manager::get_connection() {
            Ok(mut sync_conn) => {
                handle_channel_info(command, &mut sync_conn, site_id, debug_mode)
            },
            Err(e) => CommandResult::error(format!("Failed to get connection: {}", e)),
        }
    })
}

pub fn handle_channel_list_async<'a>(
    command: &'a Command,
    _conn: &'a mut AsyncConnection,
    site_id: &'a str,
    debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        match crate::integration::connection_manager::get_connection() {
            Ok(mut sync_conn) => {
                handle_channel_list(command, &mut sync_conn, site_id, debug_mode)
            },
            Err(e) => CommandResult::error(format!("Failed to get connection: {}", e)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn site_a_cannot_close_site_b_channel() {
        let info = json!({
            "ok": true,
            "channel_id": "ch_b1",
            "source_site": "site_b",
            "target_site": "site_a"
        });
        // Even though site_a is target_site, only the opener (source_site) may close it.
        let err = authorize_channel_close("site_a", false, Ok(&info)).unwrap_err();
        assert!(err.contains("opened the channel"), "unexpected error: {}", err);
        assert!(!err.contains("site_b"), "must not leak channel owner in error");
    }

    #[test]
    fn unrelated_site_cannot_close_channel() {
        let info = json!({
            "ok": true,
            "channel_id": "ch_b1",
            "source_site": "site_b",
            "target_site": "site_c"
        });
        assert!(authorize_channel_close("site_a", false, Ok(&info)).is_err());
    }

    #[test]
    fn site_can_close_own_channel() {
        let info = json!({
            "ok": true,
            "channel_id": "ch_a1",
            "source_site": "site_a",
            "target_site": "site_b"
        });
        assert!(authorize_channel_close("site_a", false, Ok(&info)).is_ok());
    }

    #[test]
    fn lookup_error_and_unknown_caller_fail_closed() {
        let info = json!({
            "ok": true,
            "channel_id": "ch_b1",
            "source_site": "site_b",
            "target_site": "site_c"
        });
        assert!(authorize_channel_close("", false, Ok(&info)).is_err());
        assert!(authorize_channel_close("site_a", false, Err("ValKey timeout")).is_err());
        let missing = json!({"ok": false, "error": "Channel not found: ch_missing"});
        assert!(authorize_channel_close("site_a", false, Ok(&missing)).is_err());
    }

    #[test]
    fn operator_may_close_any_channel() {
        let info = json!({
            "ok": true,
            "channel_id": "ch_b1",
            "source_site": "site_b",
            "target_site": "site_c"
        });
        assert!(authorize_channel_close("geodineum", true, Ok(&info)).is_ok());
    }

    /// End-to-end ValKey test (runs when GNODE_TEST_VALKEY_PORT is set):
    /// loads gnode_direct.lua, opens a channel for site_b, verifies site_a is refused
    /// (and the channel remains intact), then verifies site_b closes its own channel.
    #[test]
    fn valkey_e2e_site_a_cannot_close_site_b_channel() {
        let Ok(port) = std::env::var("GNODE_TEST_VALKEY_PORT") else {
            return;
        };
        let client = redis::Client::open(format!("redis://127.0.0.1:{}", port)).unwrap();
        let mut conn = client.get_connection().unwrap();

        let lua_path = concat!(env!("CARGO_MANIFEST_DIR"), "/functions/gnode_direct.lua");
        let lua_src = std::fs::read_to_string(lua_path).expect("read gnode_direct.lua");
        let _: String = redis::cmd("FUNCTION")
            .arg("LOAD")
            .arg("REPLACE")
            .arg(&lua_src)
            .query(&mut conn)
            .expect("load gnode_direct.lua");

        let ns = GNodeDaemon::get_topology_namespace();
        let meta = json!({});
        let opened = crate::integration::direct::provision_channel(
            &mut conn,
            ns,
            "site_b",
            "site_a",
            "temporary",
            300,
            &meta,
            "testing",
            false,
        )
        .expect("provision channel");
        let channel_id = opened
            .get("channel_id")
            .and_then(|v| v.as_str())
            .expect("channel_id")
            .to_string();

        // Site A tries to close Site B's channel -> MUST be refused
        let close_cmd = Command {
            id: "cmd-a".to_string(),
            command: "channel_close".to_string(),
            parameters: json!({ "channel_id": channel_id }),
            timestamp: 0.0,
            site_id: "site_a".to_string(),
            node_id: "test-node".to_string(),
        };
        let res_a = handle_channel_close(&close_cmd, &mut conn, "site_a", false);
        assert_ne!(res_a.status, "ok", "site_a should not be allowed to close site_b's channel");

        // Verify channel is still open
        let still_there =
            crate::integration::direct::get_channel_info(&mut conn, ns, &channel_id, false)
                .expect("info after refused close");
        assert_eq!(still_there.get("ok").and_then(|v| v.as_bool()), Some(true));

        // Site B closes its own channel -> MUST succeed
        let close_cmd_b = Command {
            id: "cmd-b".to_string(),
            command: "channel_close".to_string(),
            parameters: json!({ "channel_id": channel_id }),
            timestamp: 0.0,
            site_id: "site_b".to_string(),
            node_id: "test-node".to_string(),
        };
        let res_b = handle_channel_close(&close_cmd_b, &mut conn, "site_b", false);
        assert_eq!(res_b.status, "ok", "site_b should close its own channel: {:?}", res_b.error);
    }
}
