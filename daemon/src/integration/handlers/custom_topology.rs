//! Command handlers for Custom Spatial Horon Topologies (`users`, `actions`,
//! `logs-anomalies`, ...).
//!
//! Commands:
//! - `custom_topo_create` (operator-only): declare a custom topology schema in ValKey
//!   and initialize its persistent Horon `.htt` cartridge under `GNODE_HORON_DIR`.
//! - `custom_topo_list`: list custom topologies in the constellation.
//! - `custom_topo_upsert`: upsert one spatial entity (or sliding-window feature vector)
//!   into ValKey + push-sync immediately into `<c>-topo-<name>.htt`.
//! - `custom_topo_delete_entity`: delete an entity from ValKey + Horon `.htt`.
//! - `custom_topo_discover`: O(1) gen-gated sync + `filter` | `stratified` | `pareto`
//!   query with strict pre-limit tenant isolation and SHA3-256 `QueryReceipt`.
//! - `custom_topo_checkpoint` (operator-only): dual Ed25519 + hybrid ML-DSA-65 signed
//!   checkpoint for `<c>-topo-<name>.htt`.
//! - `custom_topo_drop` (operator-only, requires `confirm: "CONFIRM"`): remove custom
//!   topology from ValKey and evict/delete its local `.htt` cartridge.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use redis::aio::MultiplexedConnection as AsyncConnection;
use redis::Connection;
use serde_json::{json, Value};

use crate::custom_topology::{
    custom_htt_path, custom_index_key, custom_topology_key, evict_custom, get_or_open_custom,
    validate_topology_name, CustomDimensionDef, CustomDiscoverRequest, CustomEntity,
    CustomTopologySchema, DimensionKind, RetentionPolicy,
};
use crate::daemon::Command;

use super::introspection::is_operator_caller;
use super::types::{
    AsyncCommandHandlerFn, CommandDescriptor, CommandHandlerFn, CommandResult, Lane,
};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn constellation_name_for(params: &Value) -> String {
    if let Some(c) = params.get("constellation").and_then(|v| v.as_str()) {
        if !c.trim().is_empty() {
            return c.trim().to_string();
        }
    }
    crate::constellation::served()
        .into_iter()
        .next()
        .map(|c| c.name)
        .unwrap_or_else(|| "geodineum".to_string())
}

fn parse_create_schema(params: &Value, site_id: &str) -> Result<CustomTopologySchema, String> {
    let name = params
        .get("name")
        .and_then(|v| v.as_str())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing required parameter: name".to_string())?;
    validate_topology_name(name)?;

    let description = params
        .get("description")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let mut dimensions = Vec::new();
    if let Some(arr) = params.get("dimensions").and_then(|v| v.as_array()) {
        for item in arr {
            let dim_name = item
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "Each dimension requires a non-empty 'name'".to_string())?
                .to_string();
            let kind_str = item
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("ordered")
                .trim()
                .to_ascii_lowercase();
            let kind = match kind_str.as_str() {
                "ordered" | "numeric" | "axis" => DimensionKind::Ordered,
                "categorical" | "facet" | "colour" | "color" => DimensionKind::Categorical,
                other => {
                    return Err(format!(
                        "Invalid dimension kind '{}' for '{}' (expected ordered|categorical)",
                        other, dim_name
                    ))
                }
            };
            let mut values = BTreeMap::new();
            if let Some(obj) = item.get("values").and_then(|v| v.as_object()) {
                for (k, v) in obj {
                    let f = v.as_f64().ok_or_else(|| {
                        format!(
                            "Vocabulary value '{}' on dimension '{}' must be a number",
                            k, dim_name
                        )
                    })?;
                    values.insert(k.clone(), f);
                }
            }
            let dim_desc = item
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            dimensions.push(CustomDimensionDef {
                name: dim_name,
                kind,
                values,
                description: dim_desc,
            });
        }
    }

    let retention = if let Some(ret) = params.get("retention") {
        serde_json::from_value::<RetentionPolicy>(ret.clone())
            .map_err(|e| format!("Invalid retention policy: {}", e))?
    } else if let Some(mode) = params.get("retention_mode").and_then(|v| v.as_str()) {
        match mode.trim().to_ascii_lowercase().as_str() {
            "spatial" | "" => RetentionPolicy::Spatial,
            "windowed_stream" | "windowed" => RetentionPolicy::WindowedStream {
                max_entries: params
                    .get("max_entries")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(5_000) as usize,
                ttl_ms: params
                    .get("ttl_ms")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(86_400_000),
            },
            other => {
                return Err(format!(
                    "Invalid retention_mode '{}' (expected spatial|windowed_stream)",
                    other
                ))
            }
        }
    } else {
        RetentionPolicy::Spatial
    };

    let schema = CustomTopologySchema {
        name: name.to_string(),
        description,
        dimensions,
        retention,
        owner_site: site_id.to_string(),
        created_ms: now_ms(),
    };
    schema.validate()?;
    Ok(schema)
}

fn load_schema_sync(
    conn: &mut Connection,
    constellation: &str,
    name: &str,
) -> Result<CustomTopologySchema, String> {
    validate_topology_name(name)?;
    let idx_key = custom_index_key(constellation);
    let raw: Option<String> = redis::cmd("HGET")
        .arg(&idx_key)
        .arg(name)
        .query(conn)
        .map_err(|e| format!("HGET {} {} failed: {}", idx_key, name, e))?;
    let raw = raw.ok_or_else(|| format!("Custom topology '{}' not found in '{}'", name, constellation))?;
    serde_json::from_str(&raw).map_err(|e| format!("Corrupt custom topology schema '{}': {}", name, e))
}

async fn load_schema_async(
    conn: &mut AsyncConnection,
    constellation: &str,
    name: &str,
) -> Result<CustomTopologySchema, String> {
    validate_topology_name(name)?;
    let idx_key = custom_index_key(constellation);
    let raw: Option<String> = redis::cmd("HGET")
        .arg(&idx_key)
        .arg(name)
        .query_async(conn)
        .await
        .map_err(|e| format!("HGET {} {} failed: {}", idx_key, name, e))?;
    let raw = raw.ok_or_else(|| format!("Custom topology '{}' not found in '{}'", name, constellation))?;
    serde_json::from_str(&raw).map_err(|e| format!("Corrupt custom topology schema '{}': {}", name, e))
}

fn build_entity(
    schema: &CustomTopologySchema,
    params: &Value,
    caller_site: &str,
    constellation: &str,
) -> Result<CustomEntity, String> {
    let id = params
        .get("id")
        .and_then(|v| v.as_str())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing required parameter: id".to_string())?
        .to_string();

    let entity_type = params
        .get("entity_type")
        .and_then(|v| v.as_str())
        .unwrap_or(&schema.name)
        .to_string();

    let visibility = match params.get("visibility").and_then(|v| v.as_str()) {
        Some(v) if v.eq_ignore_ascii_case("private") => "private".to_string(),
        Some(v) if v.eq_ignore_ascii_case("public") => "public".to_string(),
        None => {
            if caller_site == constellation {
                "public".to_string()
            } else {
                "private".to_string()
            }
        }
        Some(other) => {
            return Err(format!(
                "Invalid visibility '{}' (expected public|private)",
                other
            ))
        }
    };

    let mut axes = BTreeMap::new();
    if let Some(obj) = params.get("axes").and_then(|v| v.as_object()) {
        for (dim, raw) in obj {
            let val = schema.resolve_axis_value(dim, raw)?;
            axes.insert(dim.clone(), val);
        }
    }

    let mut facets = BTreeMap::new();
    if let Some(obj) = params.get("facets").and_then(|v| v.as_object()) {
        for (facet, raw) in obj {
            let vals: Vec<String> = match raw {
                Value::String(s) => vec![s.clone()],
                Value::Array(arr) => arr
                    .iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect(),
                _ => {
                    return Err(format!(
                        "Facet '{}' must be a string or array of strings",
                        facet
                    ))
                }
            };
            facets.insert(facet.clone(), vals);
        }
    }

    let metadata = params.get("metadata").cloned().unwrap_or_else(|| json!({}));
    let updated_ms = params
        .get("updated_ms")
        .and_then(|v| v.as_u64())
        .unwrap_or_else(now_ms);

    Ok(CustomEntity {
        id,
        entity_type,
        owner_site: caller_site.to_string(),
        visibility,
        axes,
        facets,
        metadata,
        updated_ms,
    })
}

// ─────────────────────────── Sync Handlers ─────────────────────────────────

pub fn handle_custom_topo_create(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    if !is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not create custom topologies: operator only",
            site_id
        ));
    }
    let constellation = constellation_name_for(&command.parameters);
    let schema = match parse_create_schema(&command.parameters, site_id) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e),
    };
    let schema_json = match serde_json::to_string(&schema) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e.to_string()),
    };
    let idx_key = custom_index_key(&constellation);
    let tk = custom_topology_key(&constellation, &schema.name);

    let exists: i64 = match redis::cmd("HEXISTS").arg(&idx_key).arg(&schema.name).query(conn) {
        Ok(v) => v,
        Err(e) => return CommandResult::error(format!("ValKey error: {}", e)),
    };
    if exists == 1 {
        return CommandResult::error(format!(
            "Custom topology '{}' already exists in '{}'",
            schema.name, constellation
        ));
    }

    if let Err(e) = redis::cmd("HSET")
        .arg(&idx_key)
        .arg(&schema.name)
        .arg(&schema_json)
        .query::<i64>(conn)
    {
        return CommandResult::error(format!("HSET {} failed: {}", idx_key, e));
    }
    let _ = redis::cmd("SET")
        .arg(format!("{}:schema", tk))
        .arg(&schema_json)
        .query::<String>(conn);
    let _ = redis::cmd("HSET")
        .arg(format!("{}:meta", tk))
        .arg("gen")
        .arg(1)
        .arg("ec")
        .arg(0)
        .arg("updated_ms")
        .arg(schema.created_ms)
        .query::<i64>(conn);

    match get_or_open_custom(&constellation, schema.clone()) {
        Ok(proj) => CommandResult::success(json!({
            "created": true,
            "constellation": constellation,
            "topology": schema.name,
            "topology_key": tk,
            "horon_path": proj.path().display().to_string(),
            "ordered_dims": schema.horon_dims(),
            "retention": schema.retention,
        })),
        Err(e) => CommandResult::error(e),
    }
}

pub fn handle_custom_topo_list(
    command: &Command,
    conn: &mut Connection,
    _site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    let constellation = constellation_name_for(&command.parameters);
    let idx_key = custom_index_key(&constellation);
    let map: HashMap<String, String> = match redis::cmd("HGETALL").arg(&idx_key).query(conn) {
        Ok(m) => m,
        Err(e) => return CommandResult::error(format!("HGETALL {} failed: {}", idx_key, e)),
    };
    let mut list: Vec<Value> = map
        .into_values()
        .filter_map(|raw| serde_json::from_str::<CustomTopologySchema>(&raw).ok())
        .map(|s| {
            json!({
                "name": s.name,
                "description": s.description,
                "dimensions": s.dimensions,
                "retention": s.retention,
                "owner_site": s.owner_site,
                "created_ms": s.created_ms,
            })
        })
        .collect();
    list.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    CommandResult::success(json!({
        "constellation": constellation,
        "count": list.len(),
        "topologies": list,
    }))
}

pub fn handle_custom_topo_upsert(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    let constellation = constellation_name_for(&command.parameters);
    let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: topology"),
    };
    let schema = match load_schema_sync(conn, &constellation, &topo_name) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e),
    };
    let entity = match build_entity(&schema, &command.parameters, site_id, &constellation) {
        Ok(e) => e,
        Err(e) => return CommandResult::error(e),
    };
    let entity_json = match serde_json::to_string(&entity) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e.to_string()),
    };

    let tk = custom_topology_key(&constellation, &topo_name);
    let ent_key = format!("{}:entities", tk);
    let meta_key = format!("{}:meta", tk);

    if let Err(e) = redis::cmd("HSET")
        .arg(&ent_key)
        .arg(&entity.id)
        .arg(&entity_json)
        .query::<i64>(conn)
    {
        return CommandResult::error(format!("HSET {} failed: {}", ent_key, e));
    }

    let proj = match get_or_open_custom(&constellation, schema) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    let evicted = match proj.upsert_entity(entity.clone()) {
        Ok(ev) => ev,
        Err(e) => return CommandResult::error(e),
    };
    for old_id in &evicted {
        let _ = redis::cmd("HDEL").arg(&ent_key).arg(old_id).query::<i64>(conn);
    }

    let ec: u64 = redis::cmd("HLEN").arg(&ent_key).query(conn).unwrap_or(0);
    let new_gen: u64 = redis::cmd("HINCRBY")
        .arg(&meta_key)
        .arg("gen")
        .arg(1)
        .query(conn)
        .unwrap_or(0);
    let _ = redis::cmd("HSET")
        .arg(&meta_key)
        .arg("ec")
        .arg(ec)
        .arg("updated_ms")
        .arg(now_ms())
        .query::<i64>(conn);
    proj.advance_watermark_if_contiguous(new_gen, ec);

    CommandResult::success(json!({
        "status": "upserted",
        "constellation": constellation,
        "topology": topo_name,
        "id": entity.id,
        "gen": new_gen,
        "entity_count": ec,
        "evicted": evicted,
    }))
}

pub fn handle_custom_topo_delete_entity(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    let constellation = constellation_name_for(&command.parameters);
    let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: topology"),
    };
    let id = match command.parameters.get("id").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: id"),
    };
    let schema = match load_schema_sync(conn, &constellation, &topo_name) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e),
    };

    let tk = custom_topology_key(&constellation, &topo_name);
    let ent_key = format!("{}:entities", tk);
    let meta_key = format!("{}:meta", tk);

    // Tenant guard: non-operators may only delete entities they own
    if !is_operator_caller(site_id) {
        if let Ok(Some(raw)) = redis::cmd("HGET").arg(&ent_key).arg(&id).query::<Option<String>>(conn) {
            if let Ok(ent) = serde_json::from_str::<CustomEntity>(&raw) {
                if ent.owner_site != site_id {
                    return CommandResult::error(format!(
                        "{} may not delete entity '{}' owned by '{}'",
                        site_id, id, ent.owner_site
                    ));
                }
            }
        }
    }

    let removed: i64 = match redis::cmd("HDEL").arg(&ent_key).arg(&id).query(conn) {
        Ok(v) => v,
        Err(e) => return CommandResult::error(format!("HDEL failed: {}", e)),
    };
    let ec: u64 = redis::cmd("HLEN").arg(&ent_key).query(conn).unwrap_or(0);
    let new_gen: u64 = if removed > 0 {
        let g = redis::cmd("HINCRBY")
            .arg(&meta_key)
            .arg("gen")
            .arg(1)
            .query(conn)
            .unwrap_or(0);
        let _ = redis::cmd("HSET")
            .arg(&meta_key)
            .arg("ec")
            .arg(ec)
            .arg("updated_ms")
            .arg(now_ms())
            .query::<i64>(conn);
        g
    } else {
        redis::cmd("HGET").arg(&meta_key).arg("gen").query(conn).unwrap_or(0)
    };

    if let Ok(proj) = get_or_open_custom(&constellation, schema) {
        let _ = proj.delete_entity(&id);
        proj.advance_watermark_if_contiguous(new_gen, ec);
    }

    CommandResult::success(json!({
        "status": if removed > 0 { "deleted" } else { "not_found" },
        "topology": topo_name,
        "id": id,
        "gen": new_gen,
        "entity_count": ec,
    }))
}

pub fn handle_custom_topo_discover(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    let constellation = constellation_name_for(&command.parameters);
    let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: topology"),
    };
    let schema = match load_schema_sync(conn, &constellation, &topo_name) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e),
    };
    let req: CustomDiscoverRequest = match serde_json::from_value(command.parameters.clone()) {
        Ok(r) => r,
        Err(e) => return CommandResult::error(format!("Invalid custom_topo_discover params: {}", e)),
    };
    let proj = match get_or_open_custom(&constellation, schema) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    let tk = custom_topology_key(&constellation, &topo_name);
    if let Err(e) = proj.sync_from_valkey(conn, &tk) {
        return CommandResult::error(e);
    }
    match proj.discover(site_id, &req) {
        Ok(val) => CommandResult::success(val),
        Err(e) => CommandResult::error(e),
    }
}

pub fn handle_custom_topo_checkpoint(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    if !is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not checkpoint custom topologies: operator only",
            site_id
        ));
    }
    let constellation = constellation_name_for(&command.parameters);
    let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: topology"),
    };
    let schema = match load_schema_sync(conn, &constellation, &topo_name) {
        Ok(s) => s,
        Err(e) => return CommandResult::error(e),
    };
    let proj = match get_or_open_custom(&constellation, schema) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    let tk = custom_topology_key(&constellation, &topo_name);
    if let Err(e) = proj.sync_from_valkey(conn, &tk) {
        return CommandResult::error(e);
    }
    match proj.export_signed_checkpoint() {
        Ok(bundle) => CommandResult::success(json!({
            "topology": topo_name,
            "checkpoint": bundle,
            "verified_pq": bundle.verify_pq(),
        })),
        Err(e) => CommandResult::error(e),
    }
}

pub fn handle_custom_topo_drop(
    command: &Command,
    conn: &mut Connection,
    site_id: &str,
    _debug_mode: bool,
) -> CommandResult {
    if !is_operator_caller(site_id) {
        return CommandResult::error(format!(
            "{} may not drop custom topologies: operator only",
            site_id
        ));
    }
    let confirm = command
        .parameters
        .get("confirm")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if confirm != "CONFIRM" {
        return CommandResult::error("Dropping a custom topology requires confirm: \"CONFIRM\"");
    }
    let constellation = constellation_name_for(&command.parameters);
    let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return CommandResult::error("Missing required parameter: topology"),
    };
    if let Err(e) = validate_topology_name(&topo_name) {
        return CommandResult::error(e);
    }

    let idx_key = custom_index_key(&constellation);
    let tk = custom_topology_key(&constellation, &topo_name);
    let removed: i64 = redis::cmd("HDEL")
        .arg(&idx_key)
        .arg(&topo_name)
        .query(conn)
        .unwrap_or(0);
    let _ = redis::cmd("DEL")
        .arg(format!("{}:schema", tk))
        .arg(format!("{}:entities", tk))
        .arg(format!("{}:meta", tk))
        .query::<i64>(conn);

    evict_custom(&constellation, &topo_name);
    let dir = super::horon_mesh::projection_dir();
    let htt = custom_htt_path(&dir, &constellation, &topo_name);
    let _ = std::fs::remove_file(&htt);
    let _ = std::fs::remove_file(htt.with_extension("htt.wal"));

    CommandResult::success(json!({
        "dropped": removed > 0,
        "constellation": constellation,
        "topology": topo_name,
    }))
}

// ─────────────────────────── Async Discover Handler ────────────────────────

pub fn handle_custom_topo_discover_async<'a>(
    command: &'a Command,
    conn: &'a mut AsyncConnection,
    site_id: &'a str,
    _debug_mode: bool,
) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
    Box::pin(async move {
        let constellation = constellation_name_for(&command.parameters);
        let topo_name = match command.parameters.get("topology").and_then(|v| v.as_str()) {
            Some(n) if !n.trim().is_empty() => n.trim().to_string(),
            _ => return CommandResult::error("Missing required parameter: topology"),
        };
        let schema = match load_schema_async(conn, &constellation, &topo_name).await {
            Ok(s) => s,
            Err(e) => return CommandResult::error(e),
        };
        let req: CustomDiscoverRequest = match serde_json::from_value(command.parameters.clone()) {
            Ok(r) => r,
            Err(e) => return CommandResult::error(format!("Invalid custom_topo_discover params: {}", e)),
        };
        let proj = match get_or_open_custom(&constellation, schema) {
            Ok(p) => p,
            Err(e) => return CommandResult::error(e),
        };
        let tk = custom_topology_key(&constellation, &topo_name);
        if let Err(e) = proj.sync_from_valkey_async(conn, &tk).await {
            return CommandResult::error(e);
        }
        match proj.discover(site_id, &req) {
            Ok(val) => CommandResult::success(val),
            Err(e) => CommandResult::error(e),
        }
    })
}

/// Register all 7 custom spatial Horon topology commands.
pub fn register(
    handlers: &mut HashMap<String, CommandHandlerFn>,
    async_handlers: &mut HashMap<String, AsyncCommandHandlerFn>,
    descriptors: &mut Vec<CommandDescriptor>,
) {
    let entries: &[(&str, &str, CommandHandlerFn, &str, &str)] = &[
        (
            "custom_topo_create",
            "CUSTOM_TOPO_CREATE",
            handle_custom_topo_create,
            "Create a custom spatial Horon topology (e.g. users, actions, logs-anomalies) with ordered/categorical schema and spatial or windowed_stream retention (operator-only).",
            r#"{"cmd":"custom_topo_create","params":{"name":"users","dimensions":[{"name":"trust","kind":"ordered"},{"name":"role","kind":"categorical"}]}}"#,
        ),
        (
            "custom_topo_list",
            "CUSTOM_TOPO_LIST",
            handle_custom_topo_list,
            "List all custom spatial Horon topologies in the constellation.",
            r#"{"cmd":"custom_topo_list","params":{}}"#,
        ),
        (
            "custom_topo_upsert",
            "CUSTOM_TOPO_UPSERT",
            handle_custom_topo_upsert,
            "Upsert an entity or sliding-window feature vector into a custom Horon topology (writes ValKey + push-syncs local .htt).",
            r#"{"cmd":"custom_topo_upsert","params":{"topology":"users","id":"u1","axes":{"trust":0.9},"facets":{"role":["admin"]}}}"#,
        ),
        (
            "custom_topo_delete_entity",
            "CUSTOM_TOPO_DELETE_ENTITY",
            handle_custom_topo_delete_entity,
            "Delete an entity from a custom spatial Horon topology.",
            r#"{"cmd":"custom_topo_delete_entity","params":{"topology":"users","id":"u1"}}"#,
        ),
        (
            "custom_topo_discover",
            "CUSTOM_TOPO_DISCOVER",
            handle_custom_topo_discover,
            "Query a custom spatial Horon topology in filter, Q64.64 stratified shortfall, or exact Pareto mode with SHA3-256 QueryReceipt and tenant isolation.",
            r#"{"cmd":"custom_topo_discover","params":{"topology":"actions","mode":"pareto","objectives":[{"axis":"risk","direction":"at_most","target":"0.0"}]}}"#,
        ),
        (
            "custom_topo_checkpoint",
            "CUSTOM_TOPO_CHECKPOINT",
            handle_custom_topo_checkpoint,
            "Export an Ed25519 + hybrid ML-DSA-65 signed checkpoint for a custom topology .htt cartridge (operator-only).",
            r#"{"cmd":"custom_topo_checkpoint","params":{"topology":"users"}}"#,
        ),
        (
            "custom_topo_drop",
            "CUSTOM_TOPO_DROP",
            handle_custom_topo_drop,
            "Drop a custom spatial Horon topology and remove its cartridge (operator-only; requires confirm: CONFIRM).",
            r#"{"cmd":"custom_topo_drop","params":{"topology":"users","confirm":"CONFIRM"}}"#,
        ),
    ];

    for &(lower, upper, func, desc, example) in entries {
        handlers.insert(lower.to_string(), func);
        handlers.insert(upper.to_string(), func);
        descriptors.push(CommandDescriptor {
            name: lower,
            category: "custom_topology",
            description: desc,
            params_schema: json!({"type": "object"}),
            returns_schema: json!({"type": "object"}),
            example,
            async_capable: lower == "custom_topo_discover",
            lane: Lane::Concurrent,
        });
    }

    async_handlers.insert(
        "custom_topo_discover".to_string(),
        handle_custom_topo_discover_async,
    );
    async_handlers.insert(
        "CUSTOM_TOPO_DISCOVER".to_string(),
        handle_custom_topo_discover_async,
    );
}
