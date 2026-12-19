//! `register_service`, `deregister_service`, `geometric_discover` and
//! `geometric_discover_range` on the one topology (SPEC-ONE-TOPOLOGY §4, §13.3).
//!
//! ValKey is the distributed write/relay/consensus bus: a registration declares axes
//! BY NAME (words for colours and rungs, a fraction where the axis is freeform), is
//! validated by the compiled schema, written atomically to ValKey, and push-synced to
//! the node's persistent Horon `.htt` engine (`GNODE_HORON_DIR`).
//! Discovery (`geometric_discover`, `geometric_discover_range`, `discover_with_endpoints`)
//! executes natively on Horon with O(1) ValKey generation reconciliation, strict tenant
//! isolation, and replayable SHA3-256 receipts. Both lanes (sync batch, async concurrent)
//! run the same plan.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;

use log::warn;
use redis::aio::MultiplexedConnection as AsyncConnection;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::constellation::{encode, AxisValue, Constellation, Declared, Encoded, Filters, Placement};
use crate::integration::handlers::types::CommandResult;
use crate::topology_schema::{layer_interval, TopologySchema};

static SCHEMA: OnceLock<Option<TopologySchema>> = OnceLock::new();

/// The compiled schema, loaded once from `topology_schema.yaml` beside the tier files.
pub fn schema() -> Option<&'static TopologySchema> {
    SCHEMA.get_or_init(|| {
        TopologySchema::locate()
            .and_then(|tp| match TopologySchema::load(&tp) {
                Ok(s) => Some(s),
                Err(e) => { warn!("topology_schema.yaml does not compile: {}", e); None }
            })
    }).as_ref()
}

/// `register_service` under the one topology.
#[derive(Debug, Deserialize)]
pub struct RegisterParams {
    pub id: String,
    /// `site` | `app` | `daemon` | `component` | `node`, or a shape key such as `3.3`.
    #[serde(default = "default_shape")]
    pub shape: String,
    #[serde(default = "default_env")]
    pub environment: String,
    /// axis name → word, list of words, or fraction in [0, 1]
    #[serde(default)]
    pub axes: BTreeMap<String, Value>,
    #[serde(default)]
    pub metadata: Value,
    /// The node this instance runs on: makes a 4.2 placement with `capacity_weight`.
    #[serde(default)]
    pub on: Option<String>,
    #[serde(default = "default_weight")]
    pub capacity_weight: u32,
    /// The component name in the heartbeat key, when it differs from `id`.
    #[serde(default)]
    pub heartbeat: Option<String>,
    #[serde(default)]
    pub holds: Vec<String>,
    #[serde(default)]
    pub requires: Vec<String>,
    #[serde(default)]
    pub peers: Vec<String>,
    /// The legacy numeric form; refused by name when present.
    #[serde(default)]
    pub capabilities: Option<Value>,
    /// The constellation to register in; must be served by this daemon. Default: the caller's.
    #[serde(default)]
    pub constellation: Option<String>,
    /// This registration is the whole declaration: stored axes and colours it leaves out are dropped.
    /// Without it, leaving one out is refused.
    #[serde(default)]
    pub replace: bool,
}

fn default_shape() -> String { "app".to_string() }
fn default_env() -> String { "production".to_string() }
fn default_weight() -> u32 { 1 }

/// A shape word or key → the shape key the schema knows.
pub fn shape_key(word: &str) -> Result<String, String> {
    Ok(match word {
        "node" | "1" => "1",
        "component" | "2" => "2",
        "site" | "web" | "3.1" => "3.1",
        "app" | "headless" | "3.2" => "3.2",
        "daemon" | "service" | "3.3" => "3.3",
        other => return Err(format!("shape {:?} is not one of site, app, daemon, component, node", other)),
    }.to_string())
}

/// What one registration writes: the entity, optionally its placement, its labels.
#[derive(Debug)]
pub struct RegisterPlan {
    pub entity: Encoded,
    pub placement: Option<(Placement, Encoded)>,
    pub labels: Option<(Vec<String>, Vec<String>, Vec<String>)>,
    pub replace: bool,
}

pub fn plan_register(schema: &TopologySchema, p: &RegisterParams) -> Result<RegisterPlan, String> {
    if p.id.is_empty() {
        return Err("Service ID cannot be empty".to_string());
    }
    if p.capabilities.is_some() {
        return Err("capabilities by number are not axes: declare `shape` and `axes` by name".to_string());
    }
    let sh = shape_key(&p.shape)?;
    let mut d = Declared::new(&p.id, &sh, &p.environment);
    let mut meta = if p.metadata.is_object() { p.metadata.clone() } else { json!({}) };
    if let Some(hb) = &p.heartbeat {
        meta["heartbeat"] = json!(hb);
    }
    if p.capacity_weight != 1 {
        // The registrar reads it when it places this service from a heartbeat (D13: 0 = standby).
        meta["capacity_weight"] = json!(p.capacity_weight);
    }
    d = d.meta(meta);
    for (name, v) in &p.axes {
        let value = match v {
            Value::String(w) => AxisValue::Word(w.clone()),
            Value::Array(a) => AxisValue::Words(a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect()),
            Value::Number(n) => AxisValue::Fraction(n.as_f64().unwrap_or(f64::NAN)),
            _ => return Err(format!("axis {} must be a word, a list of words or a fraction", name)),
        };
        d.axes.insert(name.clone(), value);
    }
    let entity = encode(schema, &d).map_err(|e| e.to_string())?;
    let placement = match &p.on {
        Some(node) if sh.starts_with('3') => {
            let pl = Placement {
                of: p.id.clone(), on: node.clone(), env: p.environment.clone(),
                heartbeat: if sh == "3.1" { "gnode-daemon".to_string() } else { p.heartbeat.clone().unwrap_or_else(|| p.id.clone()) },
                heartbeat_env: if sh == "3.1" { Some("all".to_string()) } else { None },
                weight: p.capacity_weight,
            };
            let pd = Declared::new(&pl.id(), "4.2", &p.environment).fraction("capacity_weight", (p.capacity_weight as f64 / 100.0).min(1.0));
            Some((pl, encode(schema, &pd).map_err(|e| e.to_string())?))
        }
        Some(_) => return Err("`on` places a service; nodes and components are placed by heartbeat".to_string()),
        None => None,
    };
    let labels = if p.holds.is_empty() && p.requires.is_empty() && p.peers.is_empty() { None } else { Some((p.holds.clone(), p.requires.clone(), p.peers.clone())) };
    Ok(RegisterPlan { entity, placement, labels, replace: p.replace })
}

fn fcall(tk: &str, f: &str, args: &[&str]) -> redis::Cmd {
    let mut c = redis::cmd("FCALL");
    c.arg(f).arg(1).arg(tk);
    for a in args { c.arg(*a); }
    c
}

fn fcall_ro(tk: &str, f: &str, args: &[&str]) -> redis::Cmd {
    let mut c = redis::cmd("FCALL_RO");
    c.arg(f).arg(1).arg(tk);
    for a in args { c.arg(*a); }
    c
}

/// The FCALLs a plan issues, in order (pure, so a test can read them).
pub fn register_cmds(c: &Constellation, plan: &RegisterPlan) -> Vec<redis::Cmd> {
    let tk = c.key();
    let e = &plan.entity;
    let mut cmds = vec![
        fcall(&tk, "GNODE_ENSURE_CONSTELLATION", &[]),
        fcall(&tk, "GNODE_TOPO_REGISTER", &[&e.id, &e.shape, &e.record, &e.ordered, &e.colours, &e.preserve, if plan.replace { "replace" } else { "" }]),
    ];
    if let Some((p, pe)) = &plan.placement {
        let w = p.weight.to_string();
        let hbe = p.heartbeat_env.clone().unwrap_or_default();
        cmds.push(fcall(&tk, "GNODE_TOPO_PLACE", &[&pe.id, &pe.shape, &p.of, &p.on, &p.env, &p.heartbeat, &w, &pe.record, &pe.ordered, &pe.colours, &hbe]));
    }
    if let Some((h, r, pe)) = &plan.labels {
        let (h, r, pe) = (serde_json::to_string(h).unwrap_or_default(), serde_json::to_string(r).unwrap_or_default(), serde_json::to_string(pe).unwrap_or_default());
        cmds.push(fcall(&tk, "GNODE_TOPO_LABEL", &[&e.id, &h, &r, &pe]));
    }
    cmds
}

fn register_reply(plan: &RegisterPlan, c: &Constellation) -> CommandResult {
    CommandResult::success(json!({
        "status": "ok",
        "service_id": plan.entity.id,
        "registered": true,
        "shape": plan.entity.shape,
        "constellation": c.name,
        "topology_key": c.key(),
        "placement": plan.placement.as_ref().map(|(p, _)| p.id()),
    }))
}

pub fn register(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let Some(schema) = schema() else { return CommandResult::error("topology schema not loaded") };
    let p: RegisterParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = match crate::constellation::named_or_for_site(conn, p.constellation.as_deref(), site_id) { Ok(c) => c, Err(e) => return CommandResult::error(e) };
    let c = &c;
    let plan = match plan_register(schema, &p) { Ok(p) => p, Err(e) => return CommandResult::error(e) };
    for cmd in register_cmds(c, &plan) {
        if let Err(e) = cmd.query::<String>(conn) {
            return CommandResult::error(format!("Registration refused: {}", e));
        }
    }
    let placement_id = plan.placement.as_ref().map(|(pl, _)| pl.id());
    let mut synced_ids: Vec<&str> = vec![plan.entity.id.as_str()];
    if let Some(ref pid) = placement_id {
        synced_ids.push(pid.as_str());
    }
    let gen_steps = 1
        + u64::from(plan.placement.is_some())
        + u64::from(plan.labels.is_some());
    super::horon_mesh::push_sync_after_register(conn, c, &synced_ids, gen_steps);
    register_reply(&plan, c)
}

pub async fn register_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let Some(schema) = schema() else { return CommandResult::error("topology schema not loaded") };
    let p: RegisterParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = match p.constellation.as_deref() {
        Some(n) => match crate::constellation::served().into_iter().find(|c| c.name == n) { Some(c) => c, None => return CommandResult::error(format!("constellation {} is not served by this daemon", n)) },
        None => crate::constellation::for_entity_async(conn, site_id).await,
    };
    let c = &c;
    let plan = match plan_register(schema, &p) { Ok(p) => p, Err(e) => return CommandResult::error(e) };
    for cmd in register_cmds(c, &plan) {
        if let Err(e) = cmd.query_async::<String>(conn).await {
            return CommandResult::error(format!("Registration refused: {}", e));
        }
    }
    let placement_id = plan.placement.as_ref().map(|(pl, _)| pl.id());
    let mut synced_ids: Vec<&str> = vec![plan.entity.id.as_str()];
    if let Some(ref pid) = placement_id {
        synced_ids.push(pid.as_str());
    }
    let gen_steps = 1
        + u64::from(plan.placement.is_some())
        + u64::from(plan.labels.is_some());
    super::horon_mesh::push_sync_after_register_async(conn, c, &synced_ids, gen_steps).await;
    register_reply(&plan, c)
}

#[derive(Debug, Deserialize)]
pub struct DeregisterParams {
    #[serde(alias = "id")]
    pub service_id: String,
}

fn deregister_reply(id: &str, r: redis::RedisResult<String>) -> CommandResult {
    match r {
        Ok(_) => CommandResult::success(json!({ "status": "deregistered", "service_id": id })),
        Err(e) if e.to_string().contains("unknown") => CommandResult::success(json!({ "status": "not_found", "service_id": id })),
        Err(e) => CommandResult::error(format!("Deregistration refused: {}", e)),
    }
}

pub fn deregister(conn: &mut redis::Connection, _site_id: &str, params: Value) -> CommandResult {
    let p: DeregisterParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    if p.service_id.is_empty() { return CommandResult::error("Service ID cannot be empty"); }
    if p.service_id == "gNode" || p.service_id.starts_with("gNode@") { return CommandResult::error("Cannot deregister the gNode component itself"); }
    let c = crate::constellation::for_entity(conn, &p.service_id);
    let r: redis::RedisResult<String> = fcall(&c.key(), "GNODE_TOPO_DEREGISTER", &[&p.service_id]).query(conn);
    if r.is_ok() {
        super::horon_mesh::push_sync_after_deregister(conn, &c, &p.service_id);
    }
    deregister_reply(&p.service_id, r)
}

pub async fn deregister_async(conn: &mut AsyncConnection, _site_id: &str, params: Value) -> CommandResult {
    let p: DeregisterParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    if p.service_id.is_empty() { return CommandResult::error("Service ID cannot be empty"); }
    if p.service_id == "gNode" || p.service_id.starts_with("gNode@") { return CommandResult::error("Cannot deregister the gNode component itself"); }
    let c = crate::constellation::for_entity_async(conn, &p.service_id).await;
    let r: redis::RedisResult<String> = fcall(&c.key(), "GNODE_TOPO_DEREGISTER", &[&p.service_id]).query_async(conn).await;
    if r.is_ok() {
        super::horon_mesh::push_sync_after_deregister_async(conn, &c, &p.service_id).await;
    }
    deregister_reply(&p.service_id, r)
}

/// `geometric_discover` and `geometric_discover_range` under the one topology.
#[derive(Debug, Deserialize)]
pub struct DiscoverParams {
    /// A shape word or layer key; default every service.
    #[serde(default = "default_layer")]
    pub layer: String,
    #[serde(default)]
    pub facets: BTreeMap<String, Value>,
    /// ordered axis → [lo, hi] as fractions of the unit interval, or vocabulary words
    #[serde(default)]
    pub axes: BTreeMap<String, Value>,
    #[serde(default)]
    pub limit: usize,
    /// axes and colours the entity must not declare
    #[serde(default)]
    pub absent: Vec<String>,
    /// Legacy forms, refused by name.
    #[serde(default)]
    pub capabilities: Option<Value>,
    #[serde(default)]
    pub requirements: Option<Value>,
}

fn default_layer() -> String { "3".to_string() }

pub fn plan_discover(schema: &TopologySchema, p: &DiscoverParams) -> Result<(String, Filters), String> {
    if p.capabilities.is_some() {
        return Err("capabilities by number are not axes: name `facets` (words) and `axes` ([lo, hi])".to_string());
    }
    if p.requirements.is_some() {
        return Err("requirements by axis index are not axes: name `axes` ({name: [lo, hi]})".to_string());
    }
    let layer = match p.layer.as_str() {
        "3" | "4" | "1" | "2" => p.layer.clone(),
        w => shape_key(w)?,
    };
    layer_interval(&layer)?;
    let mut f = Filters::default();
    for (name, v) in &p.facets {
        let words: Vec<&str> = match v {
            Value::String(s) => vec![s.as_str()],
            Value::Array(a) => a.iter().filter_map(|x| x.as_str()).collect(),
            _ => return Err(format!("facet {} must be a word or a list of words", name)),
        };
        f = f.facet(name, &words);
    }
    for (name, v) in &p.axes {
        let bounds = v.as_array().ok_or_else(|| format!("axis {} must be [lo, hi]", name))?;
        if bounds.len() != 2 { return Err(format!("axis {} must be [lo, hi]", name)); }
        let code = |b: &Value| -> Result<f64, String> {
            if let Some(n) = b.as_f64() { return Ok(n); }
            let word = b.as_str().ok_or_else(|| format!("axis {} bound must be a fraction or a word", name))?;
            // A word means what it means INSIDE the queried layer: `contract_version` has one
            // ladder on components and another on services.
            let in_layer = |k: &&str| *k == layer || k.starts_with(&format!("{}.", layer));
            let code = schema.shape_keys().into_iter().filter(in_layer)
                .find_map(|k| schema.shape(k).and_then(|s| s.resolve(name).and_then(|i| s.slot(i)).and_then(|d| d.values.get(word).copied())));
            code.ok_or_else(|| format!("{} = {} is not a rung of the axis in layer {}", name, word, layer))
        };
        f = f.range(name, code(&bounds[0])?, code(&bounds[1])?);
    }
    for name in &p.absent {
        let in_layer = |k: &&str| *k == layer || k.starts_with(&format!("{}.", layer));
        if !schema.shape_keys().into_iter().filter(in_layer).any(|k| schema.shape(k).and_then(|s| s.resolve(name)).is_some()) {
            return Err(format!("{} is not an axis or colour of layer {}", name, layer));
        }
        f = f.without(name);
    }
    Ok((layer, f))
}

fn discover_reply_horon(
    res: crate::horon_mesh::OneTopologyDiscoveryResult,
    layer: &str,
    c: &Constellation,
) -> CommandResult {
    let results: Vec<Value> = res
        .matches
        .iter()
        .map(|m| {
            let r = &m.record;
            json!({
                "service_id": m.entity.id,
                "shape": m.entity.shape,
                "environment": m.entity.environment,
                "colour": m.entity.colour_json(),
                "metadata": m.entity.metadata_json(),
                "health": r["pd"][17],
                "load": r["pd"][16],
            })
        })
        .collect();
    CommandResult::success(json!({
        "total_matches": results.len(),
        "results": results,
        "layer": layer,
        "topology_key": c.key(),
        "lookup": "horon",
        "receipt": res.receipt,
    }))
}

/// The shapes a tenant registers itself as (tenant_guard: site, web, app, headless). Another tenant's record
/// of one of these is not a tenant's to see.
const TENANT_SHAPES: [&str; 2] = ["3.1", "3.2"];

/// Tenant-scoped discovery options for `site_id`. The operator (a served constellation's own tag)
/// sees every record. A tenant sees the providers and other entities the operator's manifest registers, and
/// its own records, but no other tenant's site or app: those carried every tenant's url, name, active gCore
/// managers and PHP version to every other tenant (11-05). Enforced inside Horon before `limit` and receipt hashing.
pub fn discover_opts(site_id: &str, limit: usize) -> Value {
    if crate::constellation::served().iter().any(|c| c.name == site_id) {
        return json!({ "limit": limit });
    }
    let private: Vec<[String; 2]> = TENANT_SHAPES.iter()
        .filter_map(|s| layer_interval(s).ok())
        .map(|(lo, hi)| [lo.to_string(), hi.to_string()])
        .collect();
    json!({ "limit": limit, "private": private, "own": site_id })
}

pub fn discover(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let Some(schema) = schema() else { return CommandResult::error("topology schema not loaded") };
    let c = &crate::constellation::for_entity(conn, site_id);
    let p: DiscoverParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let (layer, f) = match plan_discover(schema, &p) { Ok(x) => x, Err(e) => return CommandResult::error(e) };
    let query = match crate::horon_mesh::OneTopologyQuery::from_filters(&layer, &f, p.limit) {
        Ok(q) => q,
        Err(e) => return CommandResult::error(format!("Discovery refused: {}", e)),
    };
    let proj = match super::horon_mesh::sync_constellation(conn, c) {
        Ok(proj) => proj,
        Err(e) => return CommandResult::error(format!("Discovery refused: {}", e)),
    };
    match proj.discover_one_topology(site_id, &query) {
        Ok(res) => discover_reply_horon(res, &layer, c),
        Err(e) => CommandResult::error(format!("Discovery refused: {}", e)),
    }
}

pub async fn discover_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let Some(schema) = schema() else { return CommandResult::error("topology schema not loaded") };
    let c = &crate::constellation::for_entity_async(conn, site_id).await;
    let p: DiscoverParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let (layer, f) = match plan_discover(schema, &p) { Ok(x) => x, Err(e) => return CommandResult::error(e) };
    let query = match crate::horon_mesh::OneTopologyQuery::from_filters(&layer, &f, p.limit) {
        Ok(q) => q,
        Err(e) => return CommandResult::error(format!("Discovery refused: {}", e)),
    };
    let proj = match super::horon_mesh::sync_constellation_async(conn, c).await {
        Ok(proj) => proj,
        Err(e) => return CommandResult::error(format!("Discovery refused: {}", e)),
    };
    match proj.discover_one_topology(site_id, &query) {
        Ok(res) => discover_reply_horon(res, &layer, c),
        Err(e) => CommandResult::error(format!("Discovery refused: {}", e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn a_tenant_discovers_without_other_tenants_sites_the_operator_sees_all() {
        let t = discover_opts("site_a", 5);
        assert_eq!(t["own"], "site_a");
        assert_eq!(t["limit"], 5);
        let private: Vec<(String, String)> = t["private"].as_array().unwrap().iter()
            .map(|iv| (iv[0].as_str().unwrap().to_string(), iv[1].as_str().unwrap().to_string())).collect();
        let want: Vec<(String, String)> = ["3.1", "3.2"].iter()
            .map(|s| { let (lo, hi) = layer_interval(s).unwrap(); (lo.to_string(), hi.to_string()) }).collect();
        assert_eq!(private, want, "sites and apps (what a tenant may register as) are private to their owner");
        let op = discover_opts(crate::daemon::GNodeDaemon::get_topology_namespace(), 5);
        assert!(op.get("private").is_none() && op.get("own").is_none(), "the served constellation's own tag sees every record");
    }

    fn schema() -> TopologySchema {
        TopologySchema::load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("config/topology_schema.yaml")).unwrap()
    }

    #[test]
    fn a_registration_declares_axes_by_name_and_may_place_itself() {
        let s = schema();
        let p: RegisterParams = serde_json::from_value(json!({
            "id": "gflow", "shape": "daemon", "environment": "production",
            "axes": { "protocol": ["gnode_stream"], "domain": ["workflow"], "implementation_language": "rust", "contract_version": "v2", "fundamentality": 0.3 },
            "metadata": { "manifest": "gFlow/geodeploy.yaml" }, "on": "node-alpha", "capacity_weight": 3, "heartbeat": "gflow",
            "holds": ["infra"], "requires": []
        })).unwrap();
        let plan = plan_register(&s, &p).unwrap();
        assert_eq!(plan.entity.shape, "3.3");
        let (pl, pe) = plan.placement.as_ref().unwrap();
        assert_eq!(pl.id(), "gflow@node-alpha");
        assert_eq!(pl.weight, 3);
        assert_eq!(pe.shape, "4.2");
        assert!(plan.labels.is_some());
        let cmds = register_cmds(&Constellation::new("geodineum"), &plan);
        assert_eq!(cmds.len(), 4, "ensure, register, place, label");
        let record: Value = serde_json::from_str(&plan.entity.record).unwrap();
        assert_eq!(record["m"]["heartbeat"], "gflow");
    }

    #[test]
    fn a_site_is_placed_on_its_host_and_reads_the_host_daemon_heartbeat() {
        let s = schema();
        let p: RegisterParams = serde_json::from_value(json!({ "id": "nierto_com", "shape": "site", "on": "node-alpha" })).unwrap();
        let plan = plan_register(&s, &p).unwrap();
        let (pl, _) = plan.placement.expect("a site with `on` is placed");
        assert_eq!((pl.on.as_str(), pl.heartbeat.as_str(), pl.heartbeat_env.as_deref()), ("node-alpha", "gnode-daemon", Some("all")));
        let p: RegisterParams = serde_json::from_value(json!({ "id": "gflow", "shape": "daemon", "on": "node-alpha" })).unwrap();
        let (pl, _) = plan_register(&s, &p).unwrap().placement.unwrap();
        assert_eq!((pl.heartbeat.as_str(), pl.heartbeat_env.as_deref()), ("gflow", None), "a daemon keeps its own heartbeat");
    }

    #[test]
    fn the_legacy_forms_are_refused_by_name() {
        let s = schema();
        let p: RegisterParams = serde_json::from_value(json!({ "id": "x", "capabilities": { "protocol": 0.5 } })).unwrap();
        assert!(plan_register(&s, &p).unwrap_err().contains("by name"));
        let p: RegisterParams = serde_json::from_value(json!({ "id": "x", "shape": "pipeline" })).unwrap();
        assert!(plan_register(&s, &p).unwrap_err().contains("shape"));
        let p: RegisterParams = serde_json::from_value(json!({ "id": "x", "shape": "node", "on": "node-alpha" })).unwrap();
        assert!(plan_register(&s, &p).unwrap_err().contains("heartbeat"));
        let p: RegisterParams = serde_json::from_value(json!({ "id": "x", "shape": "daemon", "axes": { "protocol": ["pigeon"] } })).unwrap();
        assert!(plan_register(&s, &p).unwrap_err().contains("vocabulary"));
        let d: DiscoverParams = serde_json::from_value(json!({ "capabilities": { "domain_primary": 0.5 } })).unwrap();
        assert!(plan_discover(&s, &d).unwrap_err().contains("by number"));
        let d: DiscoverParams = serde_json::from_value(json!({ "requirements": { "8": { "eq": 0.9 } } })).unwrap();
        assert!(plan_discover(&s, &d).unwrap_err().contains("index"));
    }

    #[test]
    fn a_discovery_names_facets_and_axis_ranges_by_word_or_fraction() {
        let s = schema();
        let d: DiscoverParams = serde_json::from_value(json!({ "layer": "daemon", "facets": { "implementation_language": "rust", "protocol": ["gnode_stream", "resp3_direct"] }, "axes": { "contract_version": ["v2", "v5"], "latency_class": [0.0, 0.5] }, "limit": 5 })).unwrap();
        let (layer, f) = plan_discover(&s, &d).unwrap();
        assert_eq!(layer, "3.3");
        assert_eq!(f.facets["protocol"].len(), 2);
        assert!(f.axes.contains_key("contract_version") && f.axes.contains_key("latency_class"));
        let d: DiscoverParams = serde_json::from_value(json!({})).unwrap();
        assert_eq!(plan_discover(&s, &d).unwrap().0, "3", "default: every service");
        assert!(!serde_json::to_string(&f).unwrap().contains("absent"), "no absent filter, no key: the query JSON is as before");
        let d: DiscoverParams = serde_json::from_value(json!({ "layer": "daemon", "absent": ["contract_version", "domain"] })).unwrap();
        assert_eq!(plan_discover(&s, &d).unwrap().1.absent, vec!["contract_version", "domain"]);
        let d: DiscoverParams = serde_json::from_value(json!({ "absent": ["contract_versoin"] })).unwrap();
        assert!(plan_discover(&s, &d).unwrap_err().contains("not an axis or colour"), "a misspelt axis is refused, not matched everywhere");
    }

    #[test]
    fn a_registration_replaces_only_when_it_says_so() {
        let s = schema();
        let p: RegisterParams = serde_json::from_value(json!({ "id": "gflow", "shape": "daemon" })).unwrap();
        assert!(!plan_register(&s, &p).unwrap().replace);
        let c = Constellation::new("geodineum");
        let args = |plan: &RegisterPlan| register_cmds(&c, plan)[1].get_packed_command();
        assert!(!String::from_utf8_lossy(&args(&plan_register(&s, &p).unwrap())).contains("replace"));
        let p: RegisterParams = serde_json::from_value(json!({ "id": "gflow", "shape": "daemon", "replace": true })).unwrap();
        assert!(String::from_utf8_lossy(&args(&plan_register(&s, &p).unwrap())).contains("replace"));
    }
}

// ============================================================================
// Edges on the one topology (K7): the daemon's only edge surface once the 3-D handlers go.
// An edge exists only if φ(from) > φ(to); the library refuses the rest (P-c).
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct EdgeParams {
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Deserialize)]
pub struct EdgeListParams {
    pub id: String,
    #[serde(default = "default_dir")]
    pub direction: String,
}

fn default_dir() -> String { "outgoing".to_string() }

fn edge_reply(from: &str, to: &str, r: redis::RedisResult<String>) -> CommandResult {
    match r {
        Ok(_) => CommandResult::success(json!({ "ok": true, "from": from, "to": to })),
        Err(e) => CommandResult::error(format!("edge {} -> {} refused: {}", from, to, e)),
    }
}

/// The potential check without the write: what `GNODE_TOPO_ADD_EDGE` would decide.
pub fn validate_edge(conn: &mut redis::Connection, c: &Constellation, from: &str, to: &str) -> CommandResult {
    let tk = c.key();
    let score = |conn: &mut redis::Connection, axis: &str, id: &str| -> Option<f64> {
        redis::cmd("ZSCORE").arg(format!("{}:ix:{}", tk, axis)).arg(id).query::<Option<f64>>(conn).ok().flatten()
    };
    let (Some(lf), Some(lt)) = (score(conn, "layer", from), score(conn, "layer", to)) else {
        return CommandResult::success(json!({ "valid": false, "reason": "both ends must carry a layer" }));
    };
    let pf = score(conn, "fundamentality", from).unwrap_or(0.0);
    let pt = score(conn, "fundamentality", to).unwrap_or(0.0);
    let (tf, tt) = ((lf / 2f64.powi(40)).floor(), (lt / 2f64.powi(40)).floor());
    let valid = from != to && (tf > tt || (tf == tt && pf > pt));
    CommandResult::success(json!({
        "valid": valid, "from": from, "to": to,
        "phi_from": [tf, pf], "phi_to": [tt, pt],
        "reason": if valid { Value::Null } else { json!("phi(from) must exceed phi(to): the top-level layer digit, then fundamentality") },
    }))
}

pub fn edge_add(conn: &mut redis::Connection, _site_id: &str, params: Value) -> CommandResult {
    let p: EdgeParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = crate::constellation::for_entity(conn, &p.from);
    let meta = if p.metadata.is_object() { p.metadata.to_string() } else { "{}".to_string() };
    edge_reply(&p.from, &p.to, fcall(&c.key(), "GNODE_TOPO_ADD_EDGE", &[&p.from, &p.to, &meta]).query(conn))
}

pub fn edge_remove(conn: &mut redis::Connection, _site_id: &str, params: Value) -> CommandResult {
    let p: EdgeParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = crate::constellation::for_entity(conn, &p.from);
    edge_reply(&p.from, &p.to, fcall(&c.key(), "GNODE_TOPO_REMOVE_EDGE", &[&p.from, &p.to]).query(conn))
}

pub fn edge_list(conn: &mut redis::Connection, _site_id: &str, params: Value) -> CommandResult {
    let p: EdgeListParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = crate::constellation::for_entity(conn, &p.id);
    let set = match p.direction.as_str() { "incoming" => "in", "outgoing" => "out", other => return CommandResult::error(format!("direction {} is not outgoing or incoming", other)) };
    let ids: redis::RedisResult<Vec<String>> = redis::cmd("SMEMBERS").arg(format!("{}:{}:{}", c.key(), set, p.id)).query(conn);
    match ids {
        Ok(mut v) => { v.sort(); CommandResult::success(json!({ "id": p.id, "direction": p.direction, "edges": v })) }
        Err(e) => CommandResult::error(format!("edge list failed: {}", e)),
    }
}

pub fn edge_validate(conn: &mut redis::Connection, _site_id: &str, params: Value) -> CommandResult {
    let p: EdgeParams = match serde_json::from_value(params) { Ok(p) => p, Err(e) => return CommandResult::error(format!("Invalid parameters: {}", e)) };
    let c = crate::constellation::for_entity(conn, &p.from);
    validate_edge(conn, &c, &p.from, &p.to)
}

// ============================================================================
// Dependency reasoning verbs (R-14-TOPO-DEPS): read-only FCALL_RO on the one topology.
// ============================================================================

#[derive(Debug, Default, Deserialize)]
pub struct DepsParams {
    pub id: String,
    #[serde(default)]
    pub max_depth: Option<u32>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub constellation: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct BlastRadiusParams {
    pub id: String,
    #[serde(default)]
    pub max_depth: Option<u32>,
    #[serde(default)]
    pub include_placements: Option<bool>,
    #[serde(default)]
    pub constellation: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct CycleCheckParams {
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub to: Option<String>,
    #[serde(default)]
    pub constellation: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct UnmetRequiresParams {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub constellation: Option<String>,
}

fn resolve_reasoning_constellation(
    conn: &mut redis::Connection,
    constellation: Option<&str>,
    entity_hint: &str,
    site_id: &str,
) -> Result<Constellation, String> {
    if let Some(name) = constellation.filter(|s| !s.is_empty()) {
        if !super::introspection::is_operator_caller(site_id) {
            return Err(format!("{} may not query constellation {:?}", site_id, name));
        }
        return crate::constellation::served()
            .into_iter()
            .find(|c| c.name == name)
            .ok_or_else(|| format!("constellation {} is not served by this daemon", name));
    }
    let hint = if !entity_hint.is_empty() { entity_hint } else { site_id };
    Ok(crate::constellation::for_entity(conn, hint))
}

async fn resolve_reasoning_constellation_async(
    conn: &mut AsyncConnection,
    constellation: Option<&str>,
    entity_hint: &str,
    site_id: &str,
) -> Result<Constellation, String> {
    if let Some(name) = constellation.filter(|s| !s.is_empty()) {
        if !super::introspection::is_operator_caller(site_id) {
            return Err(format!("{} may not query constellation {:?}", site_id, name));
        }
        return crate::constellation::served()
            .into_iter()
            .find(|c| c.name == name)
            .ok_or_else(|| format!("constellation {} is not served by this daemon", name));
    }
    let hint = if !entity_hint.is_empty() { entity_hint } else { site_id };
    Ok(crate::constellation::for_entity_async(conn, hint).await)
}

fn json_fcall_reply(verb: &str, r: redis::RedisResult<String>) -> CommandResult {
    match r {
        Ok(raw) => match serde_json::from_str::<Value>(&raw) {
            Ok(v) => CommandResult::success(v),
            Err(e) => CommandResult::error(format!("{} returned malformed JSON: {}", verb, e)),
        },
        Err(e) => CommandResult::error(format!("{} failed: {}", verb, e)),
    }
}

fn plan_deps_walk(site_id: &str, verb: &str, params: Value) -> Result<(DepsParams, String, String), String> {
    let p: DepsParams = serde_json::from_value(params).map_err(|e| format!("Invalid parameters: {}", e))?;
    if p.id.is_empty() {
        return Err("id cannot be empty".to_string());
    }
    if !super::introspection::is_operator_caller(site_id) && p.id != site_id {
        return Err(format!("{} may run {} only for itself, not {:?}", site_id, verb, p.id));
    }
    let depth_s = p.max_depth.map(|d| d.to_string()).unwrap_or_default();
    let kind_s = p.kind.clone().unwrap_or_default();
    Ok((p, depth_s, kind_s))
}

pub fn topology_deps(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, kind_s) = match plan_deps_walk(site_id, "topology_deps", params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation(conn, p.constellation.as_deref(), &p.id, site_id) {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_DEPS", &[&p.id, &depth_s, &kind_s]).query(conn);
    json_fcall_reply("topology_deps", r)
}

pub async fn topology_deps_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, kind_s) = match plan_deps_walk(site_id, "topology_deps", params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation_async(conn, p.constellation.as_deref(), &p.id, site_id).await {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_DEPS", &[&p.id, &depth_s, &kind_s]).query_async(conn).await;
    json_fcall_reply("topology_deps", r)
}

pub fn topology_dependents(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, kind_s) = match plan_deps_walk(site_id, "topology_dependents", params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation(conn, p.constellation.as_deref(), &p.id, site_id) {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_DEPENDENTS", &[&p.id, &depth_s, &kind_s]).query(conn);
    json_fcall_reply("topology_dependents", r)
}

pub async fn topology_dependents_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, kind_s) = match plan_deps_walk(site_id, "topology_dependents", params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation_async(conn, p.constellation.as_deref(), &p.id, site_id).await {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_DEPENDENTS", &[&p.id, &depth_s, &kind_s]).query_async(conn).await;
    json_fcall_reply("topology_dependents", r)
}

fn plan_blast_radius(site_id: &str, params: Value) -> Result<(BlastRadiusParams, String, String), String> {
    if !super::introspection::is_operator_caller(site_id) {
        return Err(format!("{} may not run topology_blast_radius: blast-radius analysis belongs to the operator", site_id));
    }
    let p: BlastRadiusParams = serde_json::from_value(params).map_err(|e| format!("Invalid parameters: {}", e))?;
    if p.id.is_empty() {
        return Err("id cannot be empty".to_string());
    }
    let depth_s = p.max_depth.map(|d| d.to_string()).unwrap_or_default();
    let inc_s = p.include_placements.map(|b| if b { "true" } else { "false" }.to_string()).unwrap_or_default();
    Ok((p, depth_s, inc_s))
}

pub fn topology_blast_radius(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, inc_s) = match plan_blast_radius(site_id, params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation(conn, p.constellation.as_deref(), &p.id, site_id) {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_BLAST_RADIUS", &[&p.id, &depth_s, &inc_s]).query(conn);
    json_fcall_reply("topology_blast_radius", r)
}

pub async fn topology_blast_radius_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let (p, depth_s, inc_s) = match plan_blast_radius(site_id, params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation_async(conn, p.constellation.as_deref(), &p.id, site_id).await {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_BLAST_RADIUS", &[&p.id, &depth_s, &inc_s]).query_async(conn).await;
    json_fcall_reply("topology_blast_radius", r)
}

fn plan_cycle_check(site_id: &str, params: Value) -> Result<CycleCheckParams, String> {
    let p: CycleCheckParams = serde_json::from_value(params).map_err(|e| format!("Invalid parameters: {}", e))?;
    let from = p.from.as_deref().filter(|s| !s.is_empty());
    let to = p.to.as_deref().filter(|s| !s.is_empty());
    if from.is_some() != to.is_some() {
        return Err("provide both `from` and `to` for pair mode, or omit both for whole-graph mode".to_string());
    }
    let is_op = super::introspection::is_operator_caller(site_id);
    match from {
        None if !is_op => {
            return Err(format!("{} may not run whole-graph topology_cycle_check: estate load ordering belongs to the operator", site_id));
        }
        Some(f) if !is_op && f != site_id => {
            return Err(format!("{} may cycle-check only its own edges, not those of {:?}", site_id, f));
        }
        _ => {}
    }
    Ok(p)
}

pub fn topology_cycle_check(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let p = match plan_cycle_check(site_id, params) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    let hint = p.from.as_deref().unwrap_or("");
    let c = match resolve_reasoning_constellation(conn, p.constellation.as_deref(), hint, site_id) {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = match (p.from.as_deref().filter(|s| !s.is_empty()), p.to.as_deref().filter(|s| !s.is_empty())) {
        (Some(f), Some(t)) => fcall_ro(&c.key(), "GNODE_TOPO_CYCLE_CHECK", &[f, t]).query(conn),
        _ => fcall_ro(&c.key(), "GNODE_TOPO_CYCLE_CHECK", &[]).query(conn),
    };
    json_fcall_reply("topology_cycle_check", r)
}

pub async fn topology_cycle_check_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let p = match plan_cycle_check(site_id, params) {
        Ok(p) => p,
        Err(e) => return CommandResult::error(e),
    };
    let hint = p.from.as_deref().unwrap_or("");
    let c = match resolve_reasoning_constellation_async(conn, p.constellation.as_deref(), hint, site_id).await {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = match (p.from.as_deref().filter(|s| !s.is_empty()), p.to.as_deref().filter(|s| !s.is_empty())) {
        (Some(f), Some(t)) => fcall_ro(&c.key(), "GNODE_TOPO_CYCLE_CHECK", &[f, t]).query_async(conn).await,
        _ => fcall_ro(&c.key(), "GNODE_TOPO_CYCLE_CHECK", &[]).query_async(conn).await,
    };
    json_fcall_reply("topology_cycle_check", r)
}

fn plan_unmet_requires(site_id: &str, params: Value) -> Result<(UnmetRequiresParams, String, String), String> {
    let p: UnmetRequiresParams = serde_json::from_value(params).map_err(|e| format!("Invalid parameters: {}", e))?;
    let id = p.id.as_deref().filter(|s| !s.is_empty());
    let is_op = super::introspection::is_operator_caller(site_id);
    match id {
        None if !is_op => {
            return Err(format!("{} may not run whole-constellation topology_unmet_requires: estate audit belongs to the operator", site_id));
        }
        Some(target) if !is_op && target != site_id => {
            return Err(format!("{} may inspect unmet_requires only for itself, not {:?}", site_id, target));
        }
        _ => {}
    }
    let id_s = id.unwrap_or("").to_string();
    let now_s = p.now_ms.map(|t| t.to_string()).unwrap_or_default();
    Ok((p, id_s, now_s))
}

pub fn topology_unmet_requires(conn: &mut redis::Connection, site_id: &str, params: Value) -> CommandResult {
    let (p, id_s, now_s) = match plan_unmet_requires(site_id, params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation(conn, p.constellation.as_deref(), &id_s, site_id) {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_UNMET_REQUIRES", &[&id_s, &now_s]).query(conn);
    json_fcall_reply("topology_unmet_requires", r)
}

pub async fn topology_unmet_requires_async(conn: &mut AsyncConnection, site_id: &str, params: Value) -> CommandResult {
    let (p, id_s, now_s) = match plan_unmet_requires(site_id, params) {
        Ok(x) => x,
        Err(e) => return CommandResult::error(e),
    };
    let c = match resolve_reasoning_constellation_async(conn, p.constellation.as_deref(), &id_s, site_id).await {
        Ok(c) => c,
        Err(e) => return CommandResult::error(e),
    };
    let r = fcall_ro(&c.key(), "GNODE_TOPO_UNMET_REQUIRES", &[&id_s, &now_s]).query_async(conn).await;
    json_fcall_reply("topology_unmet_requires", r)
}

use crate::daemon::Command;
use crate::integration::handlers::types::{AsyncCommandHandlerFn, CommandDescriptor, CommandHandlerFn, Lane};

macro_rules! sync_edge_handler {
    ($name:ident, $f:ident) => {
        fn $name(command: &Command, conn: &mut redis::Connection, site_id: &str, _debug: bool) -> CommandResult {
            $f(conn, site_id, command.parameters.clone())
        }
    };
}
macro_rules! async_topo_handler {
    ($name:ident, $f:ident) => {
        fn $name<'a>(
            command: &'a Command,
            conn: &'a mut AsyncConnection,
            site_id: &'a str,
            _debug: bool,
        ) -> Pin<Box<dyn Future<Output = CommandResult> + Send + 'a>> {
            Box::pin(async move { $f(conn, site_id, command.parameters.clone()).await })
        }
    };
}
sync_edge_handler!(h_edge_add, edge_add);
sync_edge_handler!(h_edge_remove, edge_remove);
sync_edge_handler!(h_edge_list, edge_list);
sync_edge_handler!(h_edge_validate, edge_validate);
sync_edge_handler!(h_topology_deps, topology_deps);
sync_edge_handler!(h_topology_dependents, topology_dependents);
sync_edge_handler!(h_topology_blast_radius, topology_blast_radius);
sync_edge_handler!(h_topology_cycle_check, topology_cycle_check);
sync_edge_handler!(h_topology_unmet_requires, topology_unmet_requires);

async_topo_handler!(h_topology_deps_async, topology_deps_async);
async_topo_handler!(h_topology_dependents_async, topology_dependents_async);
async_topo_handler!(h_topology_blast_radius_async, topology_blast_radius_async);
async_topo_handler!(h_topology_cycle_check_async, topology_cycle_check_async);
async_topo_handler!(h_topology_unmet_requires_async, topology_unmet_requires_async);

/// Registers the edge commands (ordered sync lane) and read-only dependency reasoning
/// commands (`Lane::Concurrent`, both sync and async handlers via `FCALL_RO`).
pub fn register_commands(
    handlers: &mut std::collections::HashMap<String, CommandHandlerFn>,
    async_handlers: &mut std::collections::HashMap<String, AsyncCommandHandlerFn>,
    descriptors: &mut Vec<CommandDescriptor>,
) {
    handlers.insert("topology_edge_add".to_string(), h_edge_add as CommandHandlerFn);
    handlers.insert("topology_edge_remove".to_string(), h_edge_remove as CommandHandlerFn);
    handlers.insert("topology_edge_list".to_string(), h_edge_list as CommandHandlerFn);
    handlers.insert("topology_edge_validate".to_string(), h_edge_validate as CommandHandlerFn);

    for (lower, upper, sync_fn, async_fn) in [
        ("topology_deps", "TOPOLOGY_DEPS", h_topology_deps as CommandHandlerFn, h_topology_deps_async as AsyncCommandHandlerFn),
        ("topology_dependents", "TOPOLOGY_DEPENDENTS", h_topology_dependents as CommandHandlerFn, h_topology_dependents_async as AsyncCommandHandlerFn),
        ("topology_blast_radius", "TOPOLOGY_BLAST_RADIUS", h_topology_blast_radius as CommandHandlerFn, h_topology_blast_radius_async as AsyncCommandHandlerFn),
        ("topology_cycle_check", "TOPOLOGY_CYCLE_CHECK", h_topology_cycle_check as CommandHandlerFn, h_topology_cycle_check_async as AsyncCommandHandlerFn),
        ("topology_unmet_requires", "TOPOLOGY_UNMET_REQUIRES", h_topology_unmet_requires as CommandHandlerFn, h_topology_unmet_requires_async as AsyncCommandHandlerFn),
    ] {
        handlers.insert(lower.to_string(), sync_fn);
        handlers.insert(upper.to_string(), sync_fn);
        async_handlers.insert(lower.to_string(), async_fn);
        async_handlers.insert(upper.to_string(), async_fn);
    }

    let edge_params = json!({ "type": "object", "properties": { "from": {"type": "string"}, "to": {"type": "string"}, "metadata": {"type": "object"} }, "required": ["from", "to"] });
    descriptors.push(CommandDescriptor {
        name: "topology_edge_add", category: "topology",
        description: "Add a dependency edge from -> to in the constellation; stored only if phi(from) > phi(to) (top-level layer, then fundamentality), so a cycle is impossible",
        params_schema: edge_params.clone(),
        returns_schema: json!({ "type": "object", "properties": { "ok": {"type": "boolean"}, "from": {"type": "string"}, "to": {"type": "string"} } }),
        example: r#"{"cmd":"topology_edge_add","params":{"from":"nierto_com","to":"gCore"}}"#, async_capable: false, lane: Lane::Ordered,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_edge_remove", category: "topology",
        description: "Remove the dependency edge from -> to",
        params_schema: edge_params.clone(),
        returns_schema: json!({ "type": "object", "properties": { "ok": {"type": "boolean"} } }),
        example: r#"{"cmd":"topology_edge_remove","params":{"from":"nierto_com","to":"gCore"}}"#, async_capable: false, lane: Lane::Ordered,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_edge_list", category: "topology",
        description: "The ids an entity depends on (outgoing) or that depend on it (incoming), sorted",
        params_schema: json!({ "type": "object", "properties": { "id": {"type": "string"}, "direction": {"type": "string", "enum": ["outgoing", "incoming"]} }, "required": ["id"] }),
        returns_schema: json!({ "type": "object", "properties": { "id": {"type": "string"}, "direction": {"type": "string"}, "edges": {"type": "array", "items": {"type": "string"}} } }),
        example: r#"{"cmd":"topology_edge_list","params":{"id":"nierto_com","direction":"outgoing"}}"#, async_capable: false, lane: Lane::Ordered,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_edge_validate", category: "topology",
        description: "Dry run of topology_edge_add: the potential of both ends and whether the edge would be stored",
        params_schema: edge_params,
        returns_schema: json!({ "type": "object", "properties": { "valid": {"type": "boolean"}, "phi_from": {"type": "array"}, "phi_to": {"type": "array"}, "reason": {"type": ["string", "null"]} } }),
        example: r#"{"cmd":"topology_edge_validate","params":{"from":"gCore","to":"nierto_com"}}"#, async_capable: false, lane: Lane::Ordered,
    });

    let walk_params = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "max_depth": {"type": "integer", "minimum": 0, "maximum": 64, "default": 16},
            "kind": {"type": "string"},
            "constellation": {"type": "string"}
        },
        "required": ["id"]
    });
    let walk_returns = json!({
        "type": "object",
        "properties": {
            "ok": {"type": "boolean"},
            "root": {"type": "string"},
            "max_depth": {"type": "integer"},
            "count": {"type": "integer"},
            "direct": {"type": "array"},
            "transitive": {"type": "array"},
            "by_depth": {"type": "object"},
            "edges": {"type": "array"}
        }
    });
    descriptors.push(CommandDescriptor {
        name: "topology_deps", category: "topology",
        description: "Transitive outgoing dependency BFS over the one-topology graph (FCALL_RO GNODE_TOPO_DEPS)",
        params_schema: walk_params.clone(),
        returns_schema: walk_returns.clone(),
        example: r#"{"cmd":"topology_deps","params":{"id":"nierto_com","max_depth":4}}"#,
        async_capable: true, lane: Lane::Concurrent,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_dependents", category: "topology",
        description: "Transitive incoming reverse-dependency BFS over the one-topology graph (FCALL_RO GNODE_TOPO_DEPENDENTS)",
        params_schema: walk_params,
        returns_schema: walk_returns,
        example: r#"{"cmd":"topology_dependents","params":{"id":"gCore","max_depth":4}}"#,
        async_capable: true, lane: Lane::Concurrent,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_blast_radius", category: "topology",
        description: "Operator blast-radius analysis: reverse-dependency BFS plus node placement fan-out classifying affected services as down, degraded, or dependent (FCALL_RO GNODE_TOPO_BLAST_RADIUS)",
        params_schema: json!({
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "max_depth": {"type": "integer", "minimum": 0, "maximum": 64, "default": 16},
                "include_placements": {"type": "boolean", "default": true},
                "constellation": {"type": "string"}
            },
            "required": ["id"]
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "ok": {"type": "boolean"},
                "root": {"type": "string"},
                "root_shape": {"type": "string"},
                "direct_dependents": {"type": "array"},
                "transitive_dependents": {"type": "array"},
                "affected_placements": {"type": "array"},
                "affected_services": {"type": "array"},
                "total_impacted": {"type": "integer"},
                "by_depth": {"type": "object"}
            }
        }),
        example: r#"{"cmd":"topology_blast_radius","params":{"id":"node-alpha","max_depth":8}}"#,
        async_capable: true, lane: Lane::Concurrent,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_cycle_check", category: "topology",
        description: "Proposed-edge cycle & phi potential check (from, to) or operator whole-graph Kahn topological load order (FCALL_RO GNODE_TOPO_CYCLE_CHECK)",
        params_schema: json!({
            "type": "object",
            "properties": {
                "from": {"type": "string"},
                "to": {"type": "string"},
                "constellation": {"type": "string"}
            }
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "ok": {"type": "boolean"},
                "mode": {"type": "string", "enum": ["edge", "graph"]},
                "acyclic": {"type": "boolean"}
            }
        }),
        example: r#"{"cmd":"topology_cycle_check","params":{"from":"nierto_com","to":"gCore"}}"#,
        async_capable: true, lane: Lane::Concurrent,
    });
    descriptors.push(CommandDescriptor {
        name: "topology_unmet_requires", category: "topology",
        description: "Check edge REACH compliance (layer/peers/env/labels/active deny) and unmaterialized or missing m.depends_on declarations (FCALL_RO GNODE_TOPO_UNMET_REQUIRES)",
        params_schema: json!({
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "now_ms": {"type": "integer"},
                "constellation": {"type": "string"}
            }
        }),
        returns_schema: json!({
            "type": "object",
            "properties": {
                "ok": {"type": "boolean"},
                "scope": {"type": "string"},
                "ok_all": {"type": "boolean"},
                "edge_reach_violations": {"type": "array"},
                "missing_depends_on": {"type": "array"}
            }
        }),
        example: r#"{"cmd":"topology_unmet_requires","params":{"id":"nierto_com"}}"#,
        async_capable: true, lane: Lane::Concurrent,
    });
}

// ============================================================================
// K5: `discover_with_endpoints` picks its services with the same query; the handler enriches.
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct DiscoverIdsParams {
    #[serde(default = "default_layer")]
    pub layer: String,
    #[serde(default)]
    pub facets: BTreeMap<String, Value>,
    #[serde(default)]
    pub axes: BTreeMap<String, Value>,
    #[serde(default)]
    pub limit: usize,
    /// The legacy list of capability NAMES; refused by name (a colour is a word, not a presence).
    #[serde(default)]
    pub capabilities: Option<Value>,
}

fn plan_ids(p: &DiscoverIdsParams) -> Result<(String, Filters), String> {
    let Some(schema) = schema() else { return Err("topology schema not loaded".to_string()) };
    if p.capabilities.is_some() {
        return Err("capabilities by name are not axes: name `facets` (words) and `axes` ([lo, hi])".to_string());
    }
    plan_discover(schema, &DiscoverParams { layer: p.layer.clone(), facets: p.facets.clone(), axes: p.axes.clone(), limit: p.limit, absent: Vec::new(), capabilities: None, requirements: None })
}

pub fn discover_ids(conn: &mut redis::Connection, site_id: &str, params: &Value) -> Result<Vec<String>, String> {
    let p: DiscoverIdsParams = serde_json::from_value(params.clone()).map_err(|e| format!("Invalid parameters: {}", e))?;
    let (layer, f) = plan_ids(&p)?;
    let query = crate::horon_mesh::OneTopologyQuery::from_filters(&layer, &f, p.limit)?;
    let c = crate::constellation::for_entity(conn, site_id);
    let proj = super::horon_mesh::sync_constellation(conn, &c)?;
    let mut ids: Vec<String> = proj
        .discover_one_topology(site_id, &query)?
        .matches
        .into_iter()
        .map(|m| m.entity.id)
        .collect();
    ids.sort();
    Ok(ids)
}

pub async fn discover_ids_async(conn: &mut AsyncConnection, site_id: &str, params: &Value) -> Result<Vec<String>, String> {
    let p: DiscoverIdsParams = serde_json::from_value(params.clone()).map_err(|e| format!("Invalid parameters: {}", e))?;
    let (layer, f) = plan_ids(&p)?;
    let query = crate::horon_mesh::OneTopologyQuery::from_filters(&layer, &f, p.limit)?;
    let c = crate::constellation::for_entity_async(conn, site_id).await;
    let proj = super::horon_mesh::sync_constellation_async(conn, &c).await?;
    let mut ids: Vec<String> = proj
        .discover_one_topology(site_id, &query)?
        .matches
        .into_iter()
        .map(|m| m.entity.id)
        .collect();
    ids.sort();
    Ok(ids)
}

// ============================================================================
// K2: the components of the ecosystem catalogue register by name as shape 2.
// ============================================================================

/// `ecosystem_tools.yaml` component → `register_service` parameters by name: the tool-tier
/// capability names mapped to the component body (`domain_primary` → `domain`, `api_version` →
/// `contract_version`), `data_sensitivity` → a `requires` label, the pyramid and order axes dropped
/// (positions the index replaces), the heartbeat name from the catalogue or the known writers.
/// Legacy catalogue and profile words → the one topology's axis names (the log §3
/// renames): `domain_primary`/`domain_secondary` fold into `domain`, `api_version` is
/// `contract_version`, clearance and sensitivity become `requires` labels, and the axes
/// that left the vector are dropped. Words the schema does not know are refused later,
/// by name, when the plan is encoded.
fn words_by_name(caps: &[crate::tool_registration::CapabilityEntry]) -> (serde_json::Map<String, Value>, Vec<String>) {
    let mut axes = serde_json::Map::new();
    let mut requires: Vec<String> = Vec::new();
    let push_domain = |axes: &mut serde_json::Map<String, Value>, w: Value| {
        let e = axes.entry("domain").or_insert_with(|| json!([]));
        if let Some(a) = e.as_array_mut() {
            match w { Value::Array(ws) => a.extend(ws), v => a.push(v) }
        }
    };
    for cap in caps {
        let word: Value = match &cap.value {
            serde_yaml::Value::String(s) => json!(s),
            serde_yaml::Value::Bool(b) => json!(if *b { "yes" } else { "no" }),
            serde_yaml::Value::Number(n) => json!(n.to_string()),
            serde_yaml::Value::Sequence(seq) => json!(seq.iter().filter_map(|v| v.as_str().map(str::to_string)).collect::<Vec<_>>()),
            _ => continue,
        };
        match cap.name.as_str() {
            "domain" | "domain_primary" | "domain_secondary" => push_domain(&mut axes, word),
            "protocol" => { axes.insert("protocol".into(), if word.is_array() { word } else { json!([word]) }); }
            "api_version" => { axes.insert("contract_version".into(), word); }
            "clearance_required" | "data_sensitivity" => {
                if let Some(w) = word.as_str() {
                    if !matches!(w, "public" | "public_data" | "none" | "undefined") && !requires.iter().any(|r| r == w) { requires.push(w.to_string()); }
                }
            }
            "specialization" | "pipeline_stage" | "service_tier" | "environment" | "registration_order"
            | "pyramid_x" | "pyramid_y" | "pyramid_z" | "user_x" | "user_y" | "user_z" => {}
            other => { axes.insert(other.into(), word); }
        }
    }
    (axes, requires)
}

/// `ecosystem_tools.yaml` component → `register_service` parameters by name: shape 2,
/// environment global, the catalogue's words, its `requires` labels, `depends_on` kept in
/// the metadata as the edge list, and the heartbeat name where the writer's differs.
pub fn component_params(comp: &crate::tool_registration::ToolServiceDef) -> Value {
    let (axes, mut requires) = words_by_name(&comp.capabilities);
    for r in &comp.requires { if !requires.contains(r) { requires.push(r.clone()); } }
    let heartbeat = comp.metadata.as_ref().and_then(|m| m.heartbeat.clone()).or_else(|| match comp.id.as_str() {
        "gNode" => Some("gnode-daemon".into()), "Geodineum-COMMS" => Some("comms".into()),
        "gFlow" => Some("gflow".into()), "gSchedule" => Some("gschedule".into()), _ => None,
    });
    let mut metadata = json!({});
    if let Some(m) = &comp.metadata {
        if let Some(d) = &m.description { metadata["description"] = json!(d); }
        if let Some(a) = &m.affordances { metadata["affordances"] = json!(a); }
        if let Some(k) = &m.schema_keys { metadata["schema_keys"] = json!(k); }
    }
    if !comp.depends_on.is_empty() { metadata["depends_on"] = json!(comp.depends_on); }
    let mut p = json!({ "id": comp.id, "shape": "component", "environment": "global", "axes": axes, "metadata": metadata, "requires": requires });
    if let Some(h) = heartbeat { p["heartbeat"] = json!(h); }
    p
}

/// The manifest's `gnode:` block (SPEC-ONE-TOPOLOGY §10) → `register_service` parameters.
/// `Ok(None)` when the manifest has no block (the caller falls back to the profile).
/// The top-level `environment:` is the entity's environment unless overridden.
pub fn manifest_params(site: &str, path: &std::path::Path, environment: Option<&str>) -> crate::Result<Option<Value>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| crate::GeometricError::Other(format!("cannot read manifest {:?}: {}", path, e)))?;
    let doc: serde_yaml::Value = serde_yaml::from_str(&text)
        .map_err(|e| crate::GeometricError::Other(format!("manifest {:?} is not YAML: {}", path, e)))?;
    let Some(block) = doc.get("gnode") else { return Ok(None) };
    let block: serde_json::Value = serde_json::to_value(block)
        .map_err(|e| crate::GeometricError::Other(format!("manifest {:?} gnode block: {}", path, e)))?;
    let env = environment.map(str::to_string)
        .or_else(|| doc.get("environment").and_then(|v| v.as_str()).map(str::to_string))
        .unwrap_or_else(|| "production".to_string());
    let mut axes = block.get("axes").cloned().unwrap_or_else(|| json!({}));
    if !axes.is_object() { return Err(crate::GeometricError::Other(format!("manifest {:?}: gnode.axes must be a map", path))); }
    if let Some(f) = block.get("fundamentality") {
        axes["fundamentality"] = f.clone();
    }
    let mut p = json!({
        "id": site,
        "shape": block.get("shape").and_then(|v| v.as_str()).unwrap_or("daemon"),
        "environment": env,
        "axes": axes,
        "metadata": { "manifest": path.to_string_lossy(), "type": doc.get("profile").and_then(|v| v.as_str()).unwrap_or("service") },
    });
    for key in ["heartbeat", "holds", "requires", "peers", "capacity_weight", "constellation"] {
        if let Some(v) = block.get(key) {
            if !v.is_null() { p[key] = v.clone(); }
        }
    }
    Ok(Some(p))
}

/// A registration profile (`topology_schema.yaml` `profiles:`) → the site's declaration by
/// name: web is a site (3.1), headless an app (3.2), service / system / component a daemon
/// (3.3). The environment is a header slot, never an axis word.
pub fn profile_params(site: &str, profile: &str, axes: &BTreeMap<String, Value>, environment: Option<&str>) -> Value {
    let shape = match profile { "web" => "site", "headless" => "app", _ => "daemon" };
    json!({
        "id": site, "shape": shape, "environment": environment.unwrap_or("production"), "axes": axes,
        "metadata": { "type": profile, "description": format!("{} ({} profile)", site, profile) },
    })
}

#[cfg(test)]
mod component_tests {
    use super::*;
    use crate::tool_registration::{CapabilityEntry, ToolServiceDef};

    fn cap(n: &str, v: &str) -> CapabilityEntry { CapabilityEntry { name: n.into(), value: serde_yaml::Value::String(v.into()) } }

    #[test]
    fn a_catalogue_component_registers_by_name_as_shape_two() {
        let comp = ToolServiceDef {
            id: "Geodineum-COMMS".into(), metadata: None, site: None, depends_on: vec!["ValKey".into(), "gNode".into()], requires: vec!["credentials".into()],
            capabilities: vec![cap("protocol", "gnode_stream"), cap("native_format", "json"), cap("api_version", "v2"), cap("contract_stability", "stable"),
                cap("domain_primary", "messaging"), cap("implementation_language", "rust"), cap("build_type", "cargo_release"), cap("component_tier", "infrastructure"),
                cap("license_tier", "open_source"), cap("requires_valkey", "yes"), cap("systemd_managed", "yes"),
                cap("pyramid_x", "0.5"), cap("registration_order", "early")],
        };
        let p = component_params(&comp);
        assert_eq!(p["shape"], "component");
        assert_eq!(p["environment"], "global");
        assert_eq!(p["axes"]["domain"], json!(["messaging"]));
        assert_eq!(p["axes"]["contract_version"], "v2");
        assert_eq!(p["axes"]["protocol"], json!(["gnode_stream"]));
        assert!(p["axes"].get("pyramid_x").is_none() && p["axes"].get("registration_order").is_none() && p["axes"].get("data_sensitivity").is_none());
        assert_eq!(p["requires"], json!(["credentials"]));
        assert_eq!(p["heartbeat"], "comms", "the known writer's name");
        assert_eq!(p["metadata"]["depends_on"], json!(["ValKey", "gNode"]));
        let plan = plan_register(&TopologySchema::load(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/topology_schema.yaml")).unwrap(),
            &serde_json::from_value::<RegisterParams>(p).unwrap()).unwrap();
        assert_eq!(plan.entity.shape, "2");
        assert!(plan.labels.is_some());
    }
}

#[cfg(test)]
mod profile_tests {
    use super::*;
    use crate::tool_registration::CapabilityEntry;

    fn cap(n: &str, v: &str) -> CapabilityEntry { CapabilityEntry { name: n.into(), value: serde_yaml::Value::String(v.into()) } }

    #[test]
    fn a_web_profile_is_a_site_declared_by_name() {
        let mut axes = BTreeMap::new();
        axes.insert("protocol".to_string(), json!(["http_rest"]));
        axes.insert("domain".to_string(), json!(["presentation", "content"]));
        let p = profile_params("nierto_com", "web", &axes, Some("staging"));
        assert_eq!(p["shape"], "site");
        assert_eq!(p["environment"], "staging");
        assert_eq!(p["axes"]["protocol"], json!(["http_rest"]));
        assert_eq!(p["metadata"]["type"], "web");
        assert_eq!(profile_params("x", "headless", &axes, None)["shape"], "app");
        assert_eq!(profile_params("x", "system", &axes, None)["shape"], "daemon");
        assert_eq!(profile_params("x", "component", &axes, None)["environment"], "production");
    }

    #[test]
    fn a_catalogue_domain_list_and_requires_pass_through() {
        let comp = crate::tool_registration::ToolServiceDef {
            id: "gCore".into(), metadata: None, site: None, depends_on: vec![], requires: vec!["internal".into()],
            capabilities: vec![CapabilityEntry { name: "domain".into(), value: serde_yaml::Value::Sequence(vec!["framework".into(), "presentation".into()]) },
                cap("contract_version", "v2"), cap("protocol", "library")],
        };
        let p = component_params(&comp);
        assert_eq!(p["axes"]["domain"], json!(["framework", "presentation"]));
        assert_eq!(p["axes"]["contract_version"], "v2");
        assert_eq!(p["requires"], json!(["internal"]));
    }
}

#[cfg(test)]
mod manifest_tests {
    use super::*;

    #[test]
    fn the_gnode_block_is_the_declaration_and_its_absence_means_none() {
        let dir = std::env::temp_dir().join(format!("gnode-manifest-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let with = dir.join("with.yaml");
        std::fs::write(&with, "profile: service\nenvironment: staging\ngnode:\n  constellation: geodineum\n  shape: daemon\n  heartbeat: gflow\n  holds: [internal]\n  requires: []\n  fundamentality: 0.4\n  capacity_weight: 2\n  axes:\n    protocol: [gnode_stream]\n    domain: [workflow]\n    implementation_language: javascript\n").unwrap();
        let p = manifest_params("gflow", &with, None).unwrap().unwrap();
        assert_eq!(p["shape"], "daemon");
        assert_eq!(p["environment"], "staging");
        assert_eq!(p["heartbeat"], "gflow");
        assert_eq!(p["holds"], json!(["internal"]));
        assert_eq!(p["capacity_weight"], 2);
        assert_eq!(p["constellation"], "geodineum");
        assert_eq!(p["axes"]["fundamentality"], 0.4);
        assert_eq!(p["axes"]["domain"], json!(["workflow"]));
        assert_eq!(p["metadata"]["type"], "service");
        let p = manifest_params("gflow", &with, Some("production")).unwrap().unwrap();
        assert_eq!(p["environment"], "production", "the flag overrides the manifest");
        let without = dir.join("without.yaml");
        std::fs::write(&without, "profile: web\nenvironment: production\nservices: []\n").unwrap();
        assert!(manifest_params("x", &without, None).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
