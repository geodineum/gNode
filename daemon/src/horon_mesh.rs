//! Native `horon 0.20.1` Topology Engine & Verifiable Mesh Orchestrator.
//!
//! Projects `gNode`'s constellation topology into a local, durable, crash-safe
//! Horon `.htt` file (`topology.htt`, configured via `GNODE_HORON_DIR`) backed
//! by `g_math::fixed_point::Q64_64` deterministic fixed-point arithmetic — zero
//! floating-point drift across `x86_64`, `aarch64`, and `wasm32`.
//!
//! ValKey serves as the distributed write, relay, heartbeat, and consensus bus
//! (`GNODE_TOPO_REGISTER`, `GNODE_TOPO_PLACE`, `GNODE_TOPO_DEREGISTER`,
//! `GNODE_TOPO_HEALTH_DERIVE`, `GNODE_TOPO_ROUTE`, `GNODE_TOPO_CAN_REACH`).
//! Horon is the single deterministic geometric & capability discovery engine:
//! 1. **One-Topology Capability & Axis Discovery** (`geometric_discover`,
//!    `geometric_discover_range`, `discover_with_endpoints`, capability relay
//!    `_rt`): layer intervals, multi-valued capability facets (any-of / AND),
//!    exact Q48 ordered axis ranges across all 24 schema axes, `absent`
//!    filtering, strict tenant visibility isolation, deterministic `(layer, id)`
//!    ordering, and replayable SHA3-256 receipts.
//! 2. **Two-Stage Stratified Discovery** (`stratified_discover`): exact Stage-1
//!    categorical predicates (`region`, `tee`, `model_family`, `domain`, `shape`)
//!    followed by Stage-2 Q64.64 asymmetric shortfall SLA ranking with replayable
//!    SHA3-256 [`QueryReceipt`]s and strict tenant visibility filtering.
//! 3. **Exact Multi-Objective Pareto Frontiers** (`pareto_discover`): returns
//!    the non-dominated SLA frontier (e.g. latency vs. cost vs. VRAM) with a
//!    verifiable SHA3-256 receipt — no arbitrary scalar weights required.
//! 4. **Signed Zero-Credential Mirror Checkpoints** (`topology_checkpoint`):
//!    compacts and seals an epoch, verifies integrity via `Horon::fsck()`, and
//!    emits a C2SP-style Ed25519 [`SignedCheckpoint`] + `X-Horon-Signature` so
//!    edge/worker/inference nodes can pull local mirrors via
//!    `HoronPuller::with_ed25519_key` with zero ValKey credentials and persistent
//!    anti-rollback watermarking.
//! 5. **Speculative What-If Simulation** (`topology_what_if`): clones the live
//!    `.htt` projection into an isolated scratch file, applies hypothetical node
//!    drains, load spikes, or new placements, and returns the exact routing diff
//!    and receipts without mutating live state.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use ed25519_dalek::SigningKey;
use g_math::fixed_point::Q64_64 as FixedPoint;
use horon::{
    default_checkpoint_path, inspect_htt_state, sign_full_ed25519, sign_full_hybrid_pqc,
    AggregationNorm, AxisObjective, CheckpointEnvelope, FsckStatus, Horon, HoronConfig,
    HoronReader, MetaPredicate, ObjectiveDirection, PqSigningKeypair, PqUpgradePolicy,
    QueryReceipt, RankedCandidate, SignedCheckpoint, StratifiedQuery, StratifiedQueryResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sha3::Sha3_256;

/// Hard DoS bounds on caller-supplied stratified/Pareto queries.
const MAX_QUERY_FILTERS: usize = 64;
const MAX_QUERY_OBJECTIVES: usize = 32;
const MAX_QUERY_LIMIT: usize = 1_000;

/// Total semantic dimensions in `topology.htt` (12 reserved Horon dims + 8 SLA axes).
pub const MESH_SEMANTIC_DIMS: usize = 20;
/// First user-defined semantic dimension index in Horon (`DIM_USER_DEFINED_START`).
pub const MESH_AXIS_BASE: usize = 12;

/// Named continuous Q64.64 SLA axes stored in semantic dims `12..20`.
pub const AXIS_HEALTH: usize = 12;
pub const AXIS_LOAD: usize = 13;
pub const AXIS_LATENCY_MS: usize = 14;
pub const AXIS_VRAM_GB: usize = 15;
pub const AXIS_COST_PER_UNIT: usize = 16;
pub const AXIS_CAPACITY_WEIGHT: usize = 17;
pub const AXIS_UPTIME_PCT: usize = 18;
pub const AXIS_FUNDAMENTALITY: usize = 19;

/// Shapes private to the registering tenant (must match `one_topology` & `introspection`).
const TENANT_PRIVATE_SHAPES: [&str; 2] = ["3.1", "3.2"];

/// Resolve an axis name (or numeric string `12..=19`) to its Horon semantic dimension index.
pub fn resolve_axis_dim(name: &str) -> Result<usize, String> {
    match name.trim().to_ascii_lowercase().as_str() {
        "health" => Ok(AXIS_HEALTH),
        "load" => Ok(AXIS_LOAD),
        "latency" | "latency_ms" | "p99_latency_ms" => Ok(AXIS_LATENCY_MS),
        "vram" | "vram_gb" | "memory_gb" | "mem_gb" => Ok(AXIS_VRAM_GB),
        "cost" | "cost_per_unit" | "cost_per_1k" => Ok(AXIS_COST_PER_UNIT),
        "capacity" | "capacity_weight" | "weight" => Ok(AXIS_CAPACITY_WEIGHT),
        "uptime" | "uptime_pct" | "availability" => Ok(AXIS_UPTIME_PCT),
        "fundamentality" | "priority" => Ok(AXIS_FUNDAMENTALITY),
        other => {
            if let Ok(dim) = other.parse::<usize>() {
                if (MESH_AXIS_BASE..MESH_SEMANTIC_DIMS).contains(&dim) {
                    return Ok(dim);
                }
            }
            Err(format!(
                "unknown SLA axis {:?} (expected one of: health, load, latency_ms, vram_gb, cost_per_unit, capacity_weight, uptime_pct, fundamentality, or dim 12..19)",
                name
            ))
        }
    }
}

/// Canonical axis name for a dimension index in `12..20`.
pub fn axis_name(dim: usize) -> &'static str {
    match dim {
        AXIS_HEALTH => "health",
        AXIS_LOAD => "load",
        AXIS_LATENCY_MS => "latency_ms",
        AXIS_VRAM_GB => "vram_gb",
        AXIS_COST_PER_UNIT => "cost_per_unit",
        AXIS_CAPACITY_WEIGHT => "capacity_weight",
        AXIS_UPTIME_PCT => "uptime_pct",
        AXIS_FUNDAMENTALITY => "fundamentality",
        _ => "custom",
    }
}

/// Default asymmetric direction for a named SLA axis when omitted by callers.
pub fn default_axis_direction(dim: usize) -> ObjectiveDirection {
    match dim {
        AXIS_HEALTH | AXIS_VRAM_GB | AXIS_CAPACITY_WEIGHT | AXIS_UPTIME_PCT => {
            ObjectiveDirection::AtLeast
        }
        AXIS_LOAD | AXIS_LATENCY_MS | AXIS_COST_PER_UNIT | AXIS_FUNDAMENTALITY => {
            ObjectiveDirection::AtMost
        }
        _ => ObjectiveDirection::AtMost,
    }
}

/// Parse a JSON number or decimal string deterministically into `Q64_64` fixed point.
///
/// Exact integer and decimal strings (`"80"`, `"0.02"`, `"99.95"`) are parsed via
/// integer arithmetic without IEEE-754 rounding drift.
pub fn parse_fixed_point(v: &Value) -> Result<FixedPoint, String> {
    let text = match v {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => return Err(format!("expected numeric or decimal string, got {}", v)),
    };
    parse_fixed_point_str(&text)
}

/// Exact decimal string -> `Q64_64` fixed-point parser (zero float instructions).
pub fn parse_fixed_point_str(raw: &str) -> Result<FixedPoint, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("empty fixed-point number".to_string());
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(format!("invalid fixed-point number {:?}", raw));
    }
    let int_val: i128 = if int_part.is_empty() {
        0
    } else {
        int_part
            .parse::<i128>()
            .map_err(|_| format!("invalid integer part in {:?}", raw))?
    };
    // Convert decimal fractional digits directly to Q64.64 fractional bits (0..2^64).
    let mut frac_q64: u128 = 0;
    if !frac_part.is_empty() {
        if !frac_part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid fractional part in {:?}", raw));
        }
        let capped = &frac_part[..frac_part.len().min(18)];
        let numerator: u128 = capped
            .parse::<u128>()
            .map_err(|_| format!("invalid fractional digits in {:?}", raw))?;
        let denom: u128 = 10u128.pow(capped.len() as u32);
        // Multiply by 2^64 via exact big-step division: ((num << 64) + denom/2) / denom
        // Split 64 bits into two 32-bit shifts so u128 never overflows (denom <= 10^18 < 2^60).
        let q_hi = (numerator << 32) / denom;
        let rem_hi = (numerator << 32) % denom;
        let q_lo = ((rem_hi << 32) + (denom / 2)) / denom;
        frac_q64 = (q_hi << 32) + q_lo;
    }

    let mag: i128 = int_val
        .checked_shl(64)
        .and_then(|v| v.checked_add(frac_q64 as i128))
        .ok_or_else(|| format!("fixed-point overflow for {:?}", raw))?;
    let signed = if neg {
        mag.checked_neg()
            .ok_or_else(|| format!("fixed-point negation overflow for {:?}", raw))?
    } else {
        mag
    };
    Ok(FixedPoint::from_raw(signed))
}

/// Format a `Q64_64` value canonically as a deterministic decimal string (6 fractional digits).
pub fn format_fixed_point(fp: FixedPoint) -> String {
    let raw = fp.raw();
    let neg = raw < 0;
    let abs: u128 = raw.unsigned_abs();
    let int_part = abs >> 64;
    let frac_bits = abs & 0xFFFF_FFFF_FFFF_FFFF;
    let micro = ((frac_bits * 1_000_000) + (1u128 << 63)) >> 64;
    let (int_adj, micro_adj) = if micro >= 1_000_000 {
        (int_part + 1, micro - 1_000_000)
    } else {
        (int_part, micro)
    };
    let sign = if neg && (int_adj > 0 || micro_adj > 0) {
        "-"
    } else {
        ""
    };
    if micro_adj == 0 {
        format!("{}{}", sign, int_adj)
    } else {
        let s = format!("{:06}", micro_adj);
        let trimmed = s.trim_end_matches('0');
        format!("{}{}.{}", sign, int_adj, trimmed)
    }
}

/// Entity representation projected into `topology.htt`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshEntity {
    pub id: String,
    #[serde(default = "default_shape")]
    pub shape: String,
    #[serde(default = "default_env")]
    pub environment: String,
    /// Categorical metadata (region, tee, model_family, domain, protocol, owner, etc.).
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    /// Continuous Q64.64 SLA axes keyed by canonical axis name (e.g. `"health"`, `"load"`, `"vram_gb"`).
    #[serde(default)]
    pub axes: BTreeMap<String, Value>,
    /// Optional parent entity ID (for `4.2` placements).
    #[serde(default)]
    pub of: Option<String>,
    /// Optional host node ID (for placements).
    #[serde(default)]
    pub on: Option<String>,
    /// Exact one-topology layer code (`ly`, Q0.48 integer).
    #[serde(default)]
    pub layer_code: Option<u64>,
    /// Monotonic registration order (`ro`) allocated once by ValKey.
    #[serde(default)]
    pub registered_order: Option<u64>,
    /// Multi-valued capability colours (`c`: facet_name -> declared words).
    #[serde(default)]
    pub colours: BTreeMap<String, Vec<String>>,
    /// Exact Q0.48 integer scores for all declared/derived ordered axes (`q`).
    #[serde(default)]
    pub ordered_scores: BTreeMap<String, u64>,
    /// Full structured metadata JSON (`m`), preserving arrays/objects for wire parity.
    #[serde(default = "default_json_object")]
    pub raw_metadata: Value,
    /// Derived display health (`pd[17]`), if present.
    #[serde(default)]
    pub health_display: Option<f64>,
    /// Derived display load (`pd[16]`), if present.
    #[serde(default)]
    pub load_display: Option<f64>,
    /// Authoritative ValKey JSON entity record, retained for exact internal parity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_record: Option<Value>,
}

fn default_shape() -> String {
    "3.3".to_string()
}

fn default_env() -> String {
    "production".to_string()
}

impl Default for MeshEntity {
    fn default() -> Self {
        Self {
            id: String::new(),
            shape: default_shape(),
            environment: default_env(),
            metadata: BTreeMap::new(),
            axes: BTreeMap::new(),
            of: None,
            on: None,
            layer_code: None,
            registered_order: None,
            colours: BTreeMap::new(),
            ordered_scores: BTreeMap::new(),
            raw_metadata: default_json_object(),
            health_display: None,
            load_display: None,
            raw_record: None,
        }
    }
}

fn default_json_object() -> Value {
    json!({})
}

impl MeshEntity {
    /// Parse a ValKey one-topology entity JSON record (`{sh, env, c, m, pd, w, of, on, hb, hbe}`)
    /// into a `MeshEntity` suitable for Horon projection.
    pub fn from_valkey_record(
        id: &str,
        record: &Value,
        parent_shape: Option<&str>,
    ) -> Self {
        let shape = record
            .get("sh")
            .and_then(Value::as_str)
            .unwrap_or("3.3")
            .to_string();
        let environment = record
            .get("env")
            .and_then(Value::as_str)
            .unwrap_or("production")
            .to_string();
        let of = record.get("of").and_then(Value::as_str).map(str::to_string);
        let on = record.get("on").and_then(Value::as_str).map(str::to_string);

        let mut metadata = BTreeMap::new();
        metadata.insert("id".to_string(), id.to_string());
        metadata.insert("shape".to_string(), shape.clone());
        metadata.insert("environment".to_string(), environment.clone());
        if let Some(ref of_id) = of {
            metadata.insert("of".to_string(), of_id.clone());
        }
        if let Some(ref on_node) = on {
            metadata.insert("on".to_string(), on_node.clone());
        }

        // Determine tenant visibility mirroring `one_topology` & `introspection`.
        let private_owner = if TENANT_PRIVATE_SHAPES.contains(&shape.as_str()) {
            Some(id.to_string())
        } else if shape == "4.2" {
            if let Some(ref of_id) = of {
                if parent_shape.is_some_and(|ps| TENANT_PRIVATE_SHAPES.contains(&ps))
                    || (record.get("hb").and_then(Value::as_str) == Some("gnode-daemon")
                        && record.get("hbe").and_then(Value::as_str) == Some("all"))
                {
                    Some(of_id.clone())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        match private_owner {
            Some(owner) => {
                metadata.insert("owner".to_string(), owner.clone());
                metadata.insert("visibility".to_string(), format!("tenant:{}", owner));
            }
            None => {
                metadata.insert("owner".to_string(), "operator".to_string());
                metadata.insert("visibility".to_string(), "public".to_string());
            }
        }

        // Flatten string/bool/number metadata fields from `m` and `c` (colour words).
        if let Some(m) = record.get("m").and_then(Value::as_object) {
            for (k, v) in m {
                if matches!(k.as_str(), "id" | "shape" | "environment" | "owner" | "visibility") {
                    continue;
                }
                match v {
                    Value::String(s) => {
                        metadata.insert(k.clone(), s.clone());
                    }
                    Value::Bool(b) => {
                        metadata.insert(k.clone(), b.to_string());
                    }
                    Value::Number(n) => {
                        metadata.insert(k.clone(), n.to_string());
                    }
                    _ => {}
                }
            }
        }
        if let Some(c) = record.get("c").and_then(Value::as_object) {
            for (k, v) in c {
                if matches!(k.as_str(), "id" | "shape" | "environment" | "owner" | "visibility") {
                    continue;
                }
                match v {
                    Value::String(s) => {
                        metadata.entry(k.clone()).or_insert_with(|| s.clone());
                    }
                    Value::Array(arr) => {
                        let words: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
                        if !words.is_empty() {
                            metadata
                                .entry(k.clone())
                                .or_insert_with(|| words.join(","));
                            // Also store first word under `<k>_primary` and individual flags `<k>:<word>=true`
                            for w in &words {
                                metadata.insert(format!("{}:{}", k, w), "true".to_string());
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        // Extract continuous SLA axes from `pd` (derived slots) and optional `m`/`q` numeric fields.
        let mut axes = BTreeMap::new();
        if let Some(pd) = record.get("pd").and_then(Value::as_array) {
            if let Some(load) = pd.get(16).and_then(Value::as_f64) {
                axes.insert("load".to_string(), json!(load));
            }
            if let Some(health) = pd.get(17).and_then(Value::as_f64) {
                axes.insert("health".to_string(), json!(health));
            }
        }
        if let Some(w) = record.get("w") {
            if w.is_number() || w.is_string() {
                axes.insert("capacity_weight".to_string(), w.clone());
            }
        }
        // Optional SLA telemetry published in `m` or `q` (ordered axes).
        for container_key in ["q", "m"] {
            if let Some(obj) = record.get(container_key).and_then(Value::as_object) {
                for axis_key in [
                    "health",
                    "load",
                    "latency_ms",
                    "vram_gb",
                    "cost_per_unit",
                    "capacity_weight",
                    "uptime_pct",
                    "fundamentality",
                ] {
                    if let Some(v) = obj.get(axis_key) {
                        if v.is_number() || v.is_string() {
                            axes.entry(axis_key.to_string()).or_insert_with(|| v.clone());
                        }
                    }
                }
            }
        }

        let layer_code = record
            .get("ly")
            .and_then(Value::as_u64)
            .or_else(|| {
                record
                    .get("q")
                    .and_then(|q| q.get("layer"))
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<u64>().ok())
            })
            .or_else(|| crate::topology_schema::layer_code(&shape).ok());

        let registered_order = record.get("ro").and_then(Value::as_u64);

        let mut colours: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if let Some(c) = record.get("c").and_then(Value::as_object) {
            for (k, v) in c {
                let words: Vec<String> = match v {
                    Value::String(s) => vec![s.clone()],
                    Value::Array(arr) => arr
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect(),
                    _ => Vec::new(),
                };
                if !words.is_empty() {
                    colours.insert(k.clone(), words);
                }
            }
        }

        let mut ordered_scores: BTreeMap<String, u64> = BTreeMap::new();
        if let Some(q) = record.get("q").and_then(Value::as_object) {
            for (k, v) in q {
                let parsed_score = v
                    .as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()));
                if let Some(s) = parsed_score {
                    ordered_scores.insert(k.clone(), s);
                }
            }
        }
        if let Some(ly) = layer_code {
            ordered_scores.entry("layer".to_string()).or_insert(ly);
        }

        let raw_metadata = record
            .get("m")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));

        let pd = record.get("pd").and_then(Value::as_array);
        let load_display = pd.and_then(|a| a.get(16)).and_then(Value::as_f64);
        let health_display = pd.and_then(|a| a.get(17)).and_then(Value::as_f64);

        Self {
            id: id.to_string(),
            shape,
            environment,
            metadata,
            axes,
            of,
            on,
            layer_code,
            registered_order,
            colours,
            ordered_scores,
            raw_metadata,
            health_display,
            load_display,
            raw_record: Some(record.clone()),
        }
    }

    /// Effective one-topology layer code (`ly`), derived from `shape` when unset.
    pub fn effective_layer_code(&self) -> u64 {
        self.layer_code
            .or_else(|| self.ordered_scores.get("layer").copied())
            .or_else(|| crate::topology_schema::layer_code(&self.shape).ok())
            .unwrap_or(0)
    }

    /// Structured colour map (`{facet: [words...]}`) for `geometric_discover` wire parity.
    pub fn colour_json(&self) -> Value {
        if let Some(c) = self.raw_record.as_ref().and_then(|r| r.get("c")) {
            if c.is_object() {
                return c.clone();
            }
        }
        if !self.colours.is_empty() {
            return serde_json::to_value(&self.colours).unwrap_or_else(|_| json!({}));
        }
        json!({})
    }

    /// Structured metadata object for `geometric_discover` wire parity.
    pub fn metadata_json(&self) -> Value {
        if let Some(m) = self.raw_record.as_ref().and_then(|r| r.get("m")) {
            if m.is_object() {
                return m.clone();
            }
        }
        if self.raw_metadata.is_object()
            && !self
                .raw_metadata
                .as_object()
                .map(|o| o.is_empty())
                .unwrap_or(true)
        {
            return self.raw_metadata.clone();
        }
        let mut obj = serde_json::Map::new();
        for (k, v) in &self.metadata {
            if matches!(
                k.as_str(),
                "id" | "shape" | "environment" | "owner" | "visibility" | "of" | "on"
            ) || k.contains(':')
            {
                continue;
            }
            obj.insert(k.clone(), json!(v));
        }
        Value::Object(obj)
    }

    /// Exact ValKey-compatible record JSON (`{id, sh, env, ly, ro, c, q, m, pd, ...}`).
    pub fn to_record_json(&self) -> Value {
        if let Some(ref rec) = self.raw_record {
            return rec.clone();
        }
        let mut q = serde_json::Map::new();
        for (k, v) in &self.ordered_scores {
            q.insert(k.clone(), json!(v.to_string()));
        }
        let mut pd = vec![Value::from(0.0); 24];
        if let Some(l) = self.load_display {
            pd[16] = json!(l);
        }
        if let Some(h) = self.health_display {
            pd[17] = json!(h);
        }
        let mut rec = json!({
            "id": self.id,
            "sh": self.shape,
            "env": self.environment,
            "ly": self.effective_layer_code(),
            "ro": self.registered_order.unwrap_or(0),
            "c": self.colour_json(),
            "q": Value::Object(q),
            "m": self.metadata_json(),
            "pd": pd,
        });
        if let Some(ref of_id) = self.of {
            rec["of"] = json!(of_id);
        }
        if let Some(ref on_node) = self.on {
            rec["on"] = json!(on_node);
        }
        rec
    }

    /// Tenant visibility tag (`"public"` or `"tenant:<owner>"`).
    pub fn visibility(&self) -> String {
        if let Some(vis) = self.metadata.get("visibility") {
            return vis.clone();
        }
        if TENANT_PRIVATE_SHAPES.contains(&self.shape.as_str()) {
            format!("tenant:{}", self.id)
        } else {
            "public".to_string()
        }
    }

    /// True if `caller_site_id` is permitted to see this entity.
    pub fn visible_to(&self, caller_site_id: &str) -> bool {
        if is_operator_caller(caller_site_id) {
            return true;
        }
        let vis = self.visibility();
        vis == "public" || vis == format!("tenant:{}", caller_site_id)
    }

    /// True if this entity declares `facet` with any word in `want_words`.
    pub fn matches_facet(&self, facet: &str, want_words: &[String]) -> bool {
        if want_words.is_empty() {
            return false;
        }
        if let Some(words) = self.colours.get(facet) {
            return want_words.iter().any(|w| words.iter().any(|ew| ew == w));
        }
        // Fallback for standalone/synthetic MeshEntities populated only via `metadata`.
        for w in want_words {
            if self
                .metadata
                .get(&format!("{}:{}", facet, w))
                .is_some_and(|v| v == "true")
            {
                return true;
            }
        }
        if let Some(raw) = self.metadata.get(facet) {
            return raw
                .split(',')
                .any(|tok| want_words.iter().any(|w| w == tok));
        }
        false
    }

    /// True if this entity declares `axis_or_colour` on any ordered axis or colour facet.
    pub fn declares_axis_or_colour(&self, name: &str) -> bool {
        self.ordered_scores.contains_key(name) || self.colours.contains_key(name)
    }

    /// Encode the 20-dim Horon semantic coordinate buffer (dims `0..12` = 0, dims `12..20` = Q64.64 LE).
    ///
    /// Note: Horon treats all-zero semantic buffers as "unset"; if every SLA axis
    /// is zero, we set `health` to a minimal epsilon or `1` only when unset — here
    /// we default `capacity_weight` to `1` when all 8 axes are zero so every entity
    /// is addressable in Stage-2 continuous scoring.
    pub fn encode_semantic_coords(&self) -> Result<Vec<u8>, String> {
        let mut vals = [FixedPoint::from_int(0); MESH_SEMANTIC_DIMS];
        // Sensible defaults for unspecified axes so entities have well-defined coordinates.
        vals[AXIS_HEALTH] = FixedPoint::from_int(1);
        vals[AXIS_CAPACITY_WEIGHT] = FixedPoint::from_int(1);
        vals[AXIS_UPTIME_PCT] = FixedPoint::from_int(100);

        for (name, val) in &self.axes {
            let dim = resolve_axis_dim(name)?;
            vals[dim] = parse_fixed_point(val)?;
        }

        let mut buf = Vec::with_capacity(MESH_SEMANTIC_DIMS * 16);
        for fp in &vals {
            buf.extend_from_slice(&fp.raw().to_le_bytes());
        }
        if buf.iter().all(|&b| b == 0) {
            // Preserve Horon's non-zero semantic placement invariant.
            let one = FixedPoint::from_int(1).raw().to_le_bytes();
            let off = AXIS_CAPACITY_WEIGHT * 16;
            buf[off..off + 16].copy_from_slice(&one);
        }
        Ok(buf)
    }

    /// Canonical Horon key path for this entity.
    pub fn horon_key(id: &str) -> String {
        format!("/entities/{}", id)
    }
}

/// JSON specification for a Stage-1 metadata predicate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterSpec {
    pub key: String,
    #[serde(default = "default_filter_op")]
    pub op: String,
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub values: Vec<String>,
}

fn default_filter_op() -> String {
    "eq".to_string()
}

impl FilterSpec {
    pub fn to_meta_predicate(&self) -> Result<MetaPredicate, String> {
        match self.op.trim().to_ascii_lowercase().as_str() {
            "eq" | "==" | "=" => {
                let v = self
                    .value
                    .clone()
                    .ok_or_else(|| format!("filter '{}' op='eq' requires 'value'", self.key))?;
                Ok(MetaPredicate::eq(&self.key, v))
            }
            "not_eq" | "neq" | "!=" => {
                let v = self
                    .value
                    .clone()
                    .ok_or_else(|| format!("filter '{}' op='not_eq' requires 'value'", self.key))?;
                Ok(MetaPredicate::not_eq(&self.key, v))
            }
            "in" | "one_of" => {
                if self.values.is_empty() {
                    return Err(format!(
                        "filter '{}' op='in' requires non-empty 'values'",
                        self.key
                    ));
                }
                Ok(MetaPredicate::one_of(&self.key, self.values.clone()))
            }
            "prefix" => {
                let v = self
                    .value
                    .clone()
                    .ok_or_else(|| format!("filter '{}' op='prefix' requires 'value'", self.key))?;
                Ok(MetaPredicate::prefix(&self.key, v))
            }
            "present" | "exists" => Ok(MetaPredicate::present(&self.key)),
            other => Err(format!(
                "unsupported filter op {:?} (expected eq, not_eq, in, prefix, present)",
                other
            )),
        }
    }
}

/// JSON specification for a Stage-2 continuous Q64.64 SLA objective.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectiveSpec {
    pub axis: String,
    #[serde(default)]
    pub direction: Option<String>,
    pub target: Value,
    #[serde(default)]
    pub weight: Option<Value>,
    #[serde(default)]
    pub hard_cap: Option<Value>,
}

impl ObjectiveSpec {
    pub fn to_axis_objective(&self) -> Result<AxisObjective, String> {
        let dim = resolve_axis_dim(&self.axis)?;
        let direction = match self.direction.as_deref() {
            Some(d) => match d.trim().to_ascii_lowercase().as_str() {
                "at_least" | "min" | ">=" => ObjectiveDirection::AtLeast,
                "at_most" | "max" | "<=" => ObjectiveDirection::AtMost,
                "exact" | "==" | "=" => ObjectiveDirection::Exact,
                other => {
                    return Err(format!(
                        "invalid objective direction {:?} (expected at_least, at_most, exact)",
                        other
                    ))
                }
            },
            None => default_axis_direction(dim),
        };
        let target = parse_fixed_point(&self.target)?;
        let weight = match &self.weight {
            Some(w) => parse_fixed_point(w)?,
            None => FixedPoint::from_int(1),
        };
        let mut obj = match direction {
            ObjectiveDirection::AtLeast => AxisObjective::at_least(dim, target, weight),
            ObjectiveDirection::AtMost => AxisObjective::at_most(dim, target, weight),
            ObjectiveDirection::Exact => AxisObjective::exact(dim, target, weight),
        };
        if let Some(cap) = &self.hard_cap {
            obj = obj.with_hard_cap(parse_fixed_point(cap)?);
        }
        Ok(obj)
    }
}

/// JSON query request shared by `stratified_discover`, `pareto_discover`, and `topology_what_if`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshQueryParams {
    #[serde(default)]
    pub shape: Option<String>,
    #[serde(default)]
    pub environment: Option<String>,
    #[serde(default)]
    pub filters: Vec<FilterSpec>,
    #[serde(default)]
    pub objectives: Vec<ObjectiveSpec>,
    #[serde(default)]
    pub norm: Option<String>,
    #[serde(default = "default_true")]
    pub prefer_headroom: bool,
    #[serde(default)]
    pub limit: Option<usize>,
    /// Optional caller-supplied entities for standalone/stateless simulation or testing.
    #[serde(default)]
    pub entities: Option<Vec<MeshEntity>>,
}

impl Default for MeshQueryParams {
    fn default() -> Self {
        Self {
            shape: None,
            environment: None,
            filters: Vec::new(),
            objectives: Vec::new(),
            norm: None,
            prefer_headroom: true,
            limit: None,
            entities: None,
        }
    }
}

fn default_true() -> bool {
    true
}

impl MeshQueryParams {
    pub fn build_query(&self) -> Result<StratifiedQuery, String> {
        if self.filters.len() > MAX_QUERY_FILTERS {
            return Err(format!(
                "query filter count {} exceeds maximum {}",
                self.filters.len(),
                MAX_QUERY_FILTERS
            ));
        }
        if self.objectives.len() > MAX_QUERY_OBJECTIVES {
            return Err(format!(
                "query objective count {} exceeds maximum {}",
                self.objectives.len(),
                MAX_QUERY_OBJECTIVES
            ));
        }
        let mut q = StratifiedQuery::new().prefix("/entities");
        if let Some(ref sh) = self.shape {
            if !sh.is_empty() {
                q = q.filter(MetaPredicate::eq("shape", sh));
            }
        }
        if let Some(ref env) = self.environment {
            if !env.is_empty() {
                q = q.filter(MetaPredicate::eq("environment", env));
            }
        }
        for f in &self.filters {
            q = q.filter(f.to_meta_predicate()?);
        }
        for obj in &self.objectives {
            q = q.objective(obj.to_axis_objective()?);
        }
        if let Some(ref norm) = self.norm {
            q.norm = match norm.trim().to_ascii_lowercase().as_str() {
                "l1" | "sum" => AggregationNorm::L1,
                "l2" | "euclidean" => AggregationNorm::L2,
                "chebyshev" | "linf" | "max" => AggregationNorm::Chebyshev,
                other => {
                    return Err(format!(
                        "unknown aggregation norm {:?} (expected l1, l2, chebyshev)",
                        other
                    ))
                }
            };
        }
        q.prefer_headroom = self.prefer_headroom;
        q.limit = self.limit.map(|l| l.min(MAX_QUERY_LIMIT));
        Ok(q)
    }
}

/// Hypothetical mutation applied inside `topology_what_if` (isolated scratch clone only).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WhatIfMutation {
    /// Drain an entity (sets `health=0.25`, `load=1.0`, `meta["lifecycle"]="draining"`).
    Drain { entity_id: String },
    /// Remove an entity completely from the simulated topology.
    Remove { entity_id: String },
    /// Update one or more continuous Q64.64 SLA axes on an entity.
    SetAxes {
        entity_id: String,
        axes: BTreeMap<String, Value>,
    },
    /// Update one or more categorical metadata fields on an entity.
    SetMeta {
        entity_id: String,
        meta: BTreeMap<String, String>,
    },
    /// Insert or replace an entire entity in the simulated topology.
    Upsert { entity: MeshEntity },
}

/// One-topology capability & axis discovery query executed directly by Horon.
///
/// Mirrors the full `one_topology` contract (layer interval, multi-valued capability
/// facets with any-of per facet and AND across facets, closed Q0.48 ranges on any
/// schema ordered axis, `absent` exclusion, strict tenant isolation, deterministic
/// `(layer_code, id)` ordering, `limit`, and a replayable SHA3-256 receipt).
#[derive(Debug, Clone)]
pub struct OneTopologyQuery {
    pub layer: String,
    pub layer_lo: u64,
    pub layer_hi: u64,
    pub facets: BTreeMap<String, Vec<String>>,
    pub axes: BTreeMap<String, (u64, u64)>,
    pub absent: Vec<String>,
    pub limit: usize,
}

impl OneTopologyQuery {
    /// Build a `OneTopologyQuery` from a layer key and `constellation::Filters`.
    pub fn from_filters(
        layer: &str,
        filters: &crate::constellation::Filters,
        limit: usize,
    ) -> Result<Self, String> {
        let (layer_lo, layer_hi) = crate::topology_schema::layer_interval(layer)?;
        let mut axes = BTreeMap::new();
        for (axis, [lo_s, hi_s]) in &filters.axes {
            let lo = lo_s
                .parse::<u64>()
                .map_err(|_| format!("invalid lower bound {:?} for axis {}", lo_s, axis))?;
            let hi = hi_s
                .parse::<u64>()
                .map_err(|_| format!("invalid upper bound {:?} for axis {}", hi_s, axis))?;
            axes.insert(axis.clone(), (lo, hi));
        }
        Ok(Self {
            layer: layer.to_string(),
            layer_lo,
            layer_hi,
            facets: filters.facets.clone(),
            axes,
            absent: filters.absent.clone(),
            limit,
        })
    }
}

/// One matched entity from [`HoronTopologyProjection::discover_one_topology`].
#[derive(Debug, Clone)]
pub struct OneTopologyMatch {
    pub entity: MeshEntity,
    pub record: Value,
}

/// Result of [`HoronTopologyProjection::discover_one_topology`] with deterministic receipt.
#[derive(Debug, Clone)]
pub struct OneTopologyDiscoveryResult {
    pub matches: Vec<OneTopologyMatch>,
    pub receipt: Value,
}

/// O(1) ValKey constellation watermark read via a single `HMGET {tk}:meta gen ec ro`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SyncWatermark {
    gen: u64,
    ec: u64,
    ro: u64,
}

/// Result of exporting a signed C2SP-style topology checkpoint (Ed25519 + hybrid ML-DSA-65 PQ).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyCheckpointBundle {
    pub origin: String,
    pub epoch: u64,
    pub next_seq: u32,
    pub file_bytes: u64,
    pub sha256: String,
    pub public_key_hex: String,
    pub x_horon_signature: String,
    pub note: String,
    pub fsck_status: String,
    pub path: String,
    /// Post-quantum hybrid signature algorithm (`hybrid-ed25519-mldsa65`).
    #[serde(default)]
    pub pq_alg: String,
    /// Hybrid public key (`ed25519_pk[32] || mldsa65_pk[1952]`, hex).
    #[serde(default)]
    pub pq_public_key_hex: String,
    /// Hybrid signature over `note` + `sha256` (`ed25519_sig[64] || mldsa65_sig[3309]`, hex).
    #[serde(default)]
    pub pq_signature_hex: String,
    /// Canonical Geodineum PQC verifying key (`gsp1:<base64(1984B)>`) matching `horon 0.21` / `geomesh-pq`.
    #[serde(default)]
    pub pq_public_key_gsp1: String,
    /// Canonical `horon-checkpoint-v2` C2SP signed note (`hybrid-pqc=gsg1:...` + `sha3_256`).
    #[serde(default)]
    pub checkpoint_v2_note: String,
}

impl TopologyCheckpointBundle {
    /// Canonical transcript covered by the hybrid Ed25519 + ML-DSA-65 checkpoint signature.
    pub fn pq_transcript(&self) -> Vec<u8> {
        format!(
            "gnode-checkpoint-pq-v1\norigin={}\nepoch={}\nnext_seq={}\nfile_bytes={}\nsha256={}\nnote={}",
            self.origin, self.epoch, self.next_seq, self.file_bytes, self.sha256, self.note
        )
        .into_bytes()
    }

    /// Verify the post-quantum hybrid Ed25519 + ML-DSA-65 checkpoint signature.
    pub fn verify_pq(&self) -> bool {
        if self.pq_alg != crate::pq_crypto::ALG_HYBRID_ED25519_MLDSA65 {
            return false;
        }
        let Ok(pk) = hex::decode(&self.pq_public_key_hex) else {
            return false;
        };
        let Ok(sig) = hex::decode(&self.pq_signature_hex) else {
            return false;
        };
        crate::pq_crypto::hybrid_verify(&pk, &self.pq_transcript(), &sig)
    }
}

/// Persistent, crash-safe Horon `.htt` projection of `gNode`'s constellation topology.
pub struct HoronTopologyProjection {
    path: PathBuf,
    origin: String,
    horon: Mutex<Horon>,
    entity_cache: Mutex<BTreeMap<String, MeshEntity>>,
    last_valkey_watermark: Mutex<Option<SyncWatermark>>,
    last_valkey_digest: Mutex<Option<[u8; 32]>>,
    signing_seed: [u8; 32],
}

impl HoronTopologyProjection {
    /// Open or create a Horon topology projection at `path` with the given Ed25519
    /// checkpoint signing seed (32 bytes).
    ///
    /// If `path` already exists on disk (persistent `GNODE_HORON_DIR`), hydrates the
    /// in-memory entity mirror directly from the durable `.htt` cartridge.
    pub fn open(
        path: impl AsRef<Path>,
        origin: impl Into<String>,
        signing_seed: [u8; 32],
    ) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("failed to create topology dir {:?}: {}", parent, e))?;
            }
        }
        let origin = origin.into();
        let pq_kp = PqSigningKeypair::derive_from_ed25519(signing_seed, b"horon-checkpoint-mldsa65");
        if path.exists() && std::fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false) {
            let cp_path = default_checkpoint_path(&path);
            let needs_legacy_cp_upgrade = cp_path.exists()
                && std::fs::read_to_string(&cp_path)
                    .ok()
                    .and_then(|t| CheckpointEnvelope::parse(&t).ok())
                    .map(|env| !env.is_post_quantum())
                    .unwrap_or(false);
            let needs_v1_format_upgrade = inspect_htt_state(&path)
                .map(|st| st.format_version < horon::format::VERSION)
                .unwrap_or(false);
            if needs_legacy_cp_upgrade || needs_v1_format_upgrade {
                let ed_pk = SigningKey::from_bytes(&signing_seed).verifying_key().to_bytes();
                let policy = PqUpgradePolicy::new(&origin, pq_kp.clone())
                    .with_legacy_ed25519_pubkey(ed_pk);
                let _ = Horon::upgrade_to_pq(&path, &policy);
            }
        }
        let cfg = HoronConfig {
            semantic_dims: MESH_SEMANTIC_DIMS as u8,
            auto_compact_threshold: 0,
            wal_batch_size: 4096,
            ..HoronConfig::default()
        };
        let horon = Horon::open_with_config(&path, cfg)
            .map_err(|e| format!("failed to open Horon topology {:?}: {}", path, e))?;

        let mut cache = BTreeMap::new();
        if let Ok(keys) = horon.list("/entities") {
            for key in keys {
                if horon.is_auto_directory(&key) {
                    continue;
                }
                if let Ok(bytes) = horon.get(&key) {
                    if let Ok(entity) = serde_json::from_slice::<MeshEntity>(&bytes) {
                        cache.insert(entity.id.clone(), entity);
                    }
                }
            }
        }

        Ok(Self {
            path,
            origin,
            horon: Mutex::new(horon),
            entity_cache: Mutex::new(cache),
            last_valkey_watermark: Mutex::new(None),
            last_valkey_digest: Mutex::new(None),
            signing_seed,
        })
    }

    /// Return the path to the backing `.htt` file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of entities currently projected in `topology.htt`.
    pub fn entity_count(&self) -> usize {
        self.entity_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// Last ValKey generation watermark confirmed synced, if any.
    pub fn last_synced_gen(&self) -> Option<u64> {
        self.last_valkey_watermark
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|w| w.gen)
    }

    /// Force the next read to reconcile against ValKey.
    pub fn invalidate_sync_cache(&self) {
        *self
            .last_valkey_watermark
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *self
            .last_valkey_digest
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Return the 32-byte Ed25519 verifying key corresponding to `signing_seed`.
    pub fn public_key_bytes(&self) -> [u8; 32] {
        SigningKey::from_bytes(&self.signing_seed)
            .verifying_key()
            .to_bytes()
    }

    /// Upsert a single entity into `topology.htt` and its in-memory mirror.
    pub fn upsert_entity(&self, entity: &MeshEntity) -> Result<(), String> {
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        upsert_entity_into(&guard, entity)?;
        let _ = guard.flush();
        drop(guard);
        self.entity_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(entity.id.clone(), entity.clone());
        Ok(())
    }

    /// Remove an entity (and any child placements whose `of == id`) from `topology.htt`.
    pub fn remove_entity(&self, entity_id: &str) -> Result<usize, String> {
        let mut to_remove = vec![entity_id.to_string()];
        {
            let cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
            for (id, e) in cache.iter() {
                if e.of.as_deref() == Some(entity_id) && id != entity_id {
                    to_remove.push(id.clone());
                }
            }
        }
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        for id in &to_remove {
            let _ = guard.remove(&MeshEntity::horon_key(id));
        }
        let _ = guard.flush();
        drop(guard);
        let mut cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut removed = 0usize;
        for id in &to_remove {
            if cache.remove(id).is_some() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Synchronize the `.htt` projection to match `entities` exactly (upserting current
    /// entities and removing stale ones that no longer exist in the constellation).
    pub fn sync_entities(&self, entities: &[MeshEntity]) -> Result<usize, String> {
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let live_keys: HashSet<String> = entities
            .iter()
            .map(|e| MeshEntity::horon_key(&e.id))
            .collect();

        // Remove stale entities under `/entities/`.
        let existing = guard
            .list("/entities")
            .map_err(|e| format!("horon list failed: {}", e))?;
        for k in existing {
            if !live_keys.contains(&k) {
                let _ = guard.remove(&k);
            }
        }

        for entity in entities {
            upsert_entity_into(&guard, entity)?;
        }
        let _ = guard.flush();
        drop(guard);

        let mut cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.clear();
        for entity in entities {
            cache.insert(entity.id.clone(), entity.clone());
        }
        Ok(entities.len())
    }

    /// Internal helper: apply a ValKey `HGETALL {tk}:entities` snapshot + optional watermark.
    fn apply_valkey_snapshot(
        &self,
        topology_key: &str,
        raw_map: HashMap<String, String>,
        watermark: Option<SyncWatermark>,
    ) -> Result<usize, String> {
        let mut sorted_raw: Vec<(&String, &String)> = raw_map.iter().collect();
        sorted_raw.sort_by(|a, b| a.0.cmp(b.0));
        let mut hasher = Sha256::new();
        hasher.update(topology_key.as_bytes());
        hasher.update(b"\n");
        for (k, v) in &sorted_raw {
            hasher.update((k.len() as u64).to_le_bytes());
            hasher.update(k.as_bytes());
            hasher.update((v.len() as u64).to_le_bytes());
            hasher.update(v.as_bytes());
        }
        let digest: [u8; 32] = hasher.finalize().into();

        {
            let prev = self
                .last_valkey_digest
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if *prev == Some(digest) {
                if let Some(wm) = watermark {
                    if wm.gen > 0 {
                        *self
                            .last_valkey_watermark
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = Some(wm);
                    }
                }
                return Ok(raw_map.len());
            }
        }

        let parsed: HashMap<String, Value> = raw_map
            .into_iter()
            .filter_map(|(id, raw)| serde_json::from_str::<Value>(&raw).ok().map(|v| (id, v)))
            .collect();

        let mut entities = Vec::with_capacity(parsed.len());
        for (id, rec) in &parsed {
            let parent_shape = rec
                .get("of")
                .and_then(Value::as_str)
                .and_then(|of_id| parsed.get(of_id))
                .and_then(|p| p.get("sh"))
                .and_then(Value::as_str);
            entities.push(MeshEntity::from_valkey_record(id, rec, parent_shape));
        }
        entities.sort_by(|a, b| a.id.cmp(&b.id));
        let count = self.sync_entities(&entities)?;
        *self
            .last_valkey_digest
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(digest);
        *self
            .last_valkey_watermark
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = watermark.filter(|w| w.gen > 0);
        Ok(count)
    }

    /// Synchronize the `.htt` projection from ValKey with an O(1) generation fast-path.
    ///
    /// Reads `HMGET {tk}:meta gen ec ro` first: when the generation watermark matches
    /// (warm from push-sync or a prior query), returns immediately with zero `HGETALL`
    /// traffic and zero WAL writes. Otherwise reconciles `{tk}:entities` cleanly.
    pub fn sync_from_valkey(
        &self,
        conn: &mut redis::Connection,
        topology_key: &str,
    ) -> Result<usize, String> {
        let watermark = read_valkey_watermark(conn, topology_key);
        if let Some(wm) = watermark {
            if wm.gen > 0 {
                let prev = *self
                    .last_valkey_watermark
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if prev == Some(wm) {
                    return Ok(self.entity_count());
                }
            }
        }
        let raw_map: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(format!("{}:entities", topology_key))
            .query(conn)
            .map_err(|e| format!("failed to read {}:entities from ValKey: {}", topology_key, e))?;
        self.apply_valkey_snapshot(topology_key, raw_map, watermark)
    }

    /// Async twin of [`Self::sync_from_valkey`] for Tokio concurrent-lane handlers.
    pub async fn sync_from_valkey_async(
        &self,
        conn: &mut redis::aio::MultiplexedConnection,
        topology_key: &str,
    ) -> Result<usize, String> {
        let watermark = read_valkey_watermark_async(conn, topology_key).await;
        if let Some(wm) = watermark {
            if wm.gen > 0 {
                let prev = *self
                    .last_valkey_watermark
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if prev == Some(wm) {
                    return Ok(self.entity_count());
                }
            }
        }
        let raw_map: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(format!("{}:entities", topology_key))
            .query_async(conn)
            .await
            .map_err(|e| format!("failed to read {}:entities from ValKey: {}", topology_key, e))?;
        self.apply_valkey_snapshot(topology_key, raw_map, watermark)
    }

    /// Push-sync a single entity (and optional placement) right after a local ValKey write.
    ///
    /// Advances the O(1) generation watermark ONLY if the ValKey generation stepped by the
    /// exact number of pushed entities (`gen == prev_gen + expected_gen_steps`); if another
    /// node interleaved a write, leaves the watermark unset so the next read reconciles
    /// both nodes' changes cleanly.
    pub fn push_sync_entities_from_valkey(
        &self,
        conn: &mut redis::Connection,
        topology_key: &str,
        entity_ids: &[&str],
        expected_gen_steps: u64,
    ) -> Result<(), String> {
        let ent_key = format!("{}:entities", topology_key);
        for &id in entity_ids {
            let raw: Option<String> = redis::cmd("HGET")
                .arg(&ent_key)
                .arg(id)
                .query(conn)
                .map_err(|e| format!("push-sync HGET {} failed: {}", id, e))?;
            if let Some(json_str) = raw {
                if let Ok(rec) = serde_json::from_str::<Value>(&json_str) {
                    let parent_shape = rec
                        .get("of")
                        .and_then(Value::as_str)
                        .and_then(|of_id| {
                            redis::cmd("HGET")
                                .arg(&ent_key)
                                .arg(of_id)
                                .query::<Option<String>>(conn)
                                .ok()
                                .flatten()
                        })
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                        .and_then(|v| v.get("sh").and_then(Value::as_str).map(str::to_string));
                    let entity =
                        MeshEntity::from_valkey_record(id, &rec, parent_shape.as_deref());
                    self.upsert_entity(&entity)?;
                }
            }
        }
        let wm = read_valkey_watermark(conn, topology_key);
        self.advance_watermark_after_push(wm, expected_gen_steps);
        Ok(())
    }

    /// Async twin of [`Self::push_sync_entities_from_valkey`].
    pub async fn push_sync_entities_from_valkey_async(
        &self,
        conn: &mut redis::aio::MultiplexedConnection,
        topology_key: &str,
        entity_ids: &[&str],
        expected_gen_steps: u64,
    ) -> Result<(), String> {
        let ent_key = format!("{}:entities", topology_key);
        for &id in entity_ids {
            let raw: Option<String> = redis::cmd("HGET")
                .arg(&ent_key)
                .arg(id)
                .query_async(conn)
                .await
                .map_err(|e| format!("push-sync HGET {} failed: {}", id, e))?;
            if let Some(json_str) = raw {
                if let Ok(rec) = serde_json::from_str::<Value>(&json_str) {
                    let parent_shape = if let Some(of_id) = rec.get("of").and_then(Value::as_str) {
                        redis::cmd("HGET")
                            .arg(&ent_key)
                            .arg(of_id)
                            .query_async::<Option<String>>(conn)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                            .and_then(|v| v.get("sh").and_then(Value::as_str).map(str::to_string))
                    } else {
                        None
                    };
                    let entity =
                        MeshEntity::from_valkey_record(id, &rec, parent_shape.as_deref());
                    self.upsert_entity(&entity)?;
                }
            }
        }
        let wm = read_valkey_watermark_async(conn, topology_key).await;
        self.advance_watermark_after_push(wm, expected_gen_steps);
        Ok(())
    }

    /// Push-remove a deregistered entity (and its child placements) right after ValKey delete.
    pub fn push_remove_entity_from_valkey(
        &self,
        conn: &mut redis::Connection,
        topology_key: &str,
        entity_id: &str,
    ) -> Result<(), String> {
        self.remove_entity(entity_id)?;
        let wm = read_valkey_watermark(conn, topology_key);
        self.advance_watermark_after_push(wm, 1);
        Ok(())
    }

    /// Async twin of [`Self::push_remove_entity_from_valkey`].
    pub async fn push_remove_entity_from_valkey_async(
        &self,
        conn: &mut redis::aio::MultiplexedConnection,
        topology_key: &str,
        entity_id: &str,
    ) -> Result<(), String> {
        self.remove_entity(entity_id)?;
        let wm = read_valkey_watermark_async(conn, topology_key).await;
        self.advance_watermark_after_push(wm, 1);
        Ok(())
    }

    fn advance_watermark_after_push(&self, new_wm: Option<SyncWatermark>, expected_steps: u64) {
        let mut wm_guard = self
            .last_valkey_watermark
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut digest_guard = self
            .last_valkey_digest
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *digest_guard = None;
        match (*wm_guard, new_wm) {
            (Some(prev), Some(next))
                if next.gen > 0
                    && expected_steps > 0
                    && next.gen <= prev.gen.saturating_add(expected_steps)
                    && next.gen >= prev.gen =>
            {
                *wm_guard = Some(next);
            }
            _ => {
                *wm_guard = None;
            }
        }
    }

    /// Execute a full one-topology capability & axis discovery query directly on Horon.
    ///
    /// Enforces strict tenant isolation BEFORE `limit` and BEFORE SHA3-256 receipt hashing.
    /// Guarantees exact parity with all original capability/facet/axis/absent semantics
    /// and deterministic `(layer_code asc, id asc)` ordering.
    pub fn discover_one_topology(
        &self,
        caller_site_id: &str,
        query: &OneTopologyQuery,
    ) -> Result<OneTopologyDiscoveryResult, String> {
        let cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let candidates_scanned = cache.len();

        let mut visible_ids: Vec<&str> = Vec::new();
        let mut matched: Vec<(&MeshEntity, u64)> = Vec::new();

        for entity in cache.values() {
            // 1. Strict tenant visibility gate BEFORE any filtering or hashing.
            if !entity.visible_to(caller_site_id) {
                continue;
            }
            visible_ids.push(entity.id.as_str());

            // 2. Layer interval check (exact Q0.48 integer bounds).
            let ly = entity.effective_layer_code();
            if ly < query.layer_lo || ly > query.layer_hi {
                continue;
            }

            // 3. Ordered axis closed intervals `[lo, hi]` across all 24 schema axes.
            let mut pass = true;
            for (axis, &(lo, hi)) in &query.axes {
                match entity.ordered_scores.get(axis) {
                    Some(&s) if s >= lo && s <= hi => {}
                    _ => {
                        pass = false;
                        break;
                    }
                }
            }
            if !pass {
                continue;
            }

            // 4. Multi-valued capability facets (any-of per facet, AND across facets).
            for (facet, words) in &query.facets {
                if !entity.matches_facet(facet, words) {
                    pass = false;
                    break;
                }
            }
            if !pass {
                continue;
            }

            // 5. Absent exclusion (entity declares none of the named axes or colours).
            for name in &query.absent {
                if entity.declares_axis_or_colour(name) {
                    pass = false;
                    break;
                }
            }
            if !pass {
                continue;
            }

            matched.push((entity, ly));
        }

        // Deterministic ordering: layer_code ascending, then entity id ascending.
        matched.sort_by(|(a, la), (b, lb)| la.cmp(lb).then_with(|| a.id.cmp(&b.id)));
        let total_before_limit = matched.len();
        if query.limit > 0 && matched.len() > query.limit {
            matched.truncate(query.limit);
        }

        let matches: Vec<OneTopologyMatch> = matched
            .into_iter()
            .map(|(e, _)| OneTopologyMatch {
                record: e.to_record_json(),
                entity: e.clone(),
            })
            .collect();

        // Compute deterministic SHA3-256 receipt (query + visible candidate set + result).
        let query_canon = json!({
            "layer": query.layer,
            "layer_lo": query.layer_lo,
            "layer_hi": query.layer_hi,
            "facets": query.facets,
            "axes": query.axes,
            "absent": query.absent,
            "limit": query.limit,
        });
        let query_hash = sha3_256_bytes(query_canon.to_string().as_bytes());
        let mut cand_h = Sha3_256::new();
        for id in &visible_ids {
            cand_h.update((id.len() as u64).to_le_bytes());
            cand_h.update(id.as_bytes());
        }
        let candidate_set_hash: [u8; 32] = cand_h.finalize().into();

        let mut res_h = Sha3_256::new();
        for m in &matches {
            res_h.update((m.entity.id.len() as u64).to_le_bytes());
            res_h.update(m.entity.id.as_bytes());
        }
        let result_hash: [u8; 32] = res_h.finalize().into();

        let mut rec_h = Sha3_256::new();
        rec_h.update(query_hash);
        rec_h.update(candidate_set_hash);
        rec_h.update(result_hash);
        let receipt_hash: [u8; 32] = rec_h.finalize().into();

        let receipt = json!({
            "query_hash": hex_encode(&query_hash),
            "candidate_set_hash": hex_encode(&candidate_set_hash),
            "result_hash": hex_encode(&result_hash),
            "receipt_hash": hex_encode(&receipt_hash),
            "candidates_scanned": candidates_scanned,
            "candidates_visible": visible_ids.len(),
            "candidates_matched": total_before_limit,
        });

        Ok(OneTopologyDiscoveryResult { matches, receipt })
    }

    /// Rank visible entities by any indexed ordered axis (Horon replacement for `GNODE_TOPO_ORDER`).
    pub fn order_by_axis(
        &self,
        caller_site_id: &str,
        axis: &str,
        limit: usize,
        offset: usize,
        desc: bool,
    ) -> Vec<(String, u64)> {
        let cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut rows: Vec<(String, u64)> = cache
            .values()
            .filter(|e| e.visible_to(caller_site_id))
            .filter_map(|e| e.ordered_scores.get(axis).map(|&s| (e.id.clone(), s)))
            .collect();
        if desc {
            rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
        } else {
            rows.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        }
        let iter = rows.into_iter().skip(offset);
        if limit > 0 {
            iter.take(limit).collect()
        } else {
            iter.collect()
        }
    }

    /// Execute a two-stage stratified discovery query with strict tenant isolation
    /// and a deterministic SHA3-256 [`QueryReceipt`].
    pub fn stratified_discover(
        &self,
        caller_site_id: &str,
        params: &MeshQueryParams,
    ) -> Result<Value, String> {
        let query = params.build_query()?;
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let resp = run_filtered_query(&guard, caller_site_id, &query, false)?;
        Ok(format_query_response(&guard, &resp, "stratified"))
    }

    /// Compute the exact multi-objective Pareto non-dominated frontier with strict
    /// tenant isolation and a deterministic SHA3-256 [`QueryReceipt`].
    pub fn pareto_discover(
        &self,
        caller_site_id: &str,
        params: &MeshQueryParams,
    ) -> Result<Value, String> {
        let query = params.build_query()?;
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let resp = run_filtered_query(&guard, caller_site_id, &query, true)?;
        Ok(format_query_response(&guard, &resp, "pareto"))
    }

    /// Compact, seal a durable epoch, run `Horon::fsck()`, and emit an Ed25519
    /// C2SP-style [`SignedCheckpoint`] + `X-Horon-Signature` header for zero-credential
    /// edge mirrors (`HoronPuller::with_ed25519_key`).
    pub fn export_signed_checkpoint(&self) -> Result<TopologyCheckpointBundle, String> {
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .compact()
            .map_err(|e| format!("horon compact failed: {}", e))?;
        let epoch = guard
            .seal_epoch()
            .map_err(|e| format!("horon seal_epoch failed: {}", e))?;
        let fsck = Horon::fsck(&self.path)
            .map_err(|e| format!("horon fsck failed: {}", e))?;
        if fsck.status != FsckStatus::Healthy {
            return Err(format!(
                "refusing to checkpoint unhealthy topology.htt: {:?}",
                fsck.issues
            ));
        }
        let next_seq = HoronReader::open(&self.path)
            .map_err(|e| format!("horon reader open failed: {}", e))?
            .next_seq();

        let payload = std::fs::read(&self.path)
            .map_err(|e| format!("failed to read {:?}: {}", self.path, e))?;
        let cp = SignedCheckpoint::sign(&self.origin, epoch, next_seq, &payload, &self.signing_seed);
        let pq_kp = PqSigningKeypair::derive_from_ed25519(
            self.signing_seed,
            b"horon-checkpoint-mldsa65",
        );
        let pq_cp = guard
            .seal_pq_checkpoint(&self.origin, &pq_kp, None)
            .map_err(|e| format!("horon seal_pq_checkpoint failed: {}", e))?;
        // Emit dual-header X-Horon-Signature for zero-downtime rollout:
        // legacy Ed25519 pullers read ed25519=, HybridPq pullers require hybrid-pqc=gsg1:...
        let ed_sig = sign_full_ed25519(&self.signing_seed, &payload);
        let pq_sig = sign_full_hybrid_pqc(&pq_kp.to_hybrid_seed(), &payload)
            .map_err(|e| format!("horon sign_full_hybrid_pqc failed: {}", e))?;
        let x_sig = format!("{}, {}", ed_sig, pq_sig);
        let pub_hex = hex_encode(&self.public_key_bytes());

        let mut bundle = TopologyCheckpointBundle {
            origin: cp.origin.clone(),
            epoch: cp.epoch,
            next_seq: cp.next_seq,
            file_bytes: cp.file_bytes,
            sha256: hex_encode(&cp.sha256),
            public_key_hex: pub_hex,
            x_horon_signature: x_sig,
            note: cp.to_note(),
            fsck_status: "ok".to_string(),
            path: self.path.display().to_string(),
            pq_alg: crate::pq_crypto::ALG_HYBRID_ED25519_MLDSA65.to_string(),
            pq_public_key_hex: String::new(),
            pq_signature_hex: String::new(),
            pq_public_key_gsp1: pq_kp.verifying_key().to_gsp1(),
            checkpoint_v2_note: pq_cp.to_note(),
        };
        let hybrid_seed = crate::pq_crypto::hybrid_seed_from_ed25519(
            &self.signing_seed,
            b"horon-checkpoint-mldsa65",
        );
        let hybrid_pk = crate::pq_crypto::hybrid_public_from_seed(&hybrid_seed);
        let hybrid_sig = crate::pq_crypto::hybrid_sign(&hybrid_seed, &bundle.pq_transcript())?;
        bundle.pq_public_key_hex = hex_encode(&hybrid_pk);
        bundle.pq_signature_hex = hex_encode(&hybrid_sig);

        Ok(bundle)
    }

    /// Speculative dry-run simulation: clones the live `topology.htt` into a temporary
    /// scratch file, applies hypothetical mutations, runs the query on BOTH live and
    /// simulated projections, and returns the complete routing diff without mutating
    /// live state.
    pub fn simulate_what_if(
        &self,
        caller_site_id: &str,
        params: &MeshQueryParams,
        mode: &str,
        mutations: &[WhatIfMutation],
    ) -> Result<Value, String> {
        let pareto = match mode.trim().to_ascii_lowercase().as_str() {
            "" | "stratified" => false,
            "pareto" => true,
            other => {
                return Err(format!(
                    "invalid what-if mode {:?} (expected 'stratified' or 'pareto')",
                    other
                ))
            }
        };
        let query = params.build_query()?;

        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let baseline = run_filtered_query(&guard, caller_site_id, &query, pareto)?;
        let baseline_json = format_query_response(&guard, &baseline, if pareto { "pareto" } else { "stratified" });

        // Flush any buffered WAL writes before cloning bytes into the scratch file.
        guard
            .flush()
            .map_err(|e| format!("failed to flush live topology.htt before what-if: {}", e))?;
        let scratch = tempfile::NamedTempFile::new()
            .map_err(|e| format!("failed to create what-if scratch file: {}", e))?;
        std::fs::copy(&self.path, scratch.path())
            .map_err(|e| format!("failed to clone topology.htt for what-if: {}", e))?;
        drop(guard);

        let cfg = HoronConfig {
            semantic_dims: MESH_SEMANTIC_DIMS as u8,
            auto_compact_threshold: 0,
            wal_batch_size: 4096,
            ..HoronConfig::default()
        };
        let sim = Horon::open_with_config(scratch.path(), cfg)
            .map_err(|e| format!("failed to open what-if clone: {}", e))?;

        // If the operator supplied synthetic baseline entities in `params.entities`,
        // replace ONLY the scratch clone (never live topology.htt).
        if let Some(ref synthetic) = params.entities {
            let live_keys: HashSet<String> = synthetic
                .iter()
                .map(|e| MeshEntity::horon_key(&e.id))
                .collect();
            if let Ok(existing) = sim.list("/entities") {
                for k in existing {
                    if !live_keys.contains(&k) {
                        let _ = sim.remove(&k);
                    }
                }
            }
            for e in synthetic {
                upsert_entity_into(&sim, e)?;
            }
        }

        for m in mutations {
            apply_what_if_mutation(&sim, m)?;
        }

        let simulated = run_filtered_query(&sim, caller_site_id, &query, pareto)?;
        let simulated_json = format_query_response(&sim, &simulated, if pareto { "pareto" } else { "stratified" });

        let diff = compute_routing_diff(&baseline.candidates, &simulated.candidates);

        Ok(json!({
            "mode": if pareto { "pareto" } else { "stratified" },
            "mutations_applied": mutations.len(),
            "live_mutated": false,
            "baseline": baseline_json,
            "simulated": simulated_json,
            "diff": diff,
        }))
    }
}

fn parse_watermark(vals: Vec<Option<String>>) -> Option<SyncWatermark> {
    let parse_u64 = |idx: usize| -> u64 {
        vals.get(idx)
            .and_then(|o| o.as_deref())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    };
    Some(SyncWatermark {
        gen: parse_u64(0),
        ec: parse_u64(1),
        ro: parse_u64(2),
    })
}

fn read_valkey_watermark(conn: &mut redis::Connection, topology_key: &str) -> Option<SyncWatermark> {
    let vals: redis::RedisResult<Vec<Option<String>>> = redis::cmd("HMGET")
        .arg(format!("{}:meta", topology_key))
        .arg("gen")
        .arg("ec")
        .arg("ro")
        .query(conn);
    vals.ok().and_then(parse_watermark)
}

async fn read_valkey_watermark_async(
    conn: &mut redis::aio::MultiplexedConnection,
    topology_key: &str,
) -> Option<SyncWatermark> {
    let vals: redis::RedisResult<Vec<Option<String>>> = redis::cmd("HMGET")
        .arg(format!("{}:meta", topology_key))
        .arg("gen")
        .arg("ec")
        .arg("ro")
        .query_async(conn)
        .await;
    vals.ok().and_then(parse_watermark)
}

fn sha3_256_bytes(data: &[u8]) -> [u8; 32] {
    let mut h = Sha3_256::new();
    h.update(data);
    h.finalize().into()
}

fn upsert_entity_into(horon: &Horon, entity: &MeshEntity) -> Result<(), String> {
    let key = MeshEntity::horon_key(&entity.id);
    let payload = serde_json::to_vec(entity)
        .map_err(|e| format!("failed to serialize entity {}: {}", entity.id, e))?;
    horon
        .put_data_only(&key, &payload)
        .map_err(|e| format!("horon put {} failed: {}", key, e))?;

    // Always write canonical identity/visibility metadata.
    horon
        .set_meta(&key, "id", &entity.id)
        .map_err(|e| format!("horon set_meta id failed: {}", e))?;
    horon
        .set_meta(&key, "shape", &entity.shape)
        .map_err(|e| format!("horon set_meta shape failed: {}", e))?;
    horon
        .set_meta(&key, "environment", &entity.environment)
        .map_err(|e| format!("horon set_meta environment failed: {}", e))?;
    if !entity.metadata.contains_key("visibility") {
        let vis = if TENANT_PRIVATE_SHAPES.contains(&entity.shape.as_str()) {
            format!("tenant:{}", entity.id)
        } else {
            "public".to_string()
        };
        horon
            .set_meta(&key, "visibility", &vis)
            .map_err(|e| format!("horon set_meta visibility failed: {}", e))?;
    }
    for (k, v) in &entity.metadata {
        horon
            .set_meta(&key, k, v)
            .map_err(|e| format!("horon set_meta {}={} failed: {}", k, v, e))?;
    }

    let coords = entity.encode_semantic_coords()?;
    horon
        .set_semantic(&key, coords)
        .map_err(|e| format!("horon set_semantic {} failed: {}", key, e))?;
    Ok(())
}

fn apply_what_if_mutation(sim: &Horon, m: &WhatIfMutation) -> Result<(), String> {
    match m {
        WhatIfMutation::Remove { entity_id } => {
            let key = MeshEntity::horon_key(entity_id);
            let _ = sim.remove(&key);
            Ok(())
        }
        WhatIfMutation::Drain { entity_id } => {
            let key = MeshEntity::horon_key(entity_id);
            if let Ok(raw) = sim.get(&key) {
                let mut entity: MeshEntity = serde_json::from_slice(&raw)
                    .map_err(|e| format!("failed to decode entity {}: {}", entity_id, e))?;
                entity.axes.insert("health".to_string(), json!("0.25"));
                entity.axes.insert("load".to_string(), json!("1.0"));
                entity
                    .metadata
                    .insert("lifecycle".to_string(), "draining".to_string());
                upsert_entity_into(sim, &entity)?;
            }
            Ok(())
        }
        WhatIfMutation::SetAxes { entity_id, axes } => {
            let key = MeshEntity::horon_key(entity_id);
            let raw = sim
                .get(&key)
                .map_err(|_| format!("what-if target entity '{}' not found", entity_id))?;
            let mut entity: MeshEntity = serde_json::from_slice(&raw)
                .map_err(|e| format!("failed to decode entity {}: {}", entity_id, e))?;
            for (k, v) in axes {
                entity.axes.insert(k.clone(), v.clone());
            }
            upsert_entity_into(sim, &entity)
        }
        WhatIfMutation::SetMeta { entity_id, meta } => {
            let key = MeshEntity::horon_key(entity_id);
            let raw = sim
                .get(&key)
                .map_err(|_| format!("what-if target entity '{}' not found", entity_id))?;
            let mut entity: MeshEntity = serde_json::from_slice(&raw)
                .map_err(|e| format!("failed to decode entity {}: {}", entity_id, e))?;
            for (k, v) in meta {
                entity.metadata.insert(k.clone(), v.clone());
            }
            upsert_entity_into(sim, &entity)
        }
        WhatIfMutation::Upsert { entity } => upsert_entity_into(sim, entity),
    }
}

fn is_operator_caller(caller_site_id: &str) -> bool {
    caller_site_id.is_empty()
        || crate::constellation::served()
            .iter()
            .any(|c| c.name == caller_site_id)
}

/// Run a stratified or Pareto query on `horon`, enforcing strict tenant visibility
/// BEFORE candidate hashing, scoring, or dominance comparisons.
fn run_filtered_query(
    horon: &Horon,
    caller_site_id: &str,
    query: &StratifiedQuery,
    pareto: bool,
) -> Result<StratifiedQueryResponse, String> {
    if is_operator_caller(caller_site_id) {
        let res = if pareto {
            horon.pareto_frontier(query)
        } else {
            horon.query_stratified(query)
        };
        return res.map_err(|e| format!("horon query failed: {}", e));
    }

    let own_vis = format!("tenant:{}", caller_site_id);
    let predicate = |key: &str| -> bool {
        match horon.get_meta(key) {
            Ok(meta) => match meta.get("visibility").map(String::as_str) {
                Some("public") => true,
                Some(v) => v == own_vis,
                None => key
                    .strip_prefix("/entities/")
                    .is_some_and(|id| id == caller_site_id),
            },
            Err(_) => false,
        }
    };

    let res = if pareto {
        horon.store().pareto_frontier_filtered(query, predicate)
    } else {
        horon.store().query_stratified_filtered(query, predicate)
    };
    res.map_err(|e| format!("horon tenant-filtered query failed: {}", e))
}

fn format_receipt(r: &QueryReceipt) -> Value {
    json!({
        "query_hash": hex_encode(&r.query_hash),
        "candidate_set_hash": hex_encode(&r.candidate_set_hash),
        "result_hash": hex_encode(&r.result_hash),
        "receipt_hash": hex_encode(&r.receipt_digest),
        "candidates_scanned": r.candidates_scanned,
        "stage1_candidates": r.candidates_passed_stage1,
        "candidates_feasible": r.candidates_feasible,
    })
}

fn format_candidate(horon: &Horon, c: &RankedCandidate) -> Value {
    let entity_id = c.key.strip_prefix("/entities/").unwrap_or(&c.key);
    let (shape, environment, metadata, axes) = horon
        .get(&c.key)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<MeshEntity>(&bytes).ok())
        .map(|e| (e.shape, e.environment, e.metadata, e.axes))
        .unwrap_or_default();

    json!({
        "entity_id": entity_id,
        "key": c.key,
        "shape": shape,
        "environment": environment,
        "satisfies_all": c.satisfies_all(),
        "shortfall_score": format_fixed_point(c.shortfall_score),
        "headroom_score": format_fixed_point(c.headroom_score),
        "axis_shortfalls": c.axis_shortfalls.iter().map(|v| format_fixed_point(*v)).collect::<Vec<_>>(),
        "axis_headrooms": c.axis_headrooms.iter().map(|v| format_fixed_point(*v)).collect::<Vec<_>>(),
        "metadata": metadata,
        "axes": axes,
    })
}

fn format_query_response(
    horon: &Horon,
    resp: &StratifiedQueryResponse,
    mode: &str,
) -> Value {
    let results: Vec<Value> = resp
        .candidates
        .iter()
        .map(|c| format_candidate(horon, c))
        .collect();
    json!({
        "mode": mode,
        "engine": "horon-q64.64",
        "total_matches": results.len(),
        "results": results,
        "receipt": format_receipt(&resp.receipt),
    })
}

fn compute_routing_diff(
    baseline: &[RankedCandidate],
    simulated: &[RankedCandidate],
) -> Value {
    let base_rank: HashMap<&str, (usize, &RankedCandidate)> = baseline
        .iter()
        .enumerate()
        .map(|(i, c)| (c.key.strip_prefix("/entities/").unwrap_or(&c.key), (i + 1, c)))
        .collect();
    let sim_rank: HashMap<&str, (usize, &RankedCandidate)> = simulated
        .iter()
        .enumerate()
        .map(|(i, c)| (c.key.strip_prefix("/entities/").unwrap_or(&c.key), (i + 1, c)))
        .collect();

    let mut added: Vec<String> = sim_rank
        .keys()
        .filter(|id| !base_rank.contains_key(**id))
        .map(|s| (*s).to_string())
        .collect();
    added.sort();

    let mut removed: Vec<String> = base_rank
        .keys()
        .filter(|id| !sim_rank.contains_key(**id))
        .map(|s| (*s).to_string())
        .collect();
    removed.sort();

    let mut reranked: Vec<Value> = Vec::new();
    for (id, (sr, sc)) in &sim_rank {
        if let Some((br, bc)) = base_rank.get(id) {
            if br != sr || bc.shortfall_score != sc.shortfall_score {
                reranked.push(json!({
                    "entity_id": id,
                    "baseline_rank": br,
                    "simulated_rank": sr,
                    "baseline_shortfall": format_fixed_point(bc.shortfall_score),
                    "simulated_shortfall": format_fixed_point(sc.shortfall_score),
                }));
            }
        }
    }
    reranked.sort_by_key(|v| v["simulated_rank"].as_u64().unwrap_or(u64::MAX));

    let base_top1 = baseline
        .first()
        .map(|c| c.key.strip_prefix("/entities/").unwrap_or(&c.key).to_string());
    let sim_top1 = simulated
        .first()
        .map(|c| c.key.strip_prefix("/entities/").unwrap_or(&c.key).to_string());

    json!({
        "top1_changed": base_top1 != sim_top1,
        "baseline_top1": base_top1,
        "simulated_top1": sim_top1,
        "added": added,
        "removed": removed,
        "reranked": reranked,
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{:02x}", b);
    }
    out
}

/// Derive a deterministic 32-byte Ed25519 checkpoint signing seed from an explicit
/// hex file (`GNODE_CHECKPOINT_KEY_PATH` supporting `hybrid-ed25519-mldsa65:<128-hex>`,
/// `ed25519:<64-hex>`, or raw 64-hex), or generate a secure random per-process key if
/// none is configured on disk.
pub fn load_or_generate_signing_seed() -> [u8; 32] {
    if let Ok(path) = std::env::var("GNODE_CHECKPOINT_KEY_PATH") {
        if let Ok(content) = std::fs::read_to_string(path.trim()) {
            let trimmed = content.trim();
            let hex_part = trimmed
                .strip_prefix("hybrid-ed25519-mldsa65:")
                .or_else(|| trimmed.strip_prefix("ed25519:"))
                .unwrap_or(trimmed)
                .trim();
            if hex_part.len() >= 64 {
                if let Ok(bytes) = hex::decode(&hex_part[..64]) {
                    if let Ok(arr) = <[u8; 32]>::try_from(bytes.as_slice()) {
                        return arr;
                    }
                }
            }
        }
    }
    let mut seed = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut seed);
    seed
}
