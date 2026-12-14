//! Custom Spatial Horon Topologies (`users`, `actions`, `logs-anomalies`, ...).
//!
//! Gives every Geodineum constellation the ability to create, populate, query,
//! and checkpoint arbitrary named spatial topologies — each backed by:
//! - ValKey distributed bus (`{c}:gnode:topo:<name>:{schema,entities,meta}`), and
//! - its own persistent Horon `.htt` cartridge (`GNODE_HORON_DIR/<c>-topo-<name>.htt`)
//!   with O(1) generation-gated sync, push-sync on writes, Q64.64 stratified shortfall
//!   ranking, exact Pareto multi-objective frontiers, SHA3-256 `QueryReceipt`, and
//!   hybrid Ed25519 + ML-DSA-65 signed checkpoints.
//!
//! Two retention modes are built in:
//! - `spatial`: durable entity state (`users`, `actions`, policies, agents).
//! - `windowed_stream`: bounded sliding-window feature vectors projected from high-volume
//!   streams (`logs-anomalies`, traffic windows) — raw events stay in ValKey streams +
//!   `Geodineum-STORE`, while distilled spatial vectors stay bounded by `max_entries` & `ttl_ms`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use g_math::fixed_point::Q64_64 as FixedPoint;
use horon::{
    default_checkpoint_path, inspect_htt_state, sign_full_ed25519, sign_full_hybrid_pqc,
    AggregationNorm, AxisObjective, CheckpointEnvelope, FsckStatus, Horon, HoronConfig,
    HoronReader, MetaPredicate, PqSigningKeypair, PqUpgradePolicy, SignedCheckpoint,
    StratifiedQuery,
};
use lazy_static::lazy_static;
use redis::aio::MultiplexedConnection as AsyncConnection;
use redis::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha3::{Digest, Sha3_256};

use crate::horon_mesh::{
    load_or_generate_signing_seed, FilterSpec, ObjectiveSpec, TopologyCheckpointBundle,
    MESH_AXIS_BASE,
};

pub const MAX_CUSTOM_ORDERED_DIMS: usize = 16;
const MAX_CUSTOM_FILTERS: usize = 64;
const MAX_CUSTOM_OBJECTIVES: usize = 32;
const RESERVED_NAMES: [&str; 5] = ["registry", "catalog", "by_type", "constellation", "custom"];

/// Validate custom topology name (`^[a-z0-9][a-z0-9_-]{0,62}$`, non-reserved).
pub fn validate_topology_name(name: &str) -> Result<(), String> {
    let b = name.as_bytes();
    if b.is_empty() || b.len() > 63 {
        return Err(format!(
            "invalid custom topology name '{}': length must be 1..=63",
            name
        ));
    }
    let is_edge = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    if !is_edge(b[0]) || !b.iter().all(|&c| is_edge(c) || c == b'_' || c == b'-') {
        return Err(format!(
            "invalid custom topology name '{}': expected ^[a-z0-9][a-z0-9_-]{{0,62}}$",
            name
        ));
    }
    if RESERVED_NAMES.contains(&name) {
        return Err(format!("custom topology name '{}' is reserved", name));
    }
    Ok(())
}

/// Dimension kind in a custom spatial topology schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DimensionKind {
    Ordered,
    Categorical,
}

/// Schema definition of one dimension in a custom topology.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomDimensionDef {
    pub name: String,
    pub kind: DimensionKind,
    /// Optional word → numeric score vocabulary (for ordered dimensions, e.g. `low: 0.1, high: 0.9`).
    #[serde(default)]
    pub values: BTreeMap<String, f64>,
    #[serde(default)]
    pub description: String,
}

/// Retention policy for entities stored in a custom topology.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum RetentionPolicy {
    /// Durable spatial entity map (ideal for `users`, `actions`, policies).
    Spatial,
    /// Bounded sliding window of distilled feature vectors (ideal for `logs-anomalies`).
    WindowedStream {
        #[serde(default = "default_max_window_entries")]
        max_entries: usize,
        #[serde(default = "default_window_ttl_ms")]
        ttl_ms: u64,
    },
}

fn default_max_window_entries() -> usize {
    5_000
}
fn default_window_ttl_ms() -> u64 {
    86_400_000 // 24 hours
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self::Spatial
    }
}

/// Complete schema of a custom named spatial topology.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomTopologySchema {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub dimensions: Vec<CustomDimensionDef>,
    #[serde(default)]
    pub retention: RetentionPolicy,
    #[serde(default)]
    pub owner_site: String,
    #[serde(default)]
    pub created_ms: u64,
}

impl CustomTopologySchema {
    /// Validate schema invariants (name, unique dimensions, <= 16 ordered dims).
    pub fn validate(&self) -> Result<(), String> {
        validate_topology_name(&self.name)?;
        let mut seen = BTreeSet::new();
        let mut ordered_count = 0usize;
        for d in &self.dimensions {
            if d.name.trim().is_empty() {
                return Err("dimension name must not be empty".into());
            }
            if !seen.insert(d.name.clone()) {
                return Err(format!("duplicate dimension '{}'", d.name));
            }
            if d.kind == DimensionKind::Ordered {
                ordered_count += 1;
                if ordered_count > MAX_CUSTOM_ORDERED_DIMS {
                    return Err(format!(
                        "custom topology '{}' has {} ordered dimensions (max {})",
                        self.name, ordered_count, MAX_CUSTOM_ORDERED_DIMS
                    ));
                }
            }
        }
        Ok(())
    }

    /// Map ordered dimension name -> Horon semantic dimension index (`MESH_AXIS_BASE + slot`).
    pub fn ordered_index(&self) -> BTreeMap<String, usize> {
        let mut out = BTreeMap::new();
        let mut idx = 0usize;
        for d in &self.dimensions {
            if d.kind == DimensionKind::Ordered {
                out.insert(d.name.clone(), MESH_AXIS_BASE + idx);
                idx += 1;
            }
        }
        out
    }

    /// Total Horon `semantic_dims` (12 reserved Horon dims + custom ordered dims, min 13).
    pub fn horon_dims(&self) -> u8 {
        let n = self
            .dimensions
            .iter()
            .filter(|d| d.kind == DimensionKind::Ordered)
            .count()
            .clamp(1, MAX_CUSTOM_ORDERED_DIMS);
        (MESH_AXIS_BASE + n) as u8
    }

    /// Resolve a numeric value or vocabulary word for an ordered dimension.
    pub fn resolve_axis_value(&self, dim: &str, raw: &Value) -> Result<f64, String> {
        let def = self
            .dimensions
            .iter()
            .find(|d| d.name == dim && d.kind == DimensionKind::Ordered)
            .ok_or_else(|| {
                format!(
                    "unknown ordered dimension '{}' in topology '{}'",
                    dim, self.name
                )
            })?;
        match raw {
            Value::Number(n) => n
                .as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| format!("non-finite numeric value for dimension '{}'", dim)),
            Value::String(word) => {
                if let Some(&v) = def.values.get(word) {
                    Ok(v)
                } else if let Ok(parsed) = word.parse::<f64>() {
                    if parsed.is_finite() {
                        Ok(parsed)
                    } else {
                        Err(format!("non-finite value '{}' for dimension '{}'", word, dim))
                    }
                } else {
                    Err(format!(
                        "unknown vocabulary word '{}' for dimension '{}' in topology '{}'",
                        word, dim, self.name
                    ))
                }
            }
            _ => Err(format!(
                "dimension '{}' expects a number or vocabulary word",
                dim
            )),
        }
    }
}

/// One spatial entity in a custom Horon topology (`users`, `actions`, `logs-anomalies`, ...).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomEntity {
    pub id: String,
    #[serde(default)]
    pub entity_type: String,
    #[serde(default)]
    pub owner_site: String,
    #[serde(default)]
    pub visibility: String, // "public" | "private"
    #[serde(default)]
    pub axes: BTreeMap<String, f64>,
    #[serde(default)]
    pub facets: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub updated_ms: u64,
}

impl CustomEntity {
    pub fn visible_to(&self, caller_site_id: &str, constellation_name: &str) -> bool {
        if caller_site_id.is_empty() || caller_site_id == constellation_name {
            return true;
        }
        if self.visibility.eq_ignore_ascii_case("private") {
            return self.owner_site == caller_site_id;
        }
        true
    }

    pub fn horon_key(&self) -> String {
        let safe: String = self
            .id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '@' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        format!("/entities/{}", safe)
    }

    pub fn encode_semantic_coords(&self, schema: &CustomTopologySchema) -> Vec<u8> {
        let dims = schema.horon_dims() as usize;
        let ordered = schema.ordered_index();
        let mut vals = vec![FixedPoint::from_int(0); dims];
        for (dim, idx) in ordered {
            if let Some(&v) = self.axes.get(&dim) {
                if idx < dims && v.is_finite() {
                    vals[idx] = FixedPoint::from_f64(v);
                }
            }
        }
        let mut buf = Vec::with_capacity(dims * 16);
        for fp in &vals {
            buf.extend_from_slice(&fp.raw().to_le_bytes());
        }
        if buf.iter().all(|&b| b == 0) && dims > 0 {
            let one = FixedPoint::from_int(1).raw().to_le_bytes();
            buf[0..16].copy_from_slice(&one);
        }
        buf
    }
}

fn write_custom_entity_into(
    horon: &Horon,
    schema: &CustomTopologySchema,
    ent: &CustomEntity,
) -> Result<(), String> {
    let key = ent.horon_key();
    let payload = serde_json::to_vec(ent)
        .map_err(|e| format!("serialize custom entity '{}': {}", ent.id, e))?;
    horon
        .put_data_only(&key, &payload)
        .map_err(|e| format!("horon put '{}': {}", key, e))?;

    let _ = horon.set_meta(&key, "id", &ent.id);
    if !ent.entity_type.is_empty() {
        let _ = horon.set_meta(&key, "entity_type", &ent.entity_type);
    }
    if !ent.owner_site.is_empty() {
        let _ = horon.set_meta(&key, "owner_site", &ent.owner_site);
    }
    let vis_tag = if ent.visibility.eq_ignore_ascii_case("private") {
        format!("tenant:{}", ent.owner_site)
    } else {
        "public".to_string()
    };
    let _ = horon.set_meta(&key, "visibility", &vis_tag);
    for (facet, vals) in &ent.facets {
        if let Some(first) = vals.first() {
            let _ = horon.set_meta(&key, facet, first);
        }
        if vals.len() > 1 {
            let _ = horon.set_meta(&key, &format!("{}_all", facet), &vals.join(","));
        }
    }
    horon
        .set_semantic(&key, ent.encode_semantic_coords(schema))
        .map_err(|e| format!("horon set_semantic '{}': {}", key, e))?;
    Ok(())
}

/// Discovery request for `custom_topo_discover`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CustomDiscoverRequest {
    /// Query mode: `"filter"` (default), `"stratified"`, or `"pareto"`.
    #[serde(default)]
    pub mode: Option<String>,
    /// Categorical facet constraints (`facet -> word | [words]`; any-of within facet, AND across facets).
    #[serde(default)]
    pub facets: BTreeMap<String, Value>,
    /// Ordered axis closed intervals (`dim -> [lo, hi]`, numbers or vocabulary words).
    #[serde(default)]
    pub axes: BTreeMap<String, [Value; 2]>,
    /// Dimension/facet names that must NOT be declared on matching entities.
    #[serde(default)]
    pub absent: Vec<String>,
    /// Optional Horon Stage-1 categorical filters (for `stratified` / `pareto`).
    #[serde(default)]
    pub filters: Vec<FilterSpec>,
    /// Optional Horon Stage-2 Q64.64 objectives (for `stratified` / `pareto`).
    #[serde(default)]
    pub objectives: Vec<ObjectiveSpec>,
    /// Shortfall aggregation norm (`"l1"`, `"l2"`, `"chebyshev"` / `"linf"`).
    #[serde(default)]
    pub norm: Option<String>,
    #[serde(default = "default_true")]
    pub prefer_headroom: bool,
    #[serde(default)]
    pub limit: Option<usize>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CustomWatermark {
    gen: u64,
    ec: u64,
}

/// Persistent Horon `.htt` projection for one custom named topology.
pub struct CustomHoronTopology {
    path: PathBuf,
    origin: String,
    constellation_name: String,
    schema: Mutex<CustomTopologySchema>,
    horon: Mutex<Horon>,
    entity_cache: Mutex<BTreeMap<String, CustomEntity>>,
    watermark: Mutex<Option<CustomWatermark>>,
    signing_seed: [u8; 32],
}

impl CustomHoronTopology {
    /// Open (or create) the persistent Horon cartridge for a custom topology and
    /// hydrate `entity_cache` directly from disk.
    pub fn open(
        path: impl AsRef<Path>,
        constellation_name: impl Into<String>,
        schema: CustomTopologySchema,
        signing_seed: [u8; 32],
    ) -> Result<Self, String> {
        schema.validate()?;
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    format!("failed to create custom topology dir {:?}: {}", parent, e)
                })?;
            }
        }
        let constellation_name = constellation_name.into();
        let origin = format!("gnode/{}/topo/{}.htt", constellation_name, schema.name);
        let pq_kp = PqSigningKeypair::derive_from_ed25519(
            signing_seed,
            format!("custom-topo-checkpoint:{}", origin).as_bytes(),
        );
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
                let ed_pk = ed25519_dalek::SigningKey::from_bytes(&signing_seed)
                    .verifying_key()
                    .to_bytes();
                let policy = PqUpgradePolicy::new(&origin, pq_kp.clone())
                    .with_legacy_ed25519_pubkey(ed_pk);
                let _ = Horon::upgrade_to_pq(&path, &policy);
            }
        }
        let cfg = HoronConfig {
            semantic_dims: schema.horon_dims(),
            auto_compact_threshold: 0,
            wal_batch_size: 4096,
            ..HoronConfig::default()
        };
        let horon = Horon::open_with_config(&path, cfg)
            .map_err(|e| format!("failed to open custom Horon topology {:?}: {}", path, e))?;

        let mut cache = BTreeMap::new();
        if let Ok(keys) = horon.list("/entities") {
            for key in keys {
                if horon.is_auto_directory(&key) {
                    continue;
                }
                if let Ok(bytes) = horon.get(&key) {
                    if let Ok(ent) = serde_json::from_slice::<CustomEntity>(&bytes) {
                        cache.insert(ent.id.clone(), ent);
                    }
                }
            }
        }

        Ok(Self {
            path,
            origin,
            constellation_name,
            schema: Mutex::new(schema),
            horon: Mutex::new(horon),
            entity_cache: Mutex::new(cache),
            watermark: Mutex::new(None),
            signing_seed,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn schema(&self) -> CustomTopologySchema {
        self.schema.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn entity_count(&self) -> usize {
        self.entity_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn last_synced_gen(&self) -> Option<u64> {
        self.watermark
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|w| w.gen)
    }

    /// Upsert one entity directly into the Horon `.htt` cartridge and in-memory cache,
    /// enforcing windowed-stream retention if configured.
    pub fn upsert_entity(&self, entity: CustomEntity) -> Result<Vec<String>, String> {
        let schema = self.schema();
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        write_custom_entity_into(&guard, &schema, &entity)?;

        let mut cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.insert(entity.id.clone(), entity);

        let evicted = prune_windowed_locked(&guard, &mut cache, &schema)?;
        guard
            .flush()
            .map_err(|e| format!("horon flush failed: {}", e))?;
        Ok(evicted)
    }

    /// Delete one entity from the Horon `.htt` cartridge and cache.
    pub fn delete_entity(&self, entity_id: &str) -> Result<bool, String> {
        let mut cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let removed = cache.remove(entity_id);
        let key = removed
            .as_ref()
            .map(|e| e.horon_key())
            .unwrap_or_else(|| format!("/entities/{}", entity_id));
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let _ = guard.remove(&key);
        guard
            .flush()
            .map_err(|e| format!("horon flush failed: {}", e))?;
        Ok(removed.is_some())
    }

    /// Bulk-replace from authoritative ValKey snapshot (used when `gen` changed).
    pub fn sync_entities(&self, entities: Vec<CustomEntity>) -> Result<usize, String> {
        let schema = self.schema();
        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let mut cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());

        let incoming_ids: BTreeSet<String> = entities.iter().map(|e| e.id.clone()).collect();
        let stale_ids: Vec<String> = cache
            .keys()
            .filter(|id| !incoming_ids.contains(*id))
            .cloned()
            .collect();
        for sid in stale_ids {
            if let Some(old) = cache.remove(&sid) {
                let _ = guard.remove(&old.horon_key());
            }
        }

        let mut count = 0usize;
        for ent in entities {
            write_custom_entity_into(&guard, &schema, &ent)?;
            cache.insert(ent.id.clone(), ent);
            count += 1;
        }
        let _ = prune_windowed_locked(&guard, &mut cache, &schema)?;
        guard
            .flush()
            .map_err(|e| format!("horon flush failed: {}", e))?;
        Ok(count)
    }

    /// O(1) generation-gated sync from ValKey `{c}:gnode:topo:<name>`.
    pub fn sync_from_valkey(&self, conn: &mut Connection, tk: &str) -> Result<usize, String> {
        let meta_key = format!("{}:meta", tk);
        let vals: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(&meta_key)
            .arg("gen")
            .arg("ec")
            .query(conn)
            .map_err(|e| format!("HMGET {} failed: {}", meta_key, e))?;
        let wm = parse_wm(&vals);
        if let Some(cur) = wm {
            let guard = self.watermark.lock().unwrap_or_else(|e| e.into_inner());
            if *guard == Some(cur) && cur.gen > 0 {
                return Ok(self.entity_count());
            }
        }
        let entities_key = format!("{}:entities", tk);
        let raw_map: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(&entities_key)
            .query(conn)
            .map_err(|e| format!("HGETALL {} failed: {}", entities_key, e))?;
        let mut parsed = Vec::with_capacity(raw_map.len());
        for (_, raw) in raw_map {
            if let Ok(ent) = serde_json::from_str::<CustomEntity>(&raw) {
                parsed.push(ent);
            }
        }
        let n = self.sync_entities(parsed)?;
        if let Some(cur) = wm {
            if cur.gen > 0 {
                *self.watermark.lock().unwrap_or_else(|e| e.into_inner()) = Some(cur);
            }
        }
        Ok(n)
    }

    /// Async twin of [`sync_from_valkey`].
    pub async fn sync_from_valkey_async(
        &self,
        conn: &mut AsyncConnection,
        tk: &str,
    ) -> Result<usize, String> {
        let meta_key = format!("{}:meta", tk);
        let vals: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(&meta_key)
            .arg("gen")
            .arg("ec")
            .query_async(conn)
            .await
            .map_err(|e| format!("HMGET {} failed: {}", meta_key, e))?;
        let wm = parse_wm(&vals);
        if let Some(cur) = wm {
            let guard = self.watermark.lock().unwrap_or_else(|e| e.into_inner());
            if *guard == Some(cur) && cur.gen > 0 {
                return Ok(self.entity_count());
            }
        }
        let entities_key = format!("{}:entities", tk);
        let raw_map: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(&entities_key)
            .query_async(conn)
            .await
            .map_err(|e| format!("HGETALL {} failed: {}", entities_key, e))?;
        let mut parsed = Vec::with_capacity(raw_map.len());
        for (_, raw) in raw_map {
            if let Ok(ent) = serde_json::from_str::<CustomEntity>(&raw) {
                parsed.push(ent);
            }
        }
        let n = self.sync_entities(parsed)?;
        if let Some(cur) = wm {
            if cur.gen > 0 {
                *self.watermark.lock().unwrap_or_else(|e| e.into_inner()) = Some(cur);
            }
        }
        Ok(n)
    }

    pub fn advance_watermark_if_contiguous(&self, new_gen: u64, new_ec: u64) {
        let mut guard = self.watermark.lock().unwrap_or_else(|e| e.into_inner());
        match *guard {
            Some(prev)
                if new_gen > 0
                    && new_gen <= prev.gen.saturating_add(1)
                    && new_gen >= prev.gen =>
            {
                *guard = Some(CustomWatermark {
                    gen: new_gen,
                    ec: new_ec,
                });
            }
            _ => {
                *guard = None;
            }
        }
    }

    /// Execute `filter`, `stratified`, or `pareto` discovery on this custom topology
    /// with strict pre-limit tenant isolation and deterministic SHA3-256 `QueryReceipt`.
    pub fn discover(
        &self,
        caller_site_id: &str,
        req: &CustomDiscoverRequest,
    ) -> Result<Value, String> {
        let mode = req
            .mode
            .as_deref()
            .unwrap_or("filter")
            .trim()
            .to_ascii_lowercase();
        match mode.as_str() {
            "" | "filter" => self.discover_filter(caller_site_id, req),
            "stratified" => self.discover_horon_ranked(caller_site_id, req, false),
            "pareto" => self.discover_horon_ranked(caller_site_id, req, true),
            other => Err(format!(
                "invalid custom topology query mode '{}' (expected filter|stratified|pareto)",
                other
            )),
        }
    }

    fn discover_filter(
        &self,
        caller_site_id: &str,
        req: &CustomDiscoverRequest,
    ) -> Result<Value, String> {
        let schema = self.schema();
        let mut axis_bounds: Vec<(String, f64, f64)> = Vec::with_capacity(req.axes.len());
        for (dim, [lo_v, hi_v]) in &req.axes {
            let lo = schema.resolve_axis_value(dim, lo_v)?;
            let hi = schema.resolve_axis_value(dim, hi_v)?;
            if lo > hi {
                return Err(format!("invalid range for '{}': {} > {}", dim, lo, hi));
            }
            axis_bounds.push((dim.clone(), lo, hi));
        }

        let mut facet_filters: Vec<(String, Vec<String>)> = Vec::with_capacity(req.facets.len());
        for (facet, v) in &req.facets {
            let vals: Vec<String> = match v {
                Value::String(s) => vec![s.clone()],
                Value::Array(arr) => arr
                    .iter()
                    .filter_map(|x| x.as_str().map(|s| s.to_string()))
                    .collect(),
                _ => {
                    return Err(format!(
                        "facet '{}' filter must be a string or array of strings",
                        facet
                    ))
                }
            };
            facet_filters.push((facet.clone(), vals));
        }

        let cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let candidates_scanned = cache.len();
        let mut visible_ids: Vec<&str> = Vec::new();
        let mut matched: Vec<&CustomEntity> = Vec::new();

        for ent in cache.values() {
            if !ent.visible_to(caller_site_id, &self.constellation_name) {
                continue;
            }
            visible_ids.push(ent.id.as_str());

            let mut pass = true;
            for (dim, lo, hi) in &axis_bounds {
                match ent.axes.get(dim) {
                    Some(&v) if v >= *lo && v <= *hi => {}
                    _ => {
                        pass = false;
                        break;
                    }
                }
            }
            if !pass {
                continue;
            }

            for (facet, wanted) in &facet_filters {
                if wanted.is_empty() {
                    pass = false;
                    break;
                }
                let ok = ent
                    .facets
                    .get(facet)
                    .map(|have| wanted.iter().any(|w| have.iter().any(|h| h == w)))
                    .unwrap_or(false);
                if !ok {
                    pass = false;
                    break;
                }
            }
            if !pass {
                continue;
            }

            for name in &req.absent {
                if ent.axes.contains_key(name)
                    || ent.facets.get(name).map(|v| !v.is_empty()).unwrap_or(false)
                {
                    pass = false;
                    break;
                }
            }
            if pass {
                matched.push(ent);
            }
        }

        if let Some(lim) = req.limit {
            if lim > 0 && matched.len() > lim {
                matched.truncate(lim);
            }
        }

        let receipt = compute_custom_receipt(
            &schema.name,
            "filter",
            caller_site_id,
            &visible_ids,
            &matched.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        );

        let results: Vec<Value> = matched
            .into_iter()
            .map(|e| {
                json!({
                    "id": e.id,
                    "entity_type": e.entity_type,
                    "owner_site": e.owner_site,
                    "axes": e.axes,
                    "facets": e.facets,
                    "metadata": e.metadata,
                    "updated_ms": e.updated_ms,
                })
            })
            .collect();

        Ok(json!({
            "topology": schema.name,
            "mode": "filter",
            "lookup": "horon",
            "total_matches": results.len(),
            "candidates_scanned": candidates_scanned,
            "results": results,
            "receipt": receipt,
        }))
    }

    fn discover_horon_ranked(
        &self,
        caller_site_id: &str,
        req: &CustomDiscoverRequest,
        pareto: bool,
    ) -> Result<Value, String> {
        if req.filters.len() > MAX_CUSTOM_FILTERS {
            return Err(format!("too many filters (max {})", MAX_CUSTOM_FILTERS));
        }
        if req.objectives.len() > MAX_CUSTOM_OBJECTIVES {
            return Err(format!("too many objectives (max {})", MAX_CUSTOM_OBJECTIVES));
        }
        let schema = self.schema();
        let ordered = schema.ordered_index();

        let mut query = StratifiedQuery::new().prefix("/entities");
        for f in &req.filters {
            query = query.filter(f.to_meta_predicate()?);
        }
        for (facet, v) in &req.facets {
            if let Some(s) = v.as_str() {
                query = query.filter(MetaPredicate::eq(facet, s));
            }
        }
        for obj in &req.objectives {
            let dim_idx = resolve_custom_dim_index(&ordered, &obj.axis)?;
            let dir = obj
                .direction
                .as_deref()
                .unwrap_or("at_least")
                .trim()
                .to_ascii_lowercase();
            let target = FixedPoint::from_f64(parse_val_f64(&obj.target, "target")?);
            let weight = match &obj.weight {
                Some(w) => FixedPoint::from_f64(parse_val_f64(w, "weight")?),
                None => FixedPoint::from_int(1),
            };
            let mut ao = match dir.as_str() {
                "at_least" | "min" | "ge" | ">=" => AxisObjective::at_least(dim_idx, target, weight),
                "at_most" | "max" | "le" | "<=" => AxisObjective::at_most(dim_idx, target, weight),
                "exact" | "eq" | "==" | "=" => AxisObjective::exact(dim_idx, target, weight),
                other => return Err(format!("invalid objective direction '{}'", other)),
            };
            if let Some(cap) = &obj.hard_cap {
                let c = FixedPoint::from_f64(parse_val_f64(cap, "hard_cap")?);
                ao = ao.with_hard_cap(c);
            }
            query = query.objective(ao);
        }
        if let Some(norm) = &req.norm {
            query.norm = match norm.trim().to_ascii_lowercase().as_str() {
                "l1" | "sum" => AggregationNorm::L1,
                "l2" | "euclidean" => AggregationNorm::L2,
                "chebyshev" | "linf" | "l_inf" | "max" => AggregationNorm::Chebyshev,
                other => return Err(format!("invalid norm '{}'", other)),
            };
        }
        query.prefer_headroom = req.prefer_headroom;
        if let Some(lim) = req.limit {
            if lim > 0 {
                query.limit = Some(lim);
            }
        }

        let guard = self.horon.lock().unwrap_or_else(|e| e.into_inner());
        let is_operator = caller_site_id.is_empty() || caller_site_id == self.constellation_name;
        let resp = if is_operator {
            if pareto {
                guard
                    .pareto_frontier(&query)
                    .map_err(|e| format!("horon pareto_frontier failed: {}", e))?
            } else {
                guard
                    .query_stratified(&query)
                    .map_err(|e| format!("horon query_stratified failed: {}", e))?
            }
        } else {
            let own_vis = format!("tenant:{}", caller_site_id);
            let predicate = |key: &str| -> bool {
                match guard.get_meta(key) {
                    Ok(meta) => match meta.get("visibility").map(String::as_str) {
                        Some("public") => true,
                        Some(v) => v == own_vis,
                        None => false,
                    },
                    Err(_) => false,
                }
            };
            if pareto {
                guard
                    .store()
                    .pareto_frontier_filtered(&query, predicate)
                    .map_err(|e| format!("horon pareto_frontier_filtered failed: {}", e))?
            } else {
                guard
                    .store()
                    .query_stratified_filtered(&query, predicate)
                    .map_err(|e| format!("horon query_stratified_filtered failed: {}", e))?
            }
        };

        let cache = self.entity_cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut results = Vec::with_capacity(resp.candidates.len());
        for c in &resp.candidates {
            let id = c.key.strip_prefix("/entities/").unwrap_or(&c.key);
            let ent = cache.get(id);
            results.push(json!({
                "id": ent.map(|e| e.id.as_str()).unwrap_or(id),
                "entity_type": ent.map(|e| e.entity_type.as_str()).unwrap_or(""),
                "axes": ent.map(|e| json!(e.axes)).unwrap_or_else(|| json!({})),
                "facets": ent.map(|e| json!(e.facets)).unwrap_or_else(|| json!({})),
                "metadata": ent.map(|e| e.metadata.clone()).unwrap_or_else(|| json!({})),
                "satisfies_all": c.satisfies_all(),
                "shortfall": c.shortfall_score.to_f64(),
                "headroom": c.headroom_score.to_f64(),
            }));
        }

        let mode_label = if pareto { "pareto" } else { "stratified" };
        Ok(json!({
            "topology": schema.name,
            "mode": mode_label,
            "lookup": "horon",
            "total_matches": results.len(),
            "candidates_scanned": resp.receipt.candidates_scanned,
            "stage1_candidates": resp.receipt.candidates_passed_stage1,
            "candidates_feasible": resp.receipt.candidates_feasible,
            "results": results,
            "receipt": {
                "receipt_hash": hex::encode(resp.receipt.receipt_digest),
                "query_hash": hex::encode(resp.receipt.query_hash),
                "candidate_set_hash": hex::encode(resp.receipt.candidate_set_hash),
                "result_hash": hex::encode(resp.receipt.result_hash),
            }
        }))
    }

    /// Compact, seal epoch, verify `fsck`, and emit a dual Ed25519 + hybrid ML-DSA-65
    /// signed checkpoint for this custom topology's `.htt` cartridge.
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
                "refusing to checkpoint unhealthy custom topology {:?}: {:?}",
                self.path, fsck.issues
            ));
        }
        let next_seq = HoronReader::open(&self.path)
            .map_err(|e| format!("horon reader open failed: {}", e))?
            .next_seq();
        let payload = std::fs::read(&self.path)
            .map_err(|e| format!("read {:?}: {}", self.path, e))?;

        let cp = SignedCheckpoint::sign(&self.origin, epoch, next_seq, &payload, &self.signing_seed);
        let pq_kp = PqSigningKeypair::derive_from_ed25519(
            self.signing_seed,
            format!("custom-topo-checkpoint:{}", self.origin).as_bytes(),
        );
        let pq_cp = guard
            .seal_pq_checkpoint(&self.origin, &pq_kp, None)
            .map_err(|e| format!("horon seal_pq_checkpoint failed: {}", e))?;
        let ed_sig = sign_full_ed25519(&self.signing_seed, &payload);
        let pq_sig = sign_full_hybrid_pqc(&pq_kp.to_hybrid_seed(), &payload)
            .map_err(|e| format!("horon sign_full_hybrid_pqc failed: {}", e))?;
        let x_sig = format!("{}, {}", ed_sig, pq_sig);
        let ed_pk = ed25519_dalek::SigningKey::from_bytes(&self.signing_seed)
            .verifying_key()
            .to_bytes();

        let mut bundle = TopologyCheckpointBundle {
            origin: cp.origin.clone(),
            epoch: cp.epoch,
            next_seq: cp.next_seq,
            file_bytes: cp.file_bytes,
            sha256: hex::encode(cp.sha256),
            public_key_hex: hex::encode(ed_pk),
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
            format!("custom-topo-checkpoint:{}", self.origin).as_bytes(),
        );
        let hybrid_pk = crate::pq_crypto::hybrid_public_from_seed(&hybrid_seed);
        let hybrid_sig = crate::pq_crypto::hybrid_sign(&hybrid_seed, &bundle.pq_transcript())?;
        bundle.pq_public_key_hex = hex::encode(&hybrid_pk);
        bundle.pq_signature_hex = hex::encode(&hybrid_sig);
        Ok(bundle)
    }
}

fn parse_val_f64(v: &Value, field: &str) -> Result<f64, String> {
    match v {
        Value::Number(n) => n
            .as_f64()
            .filter(|x| x.is_finite())
            .ok_or_else(|| format!("non-finite number for '{}'", field)),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|x| x.is_finite())
            .ok_or_else(|| format!("invalid number '{}' for '{}'", s, field)),
        _ => Err(format!("'{}' must be a number or numeric string", field)),
    }
}

fn resolve_custom_dim_index(
    ordered: &BTreeMap<String, usize>,
    axis: &str,
) -> Result<usize, String> {
    if let Some(&idx) = ordered.get(axis) {
        return Ok(idx);
    }
    if let Ok(n) = axis.parse::<usize>() {
        if n < MESH_AXIS_BASE + MAX_CUSTOM_ORDERED_DIMS {
            return Ok(n);
        }
    }
    Err(format!(
        "unknown ordered axis '{}' (available: {:?})",
        axis,
        ordered.keys().collect::<Vec<_>>()
    ))
}

fn parse_wm(vals: &[Option<String>]) -> Option<CustomWatermark> {
    let gen = vals.first()?.as_deref()?.parse::<u64>().ok()?;
    let ec = vals
        .get(1)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    Some(CustomWatermark { gen, ec })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Enforce `RetentionPolicy::WindowedStream { max_entries, ttl_ms }` inside Horon + cache.
fn prune_windowed_locked(
    horon: &Horon,
    cache: &mut BTreeMap<String, CustomEntity>,
    schema: &CustomTopologySchema,
) -> Result<Vec<String>, String> {
    let (max_entries, ttl_ms) = match schema.retention {
        RetentionPolicy::Spatial => return Ok(Vec::new()),
        RetentionPolicy::WindowedStream {
            max_entries,
            ttl_ms,
        } => (max_entries, ttl_ms),
    };
    let now = now_ms();
    let mut evicted = Vec::new();

    if ttl_ms > 0 {
        let cutoff = now.saturating_sub(ttl_ms);
        let expired: Vec<String> = cache
            .values()
            .filter(|e| e.updated_ms > 0 && e.updated_ms < cutoff)
            .map(|e| e.id.clone())
            .collect();
        for id in expired {
            if let Some(old) = cache.remove(&id) {
                let _ = horon.remove(&old.horon_key());
                evicted.push(id);
            }
        }
    }

    if max_entries > 0 && cache.len() > max_entries {
        let mut by_age: Vec<(u64, String)> = cache
            .values()
            .map(|e| (e.updated_ms, e.id.clone()))
            .collect();
        by_age.sort();
        let excess = cache.len() - max_entries;
        for (_, id) in by_age.into_iter().take(excess) {
            if let Some(old) = cache.remove(&id) {
                let _ = horon.remove(&old.horon_key());
                evicted.push(id);
            }
        }
    }
    Ok(evicted)
}

fn compute_custom_receipt(
    topo_name: &str,
    mode: &str,
    caller_site_id: &str,
    visible_ids: &[&str],
    result_ids: &[&str],
) -> Value {
    let mut h_cand = Sha3_256::new();
    h_cand.update(b"gnode-custom-cand-v1|");
    h_cand.update(topo_name.as_bytes());
    for id in visible_ids {
        h_cand.update(b"|");
        h_cand.update(id.as_bytes());
    }
    let cand_hash = hex::encode(h_cand.finalize());

    let mut h_rcpt = Sha3_256::new();
    h_rcpt.update(b"gnode-custom-receipt-v1|");
    h_rcpt.update(topo_name.as_bytes());
    h_rcpt.update(b"|");
    h_rcpt.update(mode.as_bytes());
    h_rcpt.update(b"|");
    h_rcpt.update(caller_site_id.as_bytes());
    h_rcpt.update(b"|");
    h_rcpt.update(cand_hash.as_bytes());
    for id in result_ids {
        h_rcpt.update(b"|");
        h_rcpt.update(id.as_bytes());
    }
    let receipt_hash = hex::encode(h_rcpt.finalize());

    json!({
        "receipt_hash": receipt_hash,
        "candidate_set_hash": cand_hash,
        "visible_candidates": visible_ids.len(),
        "result_count": result_ids.len(),
        "hash_alg": "sha3-256",
    })
}

// ───────────────────── Process-wide Custom Topology Cache ──────────────────

lazy_static! {
    static ref CUSTOM_SIGNING_SEED: [u8; 32] = load_or_generate_signing_seed();
    static ref CUSTOM_PROJECTIONS: Mutex<HashMap<(PathBuf, String, String), Arc<CustomHoronTopology>>> =
        Mutex::new(HashMap::new());
}

/// ValKey key helpers for custom topologies under `{c}:gnode:topo:*`.
pub fn custom_index_key(constellation: &str) -> String {
    format!("{{{}}}:gnode:topo:custom:index", constellation)
}

pub fn custom_topology_key(constellation: &str, name: &str) -> String {
    format!("{{{}}}:gnode:topo:{}", constellation, name)
}

pub fn custom_htt_path(dir: &Path, constellation: &str, name: &str) -> PathBuf {
    let safe_c: String = constellation
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    dir.join(format!("{}-topo-{}.htt", safe_c, name))
}

/// Open (or fetch cached) persistent [`CustomHoronTopology`] for `(constellation, schema.name)`.
pub fn get_or_open_custom(
    constellation: &str,
    schema: CustomTopologySchema,
) -> Result<Arc<CustomHoronTopology>, String> {
    let dir = crate::integration::handlers::horon_mesh::projection_dir();
    let cache_key = (dir.clone(), constellation.to_string(), schema.name.clone());
    let mut map = CUSTOM_PROJECTIONS.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = map.get(&cache_key) {
        return Ok(Arc::clone(existing));
    }
    let path = custom_htt_path(&dir, constellation, &schema.name);
    let proj = Arc::new(CustomHoronTopology::open(
        path,
        constellation,
        schema,
        *CUSTOM_SIGNING_SEED,
    )?);
    map.insert(cache_key, Arc::clone(&proj));
    Ok(proj)
}

/// Evict cached custom topology handle (releases `.htt` file lock).
pub fn evict_custom(constellation: &str, name: &str) {
    let dir = crate::integration::handlers::horon_mesh::projection_dir();
    let cache_key = (dir, constellation.to_string(), name.to_string());
    let mut map = CUSTOM_PROJECTIONS.lock().unwrap_or_else(|e| e.into_inner());
    map.remove(&cache_key);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn users_actions_and_logs_anomalies_custom_topologies_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let seed = [0x5Au8; 32];

        // 1. `users` spatial topology (behavioral clustering + tenant isolation)
        let mut trust_vocab = BTreeMap::new();
        trust_vocab.insert("untrusted".into(), 0.1);
        trust_vocab.insert("verified".into(), 0.7);
        trust_vocab.insert("operator".into(), 1.0);
        let users_schema = CustomTopologySchema {
            name: "users".into(),
            description: "Spatial user trust & activity topology".into(),
            dimensions: vec![
                CustomDimensionDef {
                    name: "trust".into(),
                    kind: DimensionKind::Ordered,
                    values: trust_vocab,
                    description: "Trust score".into(),
                },
                CustomDimensionDef {
                    name: "activity".into(),
                    kind: DimensionKind::Ordered,
                    values: BTreeMap::new(),
                    description: "Normalized activity rate".into(),
                },
                CustomDimensionDef {
                    name: "role".into(),
                    kind: DimensionKind::Categorical,
                    values: BTreeMap::new(),
                    description: "User roles".into(),
                },
            ],
            retention: RetentionPolicy::Spatial,
            owner_site: "geodineum".into(),
            created_ms: 1,
        };
        let users = CustomHoronTopology::open(
            dir.path().join("users.htt"),
            "geodineum",
            users_schema,
            seed,
        )
        .unwrap();
        users
            .upsert_entity(CustomEntity {
                id: "u-alice".into(),
                entity_type: "user".into(),
                owner_site: "site_a".into(),
                visibility: "public".into(),
                axes: BTreeMap::from([("trust".into(), 0.9), ("activity".into(), 0.8)]),
                facets: BTreeMap::from([("role".into(), vec!["editor".into(), "admin".into()])]),
                metadata: json!({"locale": "nl"}),
                updated_ms: 100,
            })
            .unwrap();
        users
            .upsert_entity(CustomEntity {
                id: "u-secret-b".into(),
                entity_type: "user".into(),
                owner_site: "site_b".into(),
                visibility: "private".into(),
                axes: BTreeMap::from([("trust".into(), 0.95), ("activity".into(), 0.9)]),
                facets: BTreeMap::from([("role".into(), vec!["admin".into()])]),
                metadata: json!({}),
                updated_ms: 101,
            })
            .unwrap();

        // Site A must see u-alice, never site_b's private u-secret-b
        let res = users
            .discover(
                "site_a",
                &CustomDiscoverRequest {
                    mode: Some("filter".into()),
                    facets: BTreeMap::from([("role".into(), json!(["admin"]))]),
                    axes: BTreeMap::from([("trust".into(), [json!("verified"), json!("operator")])]),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(res["total_matches"], 1);
        assert_eq!(res["results"][0]["id"], "u-alice");
        assert_eq!(res["receipt"]["receipt_hash"].as_str().unwrap().len(), 64);

        // 2. `actions` topology with exact Pareto multi-objective ranking
        let actions_schema = CustomTopologySchema {
            name: "actions".into(),
            description: "Operational action risk vs impact frontier".into(),
            dimensions: vec![
                CustomDimensionDef {
                    name: "risk".into(),
                    kind: DimensionKind::Ordered,
                    values: BTreeMap::new(),
                    description: "Lower is safer".into(),
                },
                CustomDimensionDef {
                    name: "impact".into(),
                    kind: DimensionKind::Ordered,
                    values: BTreeMap::new(),
                    description: "Higher is better".into(),
                },
            ],
            retention: RetentionPolicy::Spatial,
            owner_site: "geodineum".into(),
            created_ms: 1,
        };
        let actions = CustomHoronTopology::open(
            dir.path().join("actions.htt"),
            "geodineum",
            actions_schema,
            seed,
        )
        .unwrap();
        for (id, risk, impact) in [
            ("act-safe-high", 0.1, 0.9),
            ("act-risky-low", 0.9, 0.2), // dominated!
            ("act-zero-risk", 0.01, 0.5),
        ] {
            actions
                .upsert_entity(CustomEntity {
                    id: id.into(),
                    entity_type: "action".into(),
                    owner_site: "geodineum".into(),
                    visibility: "public".into(),
                    axes: BTreeMap::from([("risk".into(), risk), ("impact".into(), impact)]),
                    facets: BTreeMap::new(),
                    metadata: json!({}),
                    updated_ms: 100,
                })
                .unwrap();
        }
        let pareto = actions
            .discover(
                "geodineum",
                &CustomDiscoverRequest {
                    mode: Some("pareto".into()),
                    objectives: vec![
                        ObjectiveSpec {
                            axis: "risk".into(),
                            direction: Some("at_most".into()),
                            target: json!(0.0),
                            weight: Some(json!(1.0)),
                            hard_cap: None,
                        },
                        ObjectiveSpec {
                            axis: "impact".into(),
                            direction: Some("at_least".into()),
                            target: json!(1.0),
                            weight: Some(json!(1.0)),
                            hard_cap: None,
                        },
                    ],
                    ..Default::default()
                },
            )
            .unwrap();
        let ids: Vec<&str> = pareto["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["id"].as_str().unwrap())
            .collect();
        assert!(ids.contains(&"act-safe-high"));
        assert!(ids.contains(&"act-zero-risk"));
        assert!(
            !ids.contains(&"act-risky-low"),
            "dominated action excluded from Pareto frontier"
        );

        // 3. `logs-anomalies` windowed-stream topology (bounded window pruning + PQ checkpoint)
        let logs_schema = CustomTopologySchema {
            name: "logs-anomalies".into(),
            description: "Distilled sliding-window log anomaly feature vectors".into(),
            dimensions: vec![CustomDimensionDef {
                name: "anomaly_score".into(),
                kind: DimensionKind::Ordered,
                values: BTreeMap::new(),
                description: "GeoV/Horon anomaly score".into(),
            }],
            retention: RetentionPolicy::WindowedStream {
                max_entries: 3,
                ttl_ms: 0,
            },
            owner_site: "geodineum".into(),
            created_ms: 1,
        };
        let logs = CustomHoronTopology::open(
            dir.path().join("logs-anomalies.htt"),
            "geodineum",
            logs_schema,
            seed,
        )
        .unwrap();
        for i in 1..=5u64 {
            logs.upsert_entity(CustomEntity {
                id: format!("win-{}", i),
                entity_type: "log_window".into(),
                owner_site: "geodineum".into(),
                visibility: "public".into(),
                axes: BTreeMap::from([("anomaly_score".into(), (i as f64) * 0.18)]),
                facets: BTreeMap::from([("node".into(), vec!["aesir".into()])]),
                metadata: json!({"window_seq": i}),
                updated_ms: 1000 + i,
            })
            .unwrap();
        }
        assert_eq!(logs.entity_count(), 3, "windowed_stream must cap at max_entries=3");
        let cp = logs.export_signed_checkpoint().unwrap();
        assert!(cp.verify_pq(), "hybrid Ed25519 + ML-DSA-65 checkpoint must verify");
    }
}
