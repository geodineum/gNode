//! End-to-end tests for gNode's native `horon 0.19.0` mesh orchestrator:
//! 1. Two-stage stratified Q64.64 SLA discovery + replayable SHA3-256 receipts
//! 2. Exact multi-objective Pareto non-dominated frontier
//! 3. Strict tenant visibility isolation (zero leakage in results OR receipt digests)
//! 4. Signed Ed25519 C2SP checkpoints + zero-credential `HoronPuller` edge mirror replay
//! 5. Speculative dry-run `topology_what_if` simulation with guaranteed zero live mutation

use std::collections::BTreeMap;

use gnode::horon_mesh::{
    FilterSpec, HoronTopologyProjection, MeshEntity, MeshQueryParams, ObjectiveSpec,
    WhatIfMutation,
};
use gnode::integration::tenant_guard;
use horon::{
    Ed25519Verifier, GetResponse, HeadResponse, Horon, HoronError, HoronPuller, HoronResult,
    HttpRangeTransport, ReplicaVerifier, SignedCheckpoint,
};
use serde_json::{json, Value};

fn entity(
    id: &str,
    shape: &str,
    meta: &[(&str, &str)],
    axes: &[(&str, Value)],
) -> MeshEntity {
    let mut metadata = BTreeMap::new();
    for (k, v) in meta {
        metadata.insert((*k).to_string(), (*v).to_string());
    }
    let mut axis_map = BTreeMap::new();
    for (k, v) in axes {
        axis_map.insert((*k).to_string(), v.clone());
    }
    MeshEntity {
        id: id.to_string(),
        shape: shape.to_string(),
        environment: "production".to_string(),
        metadata,
        axes: axis_map,
        of: None,
        on: None,
    }
}

fn sample_fleet() -> Vec<MeshEntity> {
    vec![
        // Meets all EU TDX + 80 GB VRAM + <=50ms + <=0.02 cost, huge headroom
        entity(
            "gpu-eu-tdx-1",
            "3.3",
            &[
                ("domain", "inference"),
                ("region", "eu-central"),
                ("tee", "tdx"),
                ("model_family", "llama-70b"),
            ],
            &[
                ("health", json!("1")),
                ("load", json!("0.20")),
                ("vram_gb", json!("160")),
                ("latency_ms", json!("28")),
                ("cost_per_unit", json!("0.015")),
                ("uptime_pct", json!("99.95")),
            ],
        ),
        // Meets all EU TDX SLAs, slightly higher latency & lower cost (Pareto trade-off!)
        entity(
            "gpu-eu-tdx-2",
            "3.3",
            &[
                ("domain", "inference"),
                ("region", "eu-central"),
                ("tee", "tdx"),
                ("model_family", "llama-70b"),
            ],
            &[
                ("health", json!("1")),
                ("load", json!("0.35")),
                ("vram_gb", json!("96")),
                ("latency_ms", json!("42")),
                ("cost_per_unit", json!("0.009")),
                ("uptime_pct", json!("99.90")),
            ],
        ),
        // Strictly dominated by gpu-eu-tdx-1 on both latency (48 > 28) and cost (0.019 > 0.015)
        entity(
            "gpu-eu-tdx-dominated",
            "3.3",
            &[
                ("domain", "inference"),
                ("region", "eu-central"),
                ("tee", "tdx"),
                ("model_family", "llama-70b"),
            ],
            &[
                ("health", json!("1")),
                ("load", json!("0.65")),
                ("vram_gb", json!("80")),
                ("latency_ms", json!("48")),
                ("cost_per_unit", json!("0.019")),
                ("uptime_pct", json!("99.50")),
            ],
        ),
        // Fails Stage-1 categorical predicate (no TEE) even though super cheap/fast
        entity(
            "gpu-eu-bare",
            "3.3",
            &[
                ("domain", "inference"),
                ("region", "eu-central"),
                ("tee", "none"),
                ("model_family", "llama-70b"),
            ],
            &[
                ("health", json!("1")),
                ("load", json!("0.05")),
                ("vram_gb", json!("256")),
                ("latency_ms", json!("12")),
                ("cost_per_unit", json!("0.003")),
            ],
        ),
        // Private tenant sites (shape 3.1) — must never leak across tenants
        entity(
            "site_alpha",
            "3.1",
            &[("url", "https://alpha.example"), ("tier", "pro")],
            &[("health", json!("1")), ("load", json!("0.1"))],
        ),
        entity(
            "site_beta",
            "3.1",
            &[("url", "https://beta.example"), ("tier", "secret")],
            &[("health", json!("1")), ("load", json!("0.1"))],
        ),
    ]
}

#[test]
fn stratified_and_pareto_discovery_produce_deterministic_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let seed = [0x42u8; 32];
    let proj = HoronTopologyProjection::open(
        dir.path().join("topology.htt"),
        "gnode/geodineum/topology.htt",
        seed,
    )
    .unwrap();
    proj.sync_entities(&sample_fleet()).unwrap();

    // 1. Stratified discovery: Stage-1 (region=eu-central, tee=tdx) + Stage-2 Q64.64 SLA
    let q = MeshQueryParams {
        shape: Some("3.3".to_string()),
        environment: Some("production".to_string()),
        filters: vec![
            FilterSpec {
                key: "region".into(),
                op: "eq".into(),
                value: Some("eu-central".into()),
                values: vec![],
            },
            FilterSpec {
                key: "tee".into(),
                op: "eq".into(),
                value: Some("tdx".into()),
                values: vec![],
            },
        ],
        objectives: vec![
            ObjectiveSpec {
                axis: "vram_gb".into(),
                direction: Some("at_least".into()),
                target: json!("80"),
                weight: Some(json!("2")),
                hard_cap: None,
            },
            ObjectiveSpec {
                axis: "latency_ms".into(),
                direction: Some("at_most".into()),
                target: json!("50"),
                weight: Some(json!("1")),
                hard_cap: None,
            },
            ObjectiveSpec {
                axis: "cost_per_unit".into(),
                direction: Some("at_most".into()),
                target: json!("0.02"),
                weight: Some(json!("100")),
                hard_cap: None,
            },
        ],
        norm: Some("l1".into()),
        prefer_headroom: true,
        limit: Some(3),
        entities: None,
    };

    let res = proj.stratified_discover("geodineum", &q).unwrap();
    let rows = res["results"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "non-TDX node excluded by Stage-1 filter");
    assert_eq!(rows[0]["entity_id"], "gpu-eu-tdx-1", "highest headroom wins Top-1");
    assert_eq!(rows[0]["satisfies_all"], true);
    assert_eq!(rows[0]["shortfall_score"], "0");
    assert_eq!(res["receipt"]["stage1_candidates"], 3);
    let receipt_hash_1 = res["receipt"]["receipt_hash"].as_str().unwrap().to_string();
    assert_eq!(receipt_hash_1.len(), 64);

    // Release writer lock, reopen from disk, and replay: SHA3-256 receipt must be bit-identical
    drop(proj);
    let reopened = HoronTopologyProjection::open(
        dir.path().join("topology.htt"),
        "gnode/geodineum/topology.htt",
        seed,
    )
    .unwrap();
    let res2 = reopened.stratified_discover("geodineum", &q).unwrap();
    assert_eq!(
        res2["receipt"]["receipt_hash"].as_str().unwrap(),
        receipt_hash_1
    );
    let proj = reopened;

    // 2. Exact Pareto frontier on latency_ms vs cost_per_unit (both AtMost)
    let pq = MeshQueryParams {
        shape: Some("3.3".into()),
        environment: Some("production".into()),
        filters: vec![FilterSpec {
            key: "tee".into(),
            op: "eq".into(),
            value: Some("tdx".into()),
            values: vec![],
        }],
        objectives: vec![
            ObjectiveSpec {
                axis: "latency_ms".into(),
                direction: Some("at_most".into()),
                target: json!("0"),
                weight: Some(json!("1")),
                hard_cap: None,
            },
            ObjectiveSpec {
                axis: "cost_per_unit".into(),
                direction: Some("at_most".into()),
                target: json!("0"),
                weight: Some(json!("1")),
                hard_cap: None,
            },
        ],
        norm: Some("l1".into()),
        prefer_headroom: false,
        limit: None,
        entities: None,
    };
    let pareto = proj.pareto_discover("geodineum", &pq).unwrap();
    let frontier_ids: Vec<&str> = pareto["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["entity_id"].as_str().unwrap())
        .collect();
    assert!(frontier_ids.contains(&"gpu-eu-tdx-1"));
    assert!(frontier_ids.contains(&"gpu-eu-tdx-2"));
    assert!(
        !frontier_ids.contains(&"gpu-eu-tdx-dominated"),
        "strictly dominated candidate must not appear on Pareto frontier: {:?}",
        frontier_ids
    );
}

#[test]
fn tenant_isolation_holds_in_results_and_receipt_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let proj = HoronTopologyProjection::open(
        dir.path().join("topology.htt"),
        "gnode/geodineum/topology.htt",
        [0x11u8; 32],
    )
    .unwrap();
    proj.sync_entities(&sample_fleet()).unwrap();

    let all_sites = MeshQueryParams {
        shape: Some("3.1".into()),
        ..Default::default()
    };

    // Operator sees both site_alpha and site_beta
    let op_res = proj.stratified_discover("geodineum", &all_sites).unwrap();
    assert_eq!(op_res["total_matches"], 2);

    // site_alpha sees ONLY itself — never site_beta
    let a_before = proj.stratified_discover("site_alpha", &all_sites).unwrap();
    assert_eq!(a_before["total_matches"], 1);
    assert_eq!(a_before["results"][0]["entity_id"], "site_alpha");
    let a_receipt_before = a_before["receipt"]["receipt_hash"].as_str().unwrap().to_string();

    // Mutate site_beta's load & metadata: site_alpha's receipt hash MUST NOT change!
    proj.upsert_entity(&entity(
        "site_beta",
        "3.1",
        &[("url", "https://mutated-beta.example"), ("tier", "enterprise")],
        &[("health", json!("0.5")), ("load", json!("0.99"))],
    ))
    .unwrap();

    let a_after = proj.stratified_discover("site_alpha", &all_sites).unwrap();
    assert_eq!(
        a_after["receipt"]["receipt_hash"].as_str().unwrap(),
        a_receipt_before,
        "another tenant's mutations must never perturb this tenant's receipt digest"
    );

    // Tenant guard refuses operator-only orchestration commands in all spellings
    for cmd in [
        "topology_checkpoint",
        "TOPOLOGY_CHECKPOINT",
        "topology_what_if",
        "TOPOLOGY_WHAT_IF",
        "constellation_status",
        "CONSTELLATION_STATUS",
    ] {
        assert!(
            tenant_guard::refusal("site_alpha", cmd, &json!({})).is_some(),
            "tenant must be refused {}",
            cmd
        );
    }
    // Tenants ARE allowed to call stratified_discover and pareto_discover (filtered inside projection)
    assert!(tenant_guard::refusal("site_alpha", "stratified_discover", &json!({})).is_none());
    assert!(tenant_guard::refusal("site_alpha", "pareto_discover", &json!({})).is_none());
}

/// In-memory HTTPS transport stub simulating an edge node pulling `topology.htt`
/// with zero ValKey credentials — authenticated strictly via Ed25519 signature.
struct SignedFileTransport {
    bytes: Vec<u8>,
    signature: String,
}

impl HttpRangeTransport for SignedFileTransport {
    fn head(&self, _url: &str) -> HoronResult<HeadResponse> {
        Ok(HeadResponse {
            content_length: Some(self.bytes.len() as u64),
            etag: Some("\"v1\"".to_string()),
            accepts_ranges: true,
        })
    }

    fn get_range(
        &self,
        _url: &str,
        start: Option<u64>,
        _if_match: Option<&str>,
    ) -> HoronResult<GetResponse> {
        match start {
            None => Ok(GetResponse {
                status: 200,
                etag: Some("\"v1\"".to_string()),
                content_range_start: None,
                total_length: Some(self.bytes.len() as u64),
                body: self.bytes.clone(),
                signature: Some(self.signature.clone()),
            }),
            Some(off) => {
                let s = off as usize;
                if s >= self.bytes.len() {
                    return Err(HoronError::InvalidOperation("range out of bounds".into()));
                }
                Ok(GetResponse {
                    status: 206,
                    etag: Some("\"v1\"".to_string()),
                    content_range_start: Some(off),
                    total_length: Some(self.bytes.len() as u64),
                    body: self.bytes[s..].to_vec(),
                    signature: Some(self.signature.clone()),
                })
            }
        }
    }
}

#[test]
fn signed_checkpoint_and_zero_credential_edge_mirror_replay_identical_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let seed = [0x99u8; 32];
    let proj = HoronTopologyProjection::open(
        dir.path().join("master-topology.htt"),
        "gnode/geodineum/topology.htt",
        seed,
    )
    .unwrap();
    proj.sync_entities(&sample_fleet()).unwrap();

    // 1. Export Ed25519 C2SP-style signed checkpoint
    let bundle = proj.export_signed_checkpoint().unwrap();
    assert_eq!(bundle.fsck_status, "ok");
    assert!(bundle.epoch >= 1);
    assert!(bundle.x_horon_signature.starts_with("ed25519="));

    // 2. Parse and verify C2SP checkpoint note independently using ONLY the public key
    let parsed_cp = SignedCheckpoint::from_note(&bundle.note).unwrap();
    let verifier = Ed25519Verifier::from_hex(&bundle.public_key_hex).unwrap();
    let master_bytes = std::fs::read(&bundle.path).unwrap();
    parsed_cp
        .verify(
            &bundle.origin,
            &verifier.public_key_bytes(),
            &master_bytes,
            bundle.epoch,
            bundle.next_seq,
        )
        .expect("Ed25519 checkpoint must verify strictly against file bytes");
    verifier
        .verify_full(&master_bytes, None, Some(&bundle.x_horon_signature))
        .expect("X-Horon-Signature must verify strictly");

    // 3. Zero-credential edge worker pulls the signed `.htt` mirror via HoronPuller
    let mirror_path = dir.path().join("edge-mirror.htt");
    let transport = SignedFileTransport {
        bytes: master_bytes,
        signature: bundle.x_horon_signature.clone(),
    };
    let mut puller = HoronPuller::with_transport(
        "https://mesh.example/geodineum/topology.htt",
        &mirror_path,
        transport,
    )
    .with_verifier(verifier)
    .with_require_https(true);
    puller.pull_once().expect("signed edge mirror pull must succeed");

    // 4. Replay the exact same stratified query on the zero-credential edge mirror
    let q = MeshQueryParams {
        shape: Some("3.3".into()),
        filters: vec![FilterSpec {
            key: "tee".into(),
            op: "eq".into(),
            value: Some("tdx".into()),
            values: vec![],
        }],
        objectives: vec![ObjectiveSpec {
            axis: "vram_gb".into(),
            direction: Some("at_least".into()),
            target: json!("80"),
            weight: Some(json!("1")),
            hard_cap: None,
        }],
        ..Default::default()
    };
    let master_res = proj.stratified_discover("geodineum", &q).unwrap();

    let edge_horon = Horon::open(&mirror_path).unwrap();
    let edge_resp = edge_horon.query_stratified(&q.build_query().unwrap()).unwrap();
    let edge_receipt_hex = edge_resp.receipt.digest_hex();

    assert_eq!(
        edge_receipt_hex,
        master_res["receipt"]["receipt_hash"].as_str().unwrap(),
        "zero-credential edge mirror must compute bit-identical SHA3-256 query receipt"
    );
}

#[test]
fn what_if_simulation_computes_routing_diff_without_mutating_live_topology() {
    let dir = tempfile::tempdir().unwrap();
    let proj = HoronTopologyProjection::open(
        dir.path().join("live-topology.htt"),
        "gnode/geodineum/topology.htt",
        [0x77u8; 32],
    )
    .unwrap();
    proj.sync_entities(&sample_fleet()).unwrap();

    let q = MeshQueryParams {
        shape: Some("3.3".into()),
        filters: vec![FilterSpec {
            key: "tee".into(),
            op: "eq".into(),
            value: Some("tdx".into()),
            values: vec![],
        }],
        objectives: vec![
            ObjectiveSpec {
                axis: "health".into(),
                direction: Some("at_least".into()),
                target: json!("1"),
                weight: Some(json!("10")),
                hard_cap: None,
            },
            ObjectiveSpec {
                axis: "vram_gb".into(),
                direction: Some("at_least".into()),
                target: json!("80"),
                weight: Some(json!("1")),
                hard_cap: None,
            },
        ],
        ..Default::default()
    };

    let live_before = proj.stratified_discover("geodineum", &q).unwrap();
    assert_eq!(live_before["results"][0]["entity_id"], "gpu-eu-tdx-1");

    // Simulate draining gpu-eu-tdx-1 AND adding a new 256 GB standby node
    let sim = proj
        .simulate_what_if(
            "geodineum",
            &q,
            "stratified",
            &[
                WhatIfMutation::Drain {
                    entity_id: "gpu-eu-tdx-1".into(),
                },
                WhatIfMutation::Upsert {
                    entity: entity(
                        "gpu-eu-tdx-standby",
                        "3.3",
                        &[("region", "eu-central"), ("tee", "tdx")],
                        &[("health", json!("1")), ("vram_gb", json!("256"))],
                    ),
                },
            ],
        )
        .unwrap();

    assert_eq!(sim["live_mutated"], false);
    assert_eq!(sim["diff"]["top1_changed"], true);
    assert_eq!(sim["diff"]["baseline_top1"], "gpu-eu-tdx-1");
    assert_eq!(sim["diff"]["simulated_top1"], "gpu-eu-tdx-standby");
    assert!(sim["diff"]["added"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "gpu-eu-tdx-standby"));

    // Verify live topology is 100% untouched (identical Top-1 and SHA3-256 receipt!)
    let live_after = proj.stratified_discover("geodineum", &q).unwrap();
    assert_eq!(live_after["results"][0]["entity_id"], "gpu-eu-tdx-1");
    assert_eq!(
        live_after["receipt"]["receipt_hash"],
        live_before["receipt"]["receipt_hash"],
        "live topology must be completely unaffected by speculative what-if simulation"
    );

    // Query DoS guard: > 64 filters rejected cleanly
    let mut too_many = MeshQueryParams::default();
    for i in 0..65 {
        too_many.filters.push(FilterSpec {
            key: format!("k{}", i),
            op: "present".into(),
            value: None,
            values: vec![],
        });
    }
    assert!(too_many.build_query().is_err());
}
