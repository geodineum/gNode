//! `register_service`, `deregister_service` and `geometric_discover` on the one topology,
//! both lanes, on a real ValKey (SPEC-ONE-TOPOLOGY §4, §13.3).
//!
//!   valkey-server --port 6391 --save "" --daemonize yes
//!   GNODE_TEST_VALKEY_URL=redis://127.0.0.1:6391 cargo test --test handlers_one_topology_live -- --ignored --test-threads=1

use std::path::Path;

use gnode::constellation::{encode, Constellation, Declared, Filters};
use gnode::integration::handlers::one_topology as h;
use gnode::topology_schema::TopologySchema;
use serde_json::json;

fn setup() -> Option<(redis::Client, Constellation)> {
    let url = std::env::var("GNODE_TEST_VALKEY_URL").ok()?;
    let client = redis::Client::open(url).unwrap();
    let mut conn = client.get_connection().unwrap();
    let _: String = redis::cmd("FLUSHALL").query(&mut conn).unwrap();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for lib in ["functions/gnode_topo.lua", "functions/gnode_topology.lua"] {
        let src = std::fs::read_to_string(root.join(lib)).unwrap();
        let _: String = redis::cmd("FUNCTION").arg("LOAD").arg("REPLACE").arg(src).query(&mut conn).unwrap();
    }
    let s = TopologySchema::load(&root.join("config/topology_schema.yaml")).unwrap();
    let c = Constellation::new("geodineum");
    c.publish_schema(&mut conn, &s).unwrap();
    c.ensure(&mut conn).unwrap();
    c.register(&mut conn, &encode(&s, &Declared::new("node-alpha", "1", "global").word("node_role", "master")).unwrap()).unwrap();
    Some((client, c))
}

#[test]
#[ignore]
fn the_sync_lane_registers_discovers_and_deregisters_by_name() {
    let Some((client, c)) = setup() else { return };
    let mut conn = client.get_connection().unwrap();
    let r = h::register(&mut conn, "nierto_com", json!({
        "id": "gflow", "shape": "daemon", "environment": "production",
        "axes": { "protocol": ["gnode_stream"], "domain": ["workflow"], "implementation_language": "rust", "contract_version": "v2" },
        "metadata": { "manifest": "gFlow/geodeploy.yaml" }, "on": "node-alpha", "capacity_weight": 2, "holds": ["infra"]
    }));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let v = r.result.unwrap();
    assert_eq!(v["shape"], "3.3");
    assert_eq!(v["placement"], "gflow@node-alpha");
    assert_eq!(c.route(&mut conn, "gflow").unwrap().node, "node-alpha", "the placement joined the ring");

    let r = h::register(&mut conn, "nierto_com", json!({ "id": "nierto_com", "shape": "site", "axes": { "protocol": ["http_rest"], "domain": ["presentation"] } }));
    assert_eq!(r.status, "ok", "{:?}", r.error);

    let r = h::discover(&mut conn, "nierto_com", json!({ "layer": "daemon", "facets": { "implementation_language": "rust" }, "axes": { "contract_version": ["v2", "v5"] } }));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let v = r.result.unwrap();
    assert_eq!(v["total_matches"], 1);
    assert_eq!(v["results"][0]["service_id"], "gflow");
    assert_eq!(v["results"][0]["colour"]["domain"][0], "workflow", "colour rides in the answer");
    assert_eq!(v["results"][0]["metadata"]["manifest"], "gFlow/geodeploy.yaml");
    assert_eq!(v["lookup"], "horon");
    assert_eq!(v["receipt"]["receipt_hash"].as_str().unwrap().len(), 64, "SHA3-256 Horon receipt returned");
    let r = h::discover(&mut conn, "nierto_com", json!({}));
    assert_eq!(r.result.unwrap()["total_matches"], 2, "default layer 3 covers site and daemon");

    for bad in [
        json!({ "id": "x", "capabilities": { "protocol": 0.5 } }),
        json!({ "id": "x", "shape": "daemon", "axes": { "protocol": ["pigeon"] } }),
        json!({ "id": "x", "shape": "daemon", "axes": { "cpu_tier": "gpu" } }),
        json!({ "id": "", "shape": "daemon" }),
    ] {
        let r = h::register(&mut conn, "nierto_com", bad.clone());
        assert_eq!(r.status, "error", "{bad} was accepted");
    }
    assert_eq!(h::discover(&mut conn, "nierto_com", json!({ "capabilities": { "x": 0.1 } })).status, "error");

    let r = h::deregister(&mut conn, "nierto_com", json!({ "service_id": "gflow" }));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    assert_eq!(r.result.unwrap()["status"], "deregistered");
    assert!(c.route(&mut conn, "gflow").is_err(), "the placement left with the service");
    let r = h::deregister(&mut conn, "nierto_com", json!({ "id": "gflow" }));
    assert_eq!(r.result.unwrap()["status"], "not_found");
    assert_eq!(h::deregister(&mut conn, "nierto_com", json!({ "id": "gNode" })).status, "error");
    assert_eq!(c.verify(&mut conn).unwrap(), "OK");
    assert_eq!(c.query(&mut conn, "3", &Filters::default(), 0).unwrap().len(), 1);
}

#[tokio::test]
#[ignore]
async fn the_async_lane_runs_the_same_plan() {
    let Some((client, c)) = setup() else { return };
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let r = h::register_async(&mut conn, "nierto_com", json!({ "id": "gschedule", "shape": "daemon", "axes": { "protocol": ["gnode_stream"], "domain": ["workflow"] }, "on": "node-alpha" })).await;
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let r = h::discover_async(&mut conn, "nierto_com", json!({ "facets": { "domain": "workflow" } })).await;
    assert_eq!(r.result.unwrap()["results"][0]["service_id"], "gschedule");
    let r = h::deregister_async(&mut conn, "nierto_com", json!({ "service_id": "gschedule" })).await;
    assert_eq!(r.result.unwrap()["status"], "deregistered");
    let mut sync = client.get_connection().unwrap();
    assert_eq!(c.verify(&mut sync).unwrap(), "OK");
}

#[test]
#[ignore]
fn edges_have_a_command_surface_and_obey_the_potential() {
    let Some((client, c)) = setup() else { return };
    let mut conn = client.get_connection().unwrap();
    assert_eq!(h::register(&mut conn, "nierto_com", json!({ "id": "gCore", "shape": "component", "environment": "global", "axes": { "protocol": ["library"], "implementation_language": "php" } })).status, "ok");
    assert_eq!(h::register(&mut conn, "nierto_com", json!({ "id": "nierto_com", "shape": "site", "axes": { "protocol": ["http_rest"] } })).status, "ok");
    let v = h::edge_validate(&mut conn, "nierto_com", json!({ "from": "nierto_com", "to": "gCore" })).result.unwrap();
    assert_eq!(v["valid"], true, "{v}");
    assert_eq!(v["phi_from"][0], 3.0);
    assert_eq!(v["phi_to"][0], 2.0);
    let v = h::edge_validate(&mut conn, "nierto_com", json!({ "from": "gCore", "to": "nierto_com" })).result.unwrap();
    assert_eq!(v["valid"], false, "a component cannot depend on a site");
    assert_eq!(h::edge_add(&mut conn, "nierto_com", json!({ "from": "nierto_com", "to": "gCore" })).status, "ok");
    assert_eq!(h::edge_add(&mut conn, "nierto_com", json!({ "from": "gCore", "to": "nierto_com" })).status, "error", "refused by the potential, so no cycle can form");
    let l = h::edge_list(&mut conn, "nierto_com", json!({ "id": "nierto_com" })).result.unwrap();
    assert_eq!(l["edges"], json!(["gCore"]));
    let l = h::edge_list(&mut conn, "nierto_com", json!({ "id": "gCore", "direction": "incoming" })).result.unwrap();
    assert_eq!(l["edges"], json!(["nierto_com"]));
    assert_eq!(h::edge_remove(&mut conn, "nierto_com", json!({ "from": "nierto_com", "to": "gCore" })).status, "ok");
    assert_eq!(h::edge_list(&mut conn, "nierto_com", json!({ "id": "nierto_com" })).result.unwrap()["edges"], json!([]));
    assert_eq!(c.verify(&mut conn).unwrap(), "OK");
}

#[test]
#[ignore]
fn endpoints_discovery_picks_services_by_the_query() {
    let Some((client, _c)) = setup() else { return };
    let mut conn = client.get_connection().unwrap();
    for (id, dom) in [("gflow", "workflow"), ("gschedule", "workflow"), ("geodine", "ml_inference")] {
        assert_eq!(h::register(&mut conn, "nierto_com", json!({ "id": id, "shape": "daemon", "axes": { "protocol": ["gnode_stream"], "domain": [dom] } })).status, "ok");
    }
    let ids = h::discover_ids(&mut conn, "nierto_com", &json!({ "facets": { "domain": "workflow" } })).unwrap();
    assert_eq!(ids, vec!["gflow", "gschedule"], "sorted, by colour");
    let ids = h::discover_ids(&mut conn, "nierto_com", &json!({ "facets": { "domain": "workflow" }, "limit": 1 })).unwrap();
    assert_eq!(ids.len(), 1);
    assert!(h::discover_ids(&mut conn, "nierto_com", &json!({ "capabilities": ["workflow"] })).unwrap_err().contains("by name"), "the legacy name list is refused");
}

#[test]
#[ignore]
fn axes_the_query_does_not_name_do_not_count() {
    let Some((client, _c)) = setup() else { return };
    let mut conn = client.get_connection().unwrap();
    assert_eq!(h::register(&mut conn, "nierto_com", json!({ "id": "a", "shape": "daemon", "axes": { "protocol": ["grpc"], "latency_class": "realtime", "domain": ["search"] } })).status, "ok");
    assert_eq!(h::register(&mut conn, "nierto_com", json!({ "id": "b", "shape": "daemon", "axes": { "protocol": ["grpc"], "latency_class": "batch", "domain": ["cache"] } })).status, "ok");
    let v = h::discover(&mut conn, "nierto_com", json!({ "facets": { "protocol": "grpc" } })).result.unwrap();
    assert_eq!(v["total_matches"], 2, "latency and domain were not named, so they do not count (M5)");
    let v = h::discover(&mut conn, "nierto_com", json!({ "facets": { "protocol": "grpc" }, "axes": { "latency_class": [0.0, 0.3] } })).result.unwrap();
    assert_eq!(v["total_matches"], 1);
    assert_eq!(v["results"][0]["service_id"], "a");
}

#[tokio::test]
#[ignore]
async fn the_async_and_sync_lanes_answer_the_same_query_alike() {
    let Some((client, _c)) = setup() else { return };
    let mut sync = client.get_connection().unwrap();
    for (id, cv) in [("a", "v1"), ("b", "v3"), ("c", "v5")] {
        assert_eq!(h::register(&mut sync, "nierto_com", json!({ "id": id, "shape": "daemon", "axes": { "protocol": ["grpc"], "contract_version": cv } })).status, "ok");
    }
    let q = json!({ "facets": { "protocol": "grpc" }, "axes": { "contract_version": ["v2", "v5"] } });
    let s = h::discover(&mut sync, "nierto_com", q.clone()).result.unwrap();
    let mut a = client.get_multiplexed_async_connection().await.unwrap();
    let r = h::discover_async(&mut a, "nierto_com", q).await.result.unwrap();
    assert_eq!(s["total_matches"], 2, "closed range [v2, v5]: b and c (M6)");
    assert_eq!(s["results"], r["results"], "sync equals async");
}

#[test]
#[ignore]
fn push_sync_persists_horon_cartridge_and_recovers_without_valkey() {
    let Some((client, c)) = setup() else { return };
    let dir = tempfile::tempdir().unwrap();
    let prev_dir = std::env::var_os("GNODE_HORON_DIR");
    std::env::set_var("GNODE_HORON_DIR", dir.path());

    let mut conn = client.get_connection().unwrap();
    // Initial sync establishes watermark at setup()'s node-alpha gen.
    let synced = gnode::integration::handlers::horon_mesh::sync_constellation(&mut conn, &c).unwrap();
    let gen_before: u64 = redis::cmd("FCALL_RO")
        .arg("GNODE_TOPO_GEN").arg(1).arg(c.key())
        .query(&mut conn).unwrap();
    assert_eq!(synced.last_synced_gen(), Some(gen_before));

    let r = h::register(&mut conn, "nierto_com", json!({
        "id": "gshield", "shape": "daemon", "environment": "production",
        "axes": {
            "protocol": ["gnode_stream", "http_rest"],
            "domain": ["identity", "logging"],
            "implementation_language": "rust",
            "contract_version": "v4"
        },
        "metadata": { "owner": "constellation" },
        "on": "node-alpha"
    }));
    assert_eq!(r.status, "ok", "{:?}", r.error);

    let htt_path = dir.path().join("geodineum-topology.htt");
    assert!(htt_path.exists(), "GNODE_HORON_DIR must persist geodineum-topology.htt on register");

    // Verify in-process cached projection watermark already advanced to ValKey gen via O(1) push-sync.
    let live_gen: u64 = redis::cmd("FCALL_RO")
        .arg("GNODE_TOPO_GEN").arg(1).arg(c.key())
        .query(&mut conn).unwrap();
    assert!(live_gen > gen_before);
    let cached = gnode::integration::handlers::horon_mesh::projection_for("geodineum").unwrap();
    assert_eq!(
        cached.last_synced_gen(),
        Some(live_gen),
        "register must push-sync Horon watermark to ValKey gen without full HGETALL"
    );
    // Simulate a daemon restart: drop open Arc handles and release the .htt file lock.
    drop(synced);
    drop(cached);
    gnode::integration::handlers::horon_mesh::evict_projection("geodineum");

    // Open a brand-new HoronTopologyProjection from disk with NO ValKey connection and query capabilities + axes.
    let cold = gnode::horon_mesh::HoronTopologyProjection::open(
        &htt_path,
        "gnode/geodineum/topology.htt",
        [7u8; 32],
    ).unwrap();
    let filters = Filters::default()
        .facet("domain", &["identity"])
        .facet("protocol", &["gnode_stream"])
        .range("contract_version", 0.3, 0.5);
    let q = gnode::horon_mesh::OneTopologyQuery::from_filters("3.3", &filters, 0).unwrap();
    let found = cold.discover_one_topology("nierto_com", &q).unwrap();
    assert_eq!(found.matches.len(), 1, "cold Horon .htt must recover capability & axis match without ValKey");
    assert_eq!(found.matches[0].entity.id, "gshield");
    assert_eq!(found.matches[0].record["m"]["owner"], "constellation");
    drop(cold);

    // Deregister must push-remove from the persisted .htt cartridge as well.
    let d = h::deregister(&mut conn, "nierto_com", json!({ "service_id": "gshield" }));
    assert_eq!(d.status, "ok", "{:?}", d.error);
    gnode::integration::handlers::horon_mesh::evict_projection("geodineum");
    let cold_after = gnode::horon_mesh::HoronTopologyProjection::open(
        &htt_path,
        "gnode/geodineum/topology.htt",
        [7u8; 32],
    ).unwrap();
    let after = cold_after.discover_one_topology("nierto_com", &q).unwrap();
    assert_eq!(after.matches.len(), 0, "deregister must evict entity from persisted Horon .htt");
    drop(cold_after);

    match prev_dir {
        Some(v) => std::env::set_var("GNODE_HORON_DIR", v),
        None => std::env::remove_var("GNODE_HORON_DIR"),
    }
}

#[test]
#[ignore]
fn custom_spatial_topologies_live_valkey_lifecycle_and_pq_checkpoint() {
    use gnode::daemon::Command;
    use gnode::integration::handlers::custom_topology as ct;

    let Some((client, _c)) = setup() else { return };
    let dir = tempfile::tempdir().unwrap();
    let prev_dir = std::env::var_os("GNODE_HORON_DIR");
    std::env::set_var("GNODE_HORON_DIR", dir.path());

    let mut conn = client.get_connection().unwrap();
    let mk = |cmd: &str, p: serde_json::Value| Command {
        id: "t1".into(),
        command: cmd.into(),
        parameters: p,
        site_id: "geodineum".into(),
        node_id: "aesir".into(),
        timestamp: 1.0,
    };

    // 1. Create `actions` custom topology (operator)
    let r = ct::handle_custom_topo_create(
        &mk("custom_topo_create", json!({
            "name": "actions",
            "description": "Operational action risk/impact frontier",
            "dimensions": [
                { "name": "risk", "kind": "ordered", "values": { "low": 0.1, "high": 0.9 } },
                { "name": "impact", "kind": "ordered" },
                { "name": "kind", "kind": "categorical" }
            ],
            "retention_mode": "spatial"
        })),
        &mut conn,
        "geodineum",
        false,
    );
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let htt = dir.path().join("geodineum-topo-actions.htt");
    assert!(htt.exists(), "custom_topo_create must create persistent .htt under GNODE_HORON_DIR");

    // 2. Non-operator cannot create custom topology
    let denied = ct::handle_custom_topo_create(
        &mk("custom_topo_create", json!({ "name": "evil", "dimensions": [] })),
        &mut conn,
        "nierto_com",
        false,
    );
    assert_eq!(denied.status, "error");

    // 3. Upsert entities (including a tenant-private entity)
    for (site, id, risk, impact, kind, vis) in [
        ("geodineum", "act-1", json!("low"), json!(0.95), "deploy", "public"),
        ("geodineum", "act-2", json!("high"), json!(0.20), "deploy", "public"),
        ("nierto_com", "act-priv", json!(0.05), json!(0.99), "deploy", "private"),
    ] {
        let u = ct::handle_custom_topo_upsert(
            &mk("custom_topo_upsert", json!({
                "topology": "actions",
                "id": id,
                "visibility": vis,
                "axes": { "risk": risk, "impact": impact },
                "facets": { "kind": [kind] }
            })),
            &mut conn,
            site,
            false,
        );
        assert_eq!(u.status, "ok", "{:?}", u.error);
    }

    // 4. Pareto frontier query as another tenant (`site_other`) sees only public non-dominated act-1
    let p = ct::handle_custom_topo_discover(
        &mk("custom_topo_discover", json!({
            "topology": "actions",
            "mode": "pareto",
            "objectives": [
                { "axis": "risk", "direction": "at_most", "target": 0.0 },
                { "axis": "impact", "direction": "at_least", "target": 1.0 }
            ]
        })),
        &mut conn,
        "site_other",
        false,
    );
    assert_eq!(p.status, "ok", "{:?}", p.error);
    let pv = p.result.unwrap();
    assert_eq!(pv["total_matches"], 1, "only non-dominated public act-1 should survive: {}", pv);
    assert_eq!(pv["results"][0]["id"], "act-1");

    // 5. Export & verify hybrid Ed25519 + ML-DSA-65 checkpoint
    let cp = ct::handle_custom_topo_checkpoint(
        &mk("custom_topo_checkpoint", json!({ "topology": "actions" })),
        &mut conn,
        "geodineum",
        false,
    );
    assert_eq!(cp.status, "ok", "{:?}", cp.error);
    assert_eq!(cp.result.unwrap()["verified_pq"], true);

    // 6. List & drop
    let listed = ct::handle_custom_topo_list(
        &mk("custom_topo_list", json!({})),
        &mut conn,
        "geodineum",
        false,
    );
    assert_eq!(listed.result.unwrap()["count"], 1);

    let dropped = ct::handle_custom_topo_drop(
        &mk("custom_topo_drop", json!({ "topology": "actions", "confirm": "CONFIRM" })),
        &mut conn,
        "geodineum",
        false,
    );
    assert_eq!(dropped.status, "ok", "{:?}", dropped.error);
    assert!(!htt.exists(), "custom_topo_drop must remove .htt cartridge");

    match prev_dir {
        Some(v) => std::env::set_var("GNODE_HORON_DIR", v),
        None => std::env::remove_var("GNODE_HORON_DIR"),
    }
}

#[tokio::test]
#[ignore]
async fn dependency_reasoning_handlers_and_tenant_guard_work_sync_and_async() {
    use gnode::daemon::Command;
    use gnode::integration::tenant_guard;

    let Some((client, c)) = setup() else { return };
    let mut conn = client.get_connection().unwrap();
    let mut aconn = client.get_multiplexed_async_connection().await.unwrap();

    // Add a second node so we can verify degraded vs down in blast_radius
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let s = TopologySchema::load(&root.join("config/topology_schema.yaml")).unwrap();
    c.register(&mut conn, &encode(&s, &Declared::new("node-beta", "1", "global").word("node_role", "full_node")).unwrap()).unwrap();

    // Register component gCore, daemons gflow & geodine, and sites nierto_com & other_site
    assert_eq!(h::register(&mut conn, "geodineum", json!({
        "id": "gCore", "shape": "component", "environment": "global",
        "axes": { "protocol": ["library"], "implementation_language": "php" },
        "requires": ["infra"]
    })).status, "ok");
    assert_eq!(h::register(&mut conn, "geodineum", json!({
        "id": "gflow", "shape": "daemon", "environment": "production",
        "axes": { "protocol": ["gnode_stream"], "domain": ["workflow"], "fundamentality": 0.3 },
        "on": "node-alpha", "holds": ["infra"]
    })).status, "ok");
    // Place gflow on node-beta too so draining node-alpha degrades gflow instead of taking it down
    let pl_beta = gnode::constellation::Placement {
        of: "gflow".into(), on: "node-beta".into(), env: "production".into(),
        heartbeat: "gflow".into(), heartbeat_env: None, weight: 1,
    };
    let pl_beta_enc = encode(&s, &Declared::new(&pl_beta.id(), "4.2", "production")).unwrap();
    c.place(&mut conn, &pl_beta, &pl_beta_enc).unwrap();

    assert_eq!(h::register(&mut conn, "geodineum", json!({
        "id": "geodine", "shape": "daemon", "environment": "production",
        "axes": { "protocol": ["gnode_stream"], "domain": ["ml_inference"], "fundamentality": 0.5 },
        "on": "node-alpha"
    })).status, "ok");
    assert_eq!(h::register(&mut conn, "geodineum", json!({
        "id": "nierto_com", "shape": "site", "environment": "production",
        "axes": { "protocol": ["http_rest"] },
        "metadata": { "depends_on": ["geodine", "missing_dep"] }
    })).status, "ok");
    assert_eq!(h::register(&mut conn, "geodineum", json!({
        "id": "other_site", "shape": "site", "environment": "production",
        "axes": { "protocol": ["http_rest"] }
    })).status, "ok");

    // Edges: nierto_com -> geodine -> gflow -> gCore, and other_site -> gCore
    for (f, t) in [("nierto_com", "geodine"), ("geodine", "gflow"), ("gflow", "gCore"), ("other_site", "gCore")] {
        assert_eq!(h::edge_add(&mut conn, "geodineum", json!({ "from": f, "to": t })).status, "ok");
    }

    // 1. Operator sync & async: topology_deps
    let d_sync = h::topology_deps(&mut conn, "geodineum", json!({ "id": "nierto_com" }));
    assert_eq!(d_sync.status, "ok", "{:?}", d_sync.error);
    let d_async = h::topology_deps_async(&mut aconn, "geodineum", json!({ "id": "nierto_com" })).await;
    assert_eq!(d_async.status, "ok", "{:?}", d_async.error);
    assert_eq!(d_sync.result, d_async.result);
    assert_eq!(d_sync.result.as_ref().unwrap()["count"], 3);

    // 2. Operator sync & async: topology_dependents
    let dep_sync = h::topology_dependents(&mut conn, "geodineum", json!({ "id": "gCore" }));
    let dep_async = h::topology_dependents_async(&mut aconn, "geodineum", json!({ "id": "gCore" })).await;
    assert_eq!(dep_sync.status, "ok");
    assert_eq!(dep_sync.result, dep_async.result);
    assert_eq!(dep_sync.result.as_ref().unwrap()["count"], 4);

    // 3. Operator sync & async: topology_blast_radius on node-alpha
    let br_sync = h::topology_blast_radius(&mut conn, "geodineum", json!({ "id": "node-alpha" }));
    let br_async = h::topology_blast_radius_async(&mut aconn, "geodineum", json!({ "id": "node-alpha" })).await;
    assert_eq!(br_sync.status, "ok", "{:?}", br_sync.error);
    assert_eq!(br_sync.result, br_async.result);
    let br_val = br_sync.result.unwrap();
    let svcs = br_val["affected_services"].as_array().unwrap();
    assert!(svcs.iter().any(|x| x["id"] == "geodine" && x["impact"] == "down" && x["remaining_placements"] == 0));
    assert!(svcs.iter().any(|x| x["id"] == "gflow" && x["impact"] == "degraded" && x["remaining_placements"] == 1));
    assert!(svcs.iter().any(|x| x["id"] == "nierto_com" && x["impact"] == "dependent"));

    // 4. Operator sync & async: topology_cycle_check (graph + pair)
    let cc_graph = h::topology_cycle_check_async(&mut aconn, "geodineum", json!({})).await;
    assert_eq!(cc_graph.status, "ok", "{:?}", cc_graph.error);
    let cc_v = cc_graph.result.unwrap();
    assert_eq!(cc_v["mode"], "graph");
    assert_eq!(cc_v["acyclic"], true);
    let cc_pair = h::topology_cycle_check(&mut conn, "geodineum", json!({ "from": "gCore", "to": "nierto_com" }));
    assert_eq!(cc_pair.result.unwrap()["would_cycle"], true);

    // 5. Operator sync & async: topology_unmet_requires (constellation)
    let ur = h::topology_unmet_requires_async(&mut aconn, "geodineum", json!({})).await;
    assert_eq!(ur.status, "ok", "{:?}", ur.error);
    let ur_v = ur.result.unwrap();
    assert_eq!(ur_v["ok_all"], false);
    // other_site -> gCore misses label "infra"; nierto_com m.depends_on misses "missing_dep"
    assert!(ur_v["edge_reach_violations"].as_array().unwrap().iter().any(|v| v["from"] == "other_site" && v["to"] == "gCore" && v["reason"] == "label:infra"));
    assert!(ur_v["missing_depends_on"].as_array().unwrap().iter().any(|m| m["from"] == "nierto_com" && m["target"] == "missing_dep" && m["reason"] == "missing_entity"));

    // 6. Tenant isolation: nierto_com allowed on self, refused on whole-graph / blast-radius / other tenants
    assert_eq!(h::topology_deps(&mut conn, "nierto_com", json!({ "id": "nierto_com" })).status, "ok");
    assert_eq!(h::topology_dependents(&mut conn, "nierto_com", json!({ "id": "nierto_com" })).status, "ok");
    assert_eq!(h::topology_cycle_check(&mut conn, "nierto_com", json!({ "from": "nierto_com", "to": "gCore" })).status, "ok");
    assert_eq!(h::topology_unmet_requires(&mut conn, "nierto_com", json!({ "id": "nierto_com" })).status, "ok");

    assert_eq!(h::topology_deps(&mut conn, "nierto_com", json!({ "id": "other_site" })).status, "error");
    assert_eq!(h::topology_dependents(&mut conn, "nierto_com", json!({ "id": "gCore" })).status, "error");
    assert_eq!(h::topology_blast_radius(&mut conn, "nierto_com", json!({ "id": "node-alpha" })).status, "error");
    assert_eq!(h::topology_cycle_check(&mut conn, "nierto_com", json!({})).status, "error");
    assert_eq!(h::topology_unmet_requires(&mut conn, "nierto_com", json!({})).status, "error");

    // Verify tenant_guard::apply also refuses at stream boundary
    for (cmd_name, params) in [
        ("topology_blast_radius", json!({ "id": "node-alpha" })),
        ("topology_cycle_check", json!({})),
        ("topology_unmet_requires", json!({})),
        ("topology_deps", json!({ "id": "other_site" })),
        ("topology_dependents", json!({ "id": "gCore" })),
    ] {
        let mut cmd = Command {
            id: "tg1".into(),
            command: cmd_name.into(),
            parameters: params,
            site_id: "geodineum".into(), // spoofed site_id overwritten by stream tag
            node_id: "node-alpha".into(),
            timestamp: 1.0,
        };
        assert!(
            tenant_guard::apply("{nierto_com}:gnode:unified:production", &mut cmd).is_some(),
            "tenant_guard must refuse {cmd_name} for tenant stream"
        );
    }

    assert_eq!(c.verify(&mut conn).unwrap(), "OK");
}
