//! The one-topology function library on a real ValKey: every refusal in
//! SPEC-ONE-TOPOLOGY §4 fires, and the measured prototypes (T6, T13, T16, P-c,
//! P-e, P-k) hold on the real library.
//!
//!   valkey-server --port 6399 --save "" --daemonize yes
//!   GNODE_TEST_VALKEY_URL=redis://127.0.0.1:6399 cargo test --test topology_live -- --ignored --test-threads=1

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use gnode::constellation::{Constellation, Filters};
use gnode::topology_schema::{layer_code, TopologySchema};
use redis::Value;

const TK: &str = "{geodineum}:gnode:constellation";
const Q48: f64 = 281_474_976_710_656.0;

static PROVEN_THROWAWAY: std::sync::Once = std::sync::Once::new();

fn connect() -> Option<redis::Connection> {
    let url = std::env::var("GNODE_TEST_VALKEY_URL").ok()?;
    let mut conn = redis::Client::open(url).unwrap().get_connection().unwrap();
    let mut first = false;
    PROVEN_THROWAWAY.call_once(|| {
        let keys: i64 = redis::cmd("DBSIZE").query(&mut conn).unwrap();
        assert_eq!(keys, 0, "GNODE_TEST_VALKEY_URL must point at an empty throwaway instance");
        first = true;
    });
    if !first {
        let _: String = redis::cmd("FLUSHALL").query(&mut conn).unwrap();
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for lib in ["functions/gnode_topo.lua", "functions/gnode_topology.lua"] {
        let src = std::fs::read_to_string(root.join(lib)).unwrap();
        let _: String = redis::cmd("FUNCTION").arg("LOAD").arg("REPLACE").arg(src).query(&mut conn).unwrap();
    }
    TopologySchema::load(&root.join("config/topology_schema.yaml")).unwrap().publish(&mut conn, TK).unwrap();
    let _: String = fcall(&mut conn, "GNODE_ENSURE_CONSTELLATION", &[]).unwrap();
    Some(conn)
}

fn fcall<T: redis::FromRedisValue>(conn: &mut redis::Connection, f: &str, args: &[&str]) -> redis::RedisResult<T> {
    let mut c = redis::cmd("FCALL");
    c.arg(f).arg(1).arg(TK);
    for a in args { c.arg(*a); }
    c.query(conn)
}

fn refused(conn: &mut redis::Connection, f: &str, args: &[&str], needle: &str) {
    let r: redis::RedisResult<Value> = fcall(conn, f, args);
    match r {
        Err(e) => assert!(e.to_string().contains(needle), "{f} refused for another reason: {e}"),
        Ok(v) => panic!("{f} {args:?} was accepted: {v:?}"),
    }
}

fn score(v: f64) -> String {
    gnode::topology_schema::index_score(&gnode::geometric_precision::FixedPoint::from_f64(v)).to_string()
}

/// A 24-wide point with the layer at axis 0 and the given health/lifecycle doubles.
fn record(shape: &str, env: &str, health: f64, lifecycle: f64) -> String {
    let code = layer_code(shape).unwrap();
    let mut pd = vec![0.0f64; 24];
    let mut pr = vec!["0".to_string(); 24];
    pd[0] = code as f64 / Q48;
    pr[0] = ((code as i128) << 16).to_string();
    pd[17] = health; pr[17] = ((health * 2f64.powi(64)) as i128).to_string();
    pd[18] = lifecycle; pr[18] = ((lifecycle * 2f64.powi(64)) as i128).to_string();
    serde_json::json!({ "ly": code, "env": env, "pd": pd, "pr": pr, "m": {} }).to_string()
}

fn register(conn: &mut redis::Connection, id: &str, shape: &str, env: &str, ordered: &str, colours: &str) {
    let r: String = fcall(conn, "GNODE_TOPO_REGISTER", &[id, shape, &record(shape, env, 1.0, 0.25), ordered, colours]).unwrap();
    assert!(r.contains("\"ok\":true"), "{id}: {r}");
}

fn place(conn: &mut redis::Connection, id: &str, shape: &str, of: &str, on: &str, hb: &str, weight: &str) {
    let r: String = fcall(conn, "GNODE_TOPO_PLACE", &[id, shape, of, on, "production", hb, weight, &record(shape, "production", 1.0, 0.25), "{}", "{}"]).unwrap();
    assert!(r.contains("\"ok\":true"), "{id}: {r}");
}

fn seed(conn: &mut redis::Connection) {
    for n in ["node-alpha", "node-beta", "laptop"] {
        register(conn, n, "1", "global", "{}", r#"{"node_role":"full_node","specialization":"general"}"#);
    }
    for c in ["ValKey", "gCore", "gNode"] {
        register(conn, c, "2", "global", &format!(r#"{{"fundamentality":"{}"}}"#, score(if c == "ValKey" { 0.0 } else if c == "gNode" { 0.2 } else { 0.5 })), r#"{"protocol":["library"],"implementation_language":"rust"}"#);
    }
    register(conn, "nierto_com", "3.1", "production", &format!(r#"{{"fundamentality":"{}"}}"#, score(0.7)), r#"{"protocol":["http_rest"],"domain":["presentation"]}"#);
    register(conn, "gflow", "3.3", "production", &format!(r#"{{"fundamentality":"{}","contract_version":"{}"}}"#, score(0.3), score(0.2)), r#"{"protocol":["gnode_stream"],"domain":["workflow"],"implementation_language":"rust"}"#);
    register(conn, "geodine", "3.3", "production", &format!(r#"{{"fundamentality":"{}"}}"#, score(0.5)), r#"{"protocol":["gnode_stream"],"domain":["ml_inference"],"implementation_language":"php"}"#);
}

#[test]
#[ignore]
fn registration_refuses_what_the_spec_says() {
    let Some(mut conn) = connect() else { return };
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "9", &record("3.1", "production", 1.0, 0.25), "{}", "{}"], "not published");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "3.1", r#"{"ly":1,"pd":[0.0],"pr":["0"]}"#, "{}", "{}"], "width");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "3.1", &record("1", "production", 1.0, 0.25), "{}", "{}"], "outside shape");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "3.1", &record("3.1", "production", 1.0, 0.25), r#"{"cpu_tier":"5"}"#, "{}"], "not an axis");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "3.1", &record("3.1", "production", 1.0, 0.25), "{}", r#"{"protocol":["carrier_pigeon"]}"#], "vocabulary");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "3.1", &record("3.1", "production", 1.0, 0.25), "{}", r#"{"auth_method":["none","mtls"]}"#], "one value");
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["x", "4.2", &record("4.2", "production", 1.0, 0.25), "{}", "{}"], "GNODE_TOPO_PLACE");
    refused(&mut conn, "GNODE_TOPO_GET_ENTITIES", &["*"], "Horon");
    // Retired duplicate Lua geometric query/ordering functions must no longer exist in ValKey.
    refused(&mut conn, "GNODE_TOPO_QUERY", &["0", "1", "{}", "{}"], "Function not found");
    refused(&mut conn, "GNODE_TOPO_ORDER", &["contract_version", "3", "0", "desc"], "Function not found");
    seed(&mut conn);
    refused(&mut conn, "GNODE_TOPO_PLACE", &["p", "4.2", "gflow", "gCore", "production", "gflow", "1", &record("4.2", "production", 1.0, 0.25), "{}", "{}"], "not a node");
    refused(&mut conn, "GNODE_TOPO_PLACE", &["p", "4.2", "gCore", "node-alpha", "production", "x", "1", &record("4.2", "production", 1.0, 0.25), "{}", "{}"], "places a service");
    let v: String = fcall(&mut conn, "GNODE_TOPO_VERIFY", &[]).unwrap();
    assert_eq!(v, "OK");
}

#[test]
#[ignore]
fn edges_follow_the_potential() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let cases = [
        ("nierto_com", "gCore", true), ("gCore", "node-alpha", true), ("gCore", "ValKey", true),
        ("gCore", "nierto_com", false), ("geodine", "gflow", true), ("gflow", "geodine", false),
        ("gflow", "gflow", false), ("ValKey", "gCore", false), ("nierto_com", "geodine", true), ("node-alpha", "gCore", false),
    ];
    let mut right = 0;
    for (f, t, want) in cases {
        let r: redis::RedisResult<String> = fcall(&mut conn, "GNODE_TOPO_ADD_EDGE", &[f, t, "{}"]);
        if r.is_ok() == want { right += 1 } else { eprintln!("{f} -> {t}: {r:?}, expected ok={want}") }
    }
    assert_eq!(right, cases.len(), "P-c on the real library");
    let v: String = fcall(&mut conn, "GNODE_TOPO_VERIFY", &[]).unwrap();
    assert_eq!(v, "OK");
}

#[test]
#[ignore]
fn weighted_round_robin_with_standby_and_ring_exit() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    place(&mut conn, "gflow@node-alpha", "4.2", "gflow", "node-alpha", "gflow", "3");
    place(&mut conn, "gflow@node-beta", "4.2", "gflow", "node-beta", "gflow", "3");
    place(&mut conn, "gflow@laptop", "4.2", "gflow", "laptop", "gflow", "0");
    register(&mut conn, "node-c", "1", "global", "{}", r#"{"node_role":"edge"}"#);
    place(&mut conn, "gflow@node-c", "4.2", "gflow", "node-c", "gflow", "1");
    let mut counts: HashMap<String, u32> = HashMap::new();
    for i in 0..7000u64 {
        let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_ROUTE", &["gflow"]).unwrap();
        assert_eq!(r.len(), 4, "GNODE_TOPO_ROUTE must return [placement, node, mode, rr_counter]: {r:?}");
        assert_eq!(r[2], "ring");
        assert_eq!(r[3], (i + 1).to_string(), "monotonic rr_counter");
        *counts.entry(r[0].clone()).or_default() += 1;
    }
    assert_eq!(counts["gflow@node-alpha"], 3000);
    assert_eq!(counts["gflow@node-beta"], 3000);
    assert_eq!(counts["gflow@node-c"], 1000);
    assert!(!counts.contains_key("gflow@laptop"), "standby takes nothing while the ring is served");
    let first: Vec<Vec<String>> = (0..7u64)
        .map(|i| {
            let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_ROUTE", &["gflow"]).unwrap();
            assert_eq!(r.len(), 4);
            assert_eq!(r[3], (7001 + i).to_string());
            r
        })
        .collect();
    assert_eq!(first.iter().filter(|r| r[0] == "gflow@node-alpha").count(), 3, "one smooth cycle: {first:?}");
    assert_ne!(first[0][0], first[1][0], "smooth, not a,a,a,b,b,b,c");

    // Health 0 on two placements and lifecycle draining on the third: the ring empties, the standby carries.
    for p in ["gflow@node-alpha", "gflow@node-beta"] {
        let upd = format!(r#"{{"17":{{"pd":0.25,"pr":"{}","s":"{}"}}}}"#, 1i128 << 62, score(0.25));
        let _: String = fcall(&mut conn, "GNODE_TOPO_SET_DERIVED", &[p, &upd, "", "", "1", "", ""]).unwrap();
    }
    let upd = format!(r#"{{"18":{{"pd":0.5,"pr":"{}","s":"{}"}}}}"#, (0.5f64 * 2f64.powi(64)) as i128, score(0.5));
    let _: String = fcall(&mut conn, "GNODE_TOPO_SET_DERIVED", &["gflow@node-c", &upd, "", "", "1", "", ""]).unwrap();
    for i in 0..20u64 {
        let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_ROUTE", &["gflow"]).unwrap();
        assert_eq!(r.len(), 4);
        assert_eq!(r[0], "gflow@laptop");
        assert_eq!(r[2], "standby");
        assert_eq!(r[3], (7008 + i).to_string(), "standby failover preserves monotonic rr_counter");
    }
    let upd = format!(r#"{{"17":{{"pd":1.0,"pr":"{}","s":"{}"}}}}"#, 1i128 << 64, score(1.0));
    let _: String = fcall(&mut conn, "GNODE_TOPO_SET_DERIVED", &["gflow@node-beta", &upd, "", "", "1", "", ""]).unwrap();
    let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_ROUTE", &["gflow"]).unwrap();
    assert_eq!(r.len(), 4);
    assert_eq!(r[0], "gflow@node-beta", "standby released when a weighted placement is healthy again");
    assert_eq!(r[2], "ring");
    assert_eq!(r[3], "7028");
    refused(&mut conn, "GNODE_TOPO_SET_DERIVED", &["gflow@node-beta", r#"{"3":{"pd":0.1,"pr":"1"}}"#, "", "", "1", "", ""], "not a derived axis");
    let v: String = fcall(&mut conn, "GNODE_TOPO_VERIFY", &[]).unwrap();
    assert_eq!(v, "OK");
    let r: String = fcall(&mut conn, "GNODE_TOPO_DEREGISTER", &["gflow"]).unwrap();
    assert!(r.contains("\"placements_removed\":4"), "{r}");
    refused(&mut conn, "GNODE_TOPO_ROUTE", &["gflow"], "NOPLACEMENT");
    let v: String = fcall(&mut conn, "GNODE_TOPO_VERIFY", &[]).unwrap();
    assert_eq!(v, "OK");
}

#[test]
#[ignore]
fn in_flight_is_exact_and_reaps() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    place(&mut conn, "gflow@node-alpha", "4.2", "gflow", "node-alpha", "gflow", "1");
    for i in 0..2000 {
        let _: String = fcall(&mut conn, "GNODE_TOPO_DEPART", &["gflow@node-alpha", &format!("c{i}"), &i.to_string()]).unwrap();
        if i % 100 != 99 {
            let n: i64 = fcall(&mut conn, "GNODE_TOPO_ARRIVE", &["gflow@node-alpha", &format!("c{i}")]).unwrap();
            assert_eq!(n, 1);
        }
    }
    let n: i64 = fcall(&mut conn, "GNODE_TOPO_INFLIGHT", &["gflow@node-alpha", "2000", "30000"]).unwrap();
    assert_eq!(n, 20, "20 lost replies in flight");
    let n: i64 = fcall(&mut conn, "GNODE_TOPO_INFLIGHT", &["gflow@node-alpha", "40000", "30000"]).unwrap();
    assert_eq!(n, 0, "reaped after the TTL");
}

#[test]
#[ignore]
fn reach_labels_and_deny_fail_closed() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    register(&mut conn, "staging_site", "3.1", "staging", "{}", "{}");
    let _: String = fcall(&mut conn, "GNODE_TOPO_LABEL", &["nierto_com", r#"["content"]"#, "[]", "[]"]).unwrap();
    let _: String = fcall(&mut conn, "GNODE_TOPO_LABEL", &["gCore", "[]", r#"["content"]"#, "[]"]).unwrap();
    let _: String = fcall(&mut conn, "GNODE_TOPO_LABEL", &["ValKey", "[]", r#"["credentials"]"#, "[]"]).unwrap();
    let _: String = fcall(&mut conn, "GNODE_TOPO_LABEL", &["gflow", "[]", "[]", r#"["geodine"]"#]).unwrap();
    let cases: [(&str, &str, &str); 9] = [
        ("nierto_com", "gCore", "reach"), ("nierto_com", "ValKey", "label:credentials"), ("gCore", "nierto_com", "layer"),
        ("ghost", "gCore", "undeclared"), ("gflow", "geodine", "reach"), ("geodine", "gflow", "reach"), ("gflow", "nierto_com", "layer"),
        ("staging_site", "gflow", "env"), ("staging_site", "gCore", "label:content"),
    ];
    for (c, t, want) in cases {
        let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_CAN_REACH", &[c, t, "1000"]).unwrap();
        assert_eq!(r[1], want, "{c} -> {t}");
        assert_eq!(r[0] == "1", want == "reach");
    }
    refused(&mut conn, "GNODE_TOPO_DENY", &["nierto_com", "gCore", "1000", "0"], "bounded");
    let _: String = fcall(&mut conn, "GNODE_TOPO_DENY", &["nierto_com", "gCore", "1000", "40"]).unwrap();
    let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_CAN_REACH", &["nierto_com", "gCore", "1000"]).unwrap();
    assert_eq!(r[1], "deny");
    let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_CAN_REACH", &["nierto_com", "gCore", "1041"]).unwrap();
    assert_eq!(r[1], "reach", "a deny expires on its TTL");
}

#[test]
#[ignore]
fn query_drives_by_layer_and_verifies_by_index_at_ten_thousand() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let protocols = ["http_rest", "grpc", "gnode_stream", "websocket"];
    let langs = ["rust", "php", "lua", "python"];
    let shapes = ["3.1", "3.2", "3.3"];
    for i in 0..10_000u32 {
        let shape = shapes[(i % 3) as usize];
        let ordered = format!(r#"{{"contract_version":"{}"}}"#, score([0.1, 0.2, 0.3, 0.4, 0.5][(i % 5) as usize]));
        let colours = format!(r#"{{"protocol":["{}"],"implementation_language":"{}"}}"#, protocols[(i % 4) as usize], langs[(i % 7 % 4) as usize]);
        register(&mut conn, &format!("svc{i}"), shape, "production", &ordered, &colours);
    }
    let c = Constellation::new("geodineum");
    // Warm Horon once, then time the Horon-backed capability+axis query (O(1) gen check + Horon).
    let filters = Filters::default()
        .facet("protocol", &["grpc"])
        .facet("implementation_language", &["rust"])
        .range("contract_version", 0.2, 0.3);
    let _ = c.query(&mut conn, "3", &filters, 0).unwrap();
    let t0 = Instant::now();
    let hits = c.query(&mut conn, "3", &filters, 0).unwrap();
    let el = t0.elapsed();
    let expected = (0..10_000u32).filter(|i| i % 4 == 1 && i % 7 % 4 == 0 && (1..=2).contains(&(i % 5))).count();
    assert_eq!(hits.len(), expected, "every survivor and nothing else");
    for v in &hits {
        assert_eq!(v["c"]["protocol"][0], "grpc");
        assert!(v["sh"].as_str().unwrap().starts_with("3."), "position, colour and record in one call");
    }
    eprintln!("T6 via Horon: {} hits of 10,003 in {:.1} ms", hits.len(), el.as_secs_f64() * 1e3);
    assert!(el.as_millis() < 60, "query took {:?}; expected < 60ms at 10^4", el);
    let daemons = c.query(&mut conn, "3.3", &Filters::default(), 5).unwrap();
    assert_eq!(daemons.len(), 5, "limit honoured");
    let proj = gnode::integration::handlers::horon_mesh::projection_for("geodineum").unwrap();
    let order = proj.order_by_axis("geodineum", "contract_version", 3, 0, true);
    assert_eq!(order.len(), 3, "top 3 ids ordered desc by contract_version via Horon");
}

fn fcall2<T: redis::FromRedisValue>(conn: &mut redis::Connection, f: &str, k2: &str, args: &[&str]) -> redis::RedisResult<T> {
    let mut c = redis::cmd("FCALL");
    c.arg(f).arg(2).arg(TK).arg(k2);
    for a in args { c.arg(*a); }
    c.query(conn)
}

#[test]
#[ignore]
fn registration_order_is_allocated_once_and_derived_axes_survive_a_re_registration() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let first: serde_json::Value = serde_json::from_str(&fcall::<String>(&mut conn, "GNODE_TOPO_REGISTER", &["gflow", "3.3", &record("3.3", "production", 1.0, 0.25), "{}", r#"{"protocol":["gnode_stream"]}"#, "16,17", "replace"]).unwrap()).unwrap();
    let before: String = fcall(&mut conn, "GNODE_TOPO_GET_ENTITIES", &[r#"["gflow"]"#]).unwrap();
    let ro0 = serde_json::from_str::<serde_json::Value>(&before).unwrap()["ents"]["gflow"]["ro"].as_u64().unwrap();
    assert_eq!(first["upd"], true, "seed registered gflow already; this is an update");
    // A derived write on slot 16, then a re-registration preserving 16,17: the measurement survives, the declared axis changes.
    let upd = format!(r#"{{"16":{{"pd":0.6,"pr":"{}","s":"{}"}}}}"#, (0.6f64 * 2f64.powi(64)) as i128, score(0.6));
    let _: String = fcall(&mut conn, "GNODE_TOPO_SET_DERIVED", &["gflow", &upd, "", "", "1", "", ""]).unwrap();
    let r: String = fcall(&mut conn, "GNODE_TOPO_REGISTER", &["gflow", "3.3", &record("3.3", "production", 1.0, 0.25), "{}", r#"{"protocol":["grpc"]}"#, "16,17", "replace"]).unwrap();
    let r: serde_json::Value = serde_json::from_str(&r).unwrap();
    assert_eq!(r["ro"].as_u64().unwrap(), ro0, "ro is allocated once (M1)");
    let after: String = fcall(&mut conn, "GNODE_TOPO_GET_ENTITIES", &[r#"["gflow"]"#]).unwrap();
    let e = serde_json::from_str::<serde_json::Value>(&after).unwrap()["ents"]["gflow"].clone();
    assert_eq!(e["pd"][16], 0.6, "the sampler's slot survived the re-registration (M2)");
    assert_eq!(e["q"]["load"], score(0.6));
    assert_eq!(e["c"]["protocol"][0], "grpc", "the declared colour changed");
    let ix: Option<String> = redis::cmd("ZSCORE").arg(format!("{TK}:ix:load")).arg("gflow").query(&mut conn).unwrap();
    assert_eq!(ix.unwrap(), score(0.6), "the index agrees with the record");
}

#[test]
#[ignore]
fn the_lease_holder_alone_writes_derived_axes_and_unknown_entities_are_refused() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let lease = "{geodineum}:gnode:cluster:writer";
    let upd = format!(r#"{{"16":{{"pd":0.4,"pr":"{}","s":"{}"}}}}"#, (0.4f64 * 2f64.powi(64)) as i128, score(0.4));
    let _: String = fcall2(&mut conn, "GNODE_TOPO_SET_DERIVED", lease, &["gflow", &upd, "", "", "1", "", "node-beta"]).unwrap_or_else(|e| panic!("no lease: anyone writes ({e})"));
    let _: () = redis::cmd("SET").arg(lease).arg("node-alpha").query(&mut conn).unwrap();
    let r: redis::RedisResult<String> = fcall2(&mut conn, "GNODE_TOPO_SET_DERIVED", lease, &["gflow", &upd, "", "", "1", "", "node-beta"]);
    assert!(r.unwrap_err().to_string().contains("does not hold it"), "the non-holder is refused (M3)");
    let _: String = fcall2(&mut conn, "GNODE_TOPO_SET_DERIVED", lease, &["gflow", &upd, "", "", "1", "", "node-alpha"]).unwrap();
    let r: redis::RedisResult<String> = fcall2(&mut conn, "GNODE_TOPO_SET_DERIVED", lease, &["nobody", &upd, "", "", "1", "", "node-alpha"]);
    assert!(r.unwrap_err().to_string().contains("not found"), "an unknown entity is refused (M4)");
    let r: Vec<String> = fcall(&mut conn, "GNODE_TOPO_CAN_REACH", &["{gflow}", "gcore", "1"]).unwrap();
    assert_eq!(r[1], "undeclared", "a braced caller id is nobody (M11): the router derives the bare site");
}

fn ids(records: &[serde_json::Value]) -> Vec<String> {
    records.iter().map(|v| v["id"].as_str().unwrap().to_string()).collect()
}

#[test]
#[ignore]
fn a_re_registration_that_leaves_out_a_stored_axis_is_refused_unless_it_replaces() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let rec = record("3.3", "production", 1.0, 0.25);
    refused(&mut conn, "GNODE_TOPO_REGISTER", &["gflow", "3.3", &rec, "{}", r#"{"protocol":["gnode_stream"]}"#], "contract_version, domain, implementation_language");
    let e: String = fcall(&mut conn, "GNODE_TOPO_GET_ENTITIES", &[r#"["gflow"]"#]).unwrap();
    let e = serde_json::from_str::<serde_json::Value>(&e).unwrap()["ents"]["gflow"].clone();
    assert_eq!(e["c"]["domain"][0], "workflow", "a refused registration changes nothing");
    let in_ix: Option<String> = redis::cmd("ZSCORE").arg(format!("{TK}:ix:contract_version")).arg("gflow").query(&mut conn).unwrap();
    assert!(in_ix.is_some(), "and leaves the index alone");
    // a derived measurement is not a declaration: a re-registration without `preserve` is not refused for it
    let upd = format!(r#"{{"16":{{"pd":0.6,"pr":"{}","s":"{}"}}}}"#, (0.6f64 * 2f64.powi(64)) as i128, score(0.6));
    let _: String = fcall(&mut conn, "GNODE_TOPO_SET_DERIVED", &["gflow", &upd, "", "", "1", "", ""]).unwrap();
    let ordered = format!(r#"{{"fundamentality":"{}","contract_version":"{}"}}"#, score(0.3), score(0.2));
    let colours = r#"{"protocol":["gnode_stream"],"domain":["workflow"],"implementation_language":"rust"}"#;
    let _: String = fcall(&mut conn, "GNODE_TOPO_REGISTER", &["gflow", "3.3", &rec, &ordered, colours]).unwrap();
    let _: String = fcall(&mut conn, "GNODE_TOPO_REGISTER", &["gflow", "3.3", &rec, "{}", r#"{"protocol":["gnode_stream"]}"#, "", "replace"]).unwrap();
    let e: String = fcall(&mut conn, "GNODE_TOPO_GET_ENTITIES", &[r#"["gflow"]"#]).unwrap();
    let e = serde_json::from_str::<serde_json::Value>(&e).unwrap()["ents"]["gflow"].clone();
    assert!(e["c"].get("domain").is_none() && e["q"].get("contract_version").is_none(), "replace drops what it leaves out");
    let in_ix: Option<String> = redis::cmd("ZSCORE").arg(format!("{TK}:ix:contract_version")).arg("gflow").query(&mut conn).unwrap();
    assert!(in_ix.is_none(), "from the index too");
    let member: bool = redis::cmd("SISMEMBER").arg(format!("{TK}:c:domain:workflow")).arg("gflow").query(&mut conn).unwrap();
    assert!(!member);
    seed(&mut conn);
}

#[test]
#[ignore]
fn a_query_finds_what_does_not_declare_an_axis() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let c = Constellation::new("geodineum");
    let found = ids(&c.query(&mut conn, "3", &Filters::default().without("contract_version"), 0).unwrap());
    assert!(found.contains(&"geodine".to_string()) && found.contains(&"nierto_com".to_string()), "{found:?}");
    assert!(!found.contains(&"gflow".to_string()), "gflow declares contract_version");
    let found = ids(&c.query(&mut conn, "3", &Filters::default().without("domain"), 0).unwrap());
    assert!(!found.iter().any(|i| i == "gflow" || i == "geodine" || i == "nierto_com"), "all three declare a domain: {found:?}");
    let found = ids(&c.query(&mut conn, "2", &Filters::default().without("domain").facet("protocol", &["library"]), 0).unwrap());
    for comp in ["ValKey", "gCore", "gNode"] { assert!(found.contains(&comp.to_string()), "{comp} declares no domain: {found:?}"); }
    let found = ids(&c.query(&mut conn, "3", &Filters::default().without("protocol"), 0).unwrap());
    assert!(!found.iter().any(|i| i == "gflow" || i == "geodine" || i == "nierto_com"));
}

#[test]
#[ignore]
fn dependency_reasoning_deps_dependents_depth_and_kind_filters() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let c = Constellation::new("geodineum");

    // 4-hop chain: nierto_com -> geodine -> gflow -> gCore -> ValKey
    // plus soft shortcut: nierto_com -> gCore (kind=soft)
    assert!(c.add_edge(&mut conn, "nierto_com", "geodine", &serde_json::json!({"kind": "hard"})).unwrap().ok);
    assert!(c.add_edge(&mut conn, "geodine", "gflow", &serde_json::json!({"kind": "hard"})).unwrap().ok);
    assert!(c.add_edge(&mut conn, "gflow", "gCore", &serde_json::json!({"kind": "hard"})).unwrap().ok);
    assert!(c.add_edge(&mut conn, "gCore", "ValKey", &serde_json::json!({"kind": "hard"})).unwrap().ok);
    assert!(c.add_edge(&mut conn, "nierto_com", "gCore", &serde_json::json!({"kind": "soft"})).unwrap().ok);

    // Typed get_edges via FCALL_RO
    let ge = c.get_edges(&mut conn, "nierto_com", "outgoing").unwrap();
    assert_eq!(ge.outgoing_count, 2);
    assert_eq!(ge.outgoing["geodine"]["kind"], "hard");
    assert_eq!(ge.outgoing["gCore"]["kind"], "soft");

    // Full outgoing BFS from nierto_com
    let d_all = c.deps(&mut conn, "nierto_com", None, None).unwrap();
    assert!(d_all.ok);
    assert_eq!(d_all.root, "nierto_com");
    assert_eq!(d_all.max_depth, 16);
    assert_eq!(d_all.count, 4);
    let direct_ids: Vec<&str> = d_all.direct.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(direct_ids, vec!["gCore", "geodine"]);
    let trans_ids: Vec<&str> = d_all.transitive.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(trans_ids, vec!["ValKey", "gflow"]);
    assert_eq!(d_all.by_depth["1"].len(), 2);
    assert_eq!(d_all.by_depth["2"].len(), 2);
    assert_eq!(d_all.edges.len(), 5, "all induced edges including diamond gflow->gCore");

    // Kind filter = "hard": skips nierto_com -> gCore (soft), so gCore is now depth 3 and ValKey depth 4
    let d_hard = c.deps(&mut conn, "nierto_com", None, Some("hard")).unwrap();
    assert_eq!(d_hard.count, 4);
    assert_eq!(d_hard.by_depth["1"][0].id, "geodine");
    assert_eq!(d_hard.by_depth["2"][0].id, "gflow");
    assert_eq!(d_hard.by_depth["3"][0].id, "gCore");
    assert_eq!(d_hard.by_depth["4"][0].id, "ValKey");

    // Depth cap = 2 on hard chain: only geodine (1) and gflow (2)
    let d_cap2 = c.deps(&mut conn, "nierto_com", Some(2), Some("hard")).unwrap();
    assert_eq!(d_cap2.max_depth, 2);
    assert_eq!(d_cap2.count, 2);
    assert_eq!(d_cap2.direct.len(), 1);
    assert_eq!(d_cap2.transitive.len(), 1);
    assert_eq!(d_cap2.transitive[0].id, "gflow");

    // Depth cap clamping > 64 -> 64
    let d_clamped = c.deps(&mut conn, "ValKey", Some(999), None).unwrap();
    assert_eq!(d_clamped.max_depth, 64);
    assert_eq!(d_clamped.count, 0);
    assert!(d_clamped.direct.is_empty());
    assert!(d_clamped.edges.is_empty());

    // Reverse BFS (dependents) from ValKey
    let rev = c.dependents(&mut conn, "ValKey", None, Some("hard")).unwrap();
    assert_eq!(rev.root, "ValKey");
    assert_eq!(rev.count, 4);
    assert_eq!(rev.direct.len(), 1);
    assert_eq!(rev.direct[0].id, "gCore");
    assert_eq!(rev.by_depth["2"][0].id, "gflow");
    assert_eq!(rev.by_depth["3"][0].id, "geodine");
    assert_eq!(rev.by_depth["4"][0].id, "nierto_com");

    // Remove soft edge and verify
    assert!(c.remove_edge(&mut conn, "nierto_com", "gCore").unwrap().ok);
    let ge_after = c.get_edges(&mut conn, "nierto_com", "outgoing").unwrap();
    assert_eq!(ge_after.outgoing_count, 1);
    assert_eq!(c.verify(&mut conn).unwrap(), "OK");
}

#[test]
#[ignore]
fn blast_radius_distinguishes_down_degraded_and_cascading_dependents() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let c = Constellation::new("geodineum");

    // geodine runs ONLY on node-alpha -> draining node-alpha makes geodine "down" (0 remaining)
    // gflow runs on node-alpha AND node-beta -> draining node-alpha makes gflow "degraded" (1 remaining)
    place(&mut conn, "geodine@node-alpha", "4.2", "geodine", "node-alpha", "geodine", "1");
    place(&mut conn, "gflow@node-alpha", "4.2", "gflow", "node-alpha", "gflow", "1");
    place(&mut conn, "gflow@node-beta", "4.2", "gflow", "node-beta", "gflow", "1");

    // nierto_com depends on geodine -> cascades as "dependent" at depth 2 when node-alpha drains
    c.add_edge(&mut conn, "nierto_com", "geodine", &serde_json::json!({"kind": "hard"})).unwrap();

    let br = c.blast_radius(&mut conn, "node-alpha", None, None).unwrap();
    assert!(br.ok);
    assert_eq!(br.root, "node-alpha");
    assert_eq!(br.root_shape, "1");
    assert_eq!(br.affected_placements.len(), 2);
    assert_eq!(br.total_impacted, 3, "geodine + gflow + nierto_com");

    let by_id: HashMap<&str, (&str, usize)> = br
        .affected_services
        .iter()
        .map(|s| (s.id.as_str(), (s.impact.as_str(), s.remaining_placements)))
        .collect();
    assert_eq!(by_id["geodine"], ("down", 0));
    assert_eq!(by_id["gflow"], ("degraded", 1));
    assert_eq!(by_id["nierto_com"], ("dependent", 0));
    assert_eq!(br.direct_dependents.len(), 2);
    assert_eq!(br.transitive_dependents.len(), 1);
    assert_eq!(br.transitive_dependents[0].id, "nierto_com");
    assert_eq!(br.by_depth["2"][0].id, "nierto_com");

    // Service root blast radius collects :plof:<id> and reverse dependents
    let svc_br = c.blast_radius(&mut conn, "geodine", None, Some(true)).unwrap();
    assert_eq!(svc_br.root_shape, "3.3");
    assert_eq!(svc_br.affected_placements.len(), 1);
    assert_eq!(svc_br.affected_placements[0].id, "geodine@node-alpha");
    assert_eq!(svc_br.direct_dependents.len(), 1);
    assert_eq!(svc_br.direct_dependents[0].id, "nierto_com");

    // include_placements=false omits placement fan-out on node-alpha
    let no_pl = c.blast_radius(&mut conn, "node-alpha", None, Some(false)).unwrap();
    assert!(no_pl.affected_placements.is_empty());
    assert_eq!(no_pl.total_impacted, 0);
}

#[test]
#[ignore]
fn cycle_check_covers_pair_phi_reachability_and_kahn_load_order() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let c = Constellation::new("geodineum");

    c.add_edge(&mut conn, "nierto_com", "geodine", &serde_json::json!({})).unwrap();
    c.add_edge(&mut conn, "geodine", "gflow", &serde_json::json!({})).unwrap();
    c.add_edge(&mut conn, "gflow", "gCore", &serde_json::json!({})).unwrap();
    c.add_edge(&mut conn, "gCore", "ValKey", &serde_json::json!({})).unwrap();

    // 1. Valid downhill pair
    let ok_pair = c.cycle_check(&mut conn, Some(("nierto_com", "ValKey"))).unwrap();
    assert_eq!(ok_pair.mode, "edge");
    assert!(ok_pair.acyclic);
    assert_eq!(ok_pair.valid_phi, Some(true));
    assert_eq!(ok_pair.would_cycle, Some(false));
    assert_eq!(ok_pair.reason.as_deref(), Some("ok"));
    assert!(ok_pair.path.is_empty());

    // 2. Self-edge
    let self_pair = c.cycle_check(&mut conn, Some(("gflow", "gflow"))).unwrap();
    assert!(!self_pair.acyclic);
    assert_eq!(self_pair.would_cycle, Some(true));
    assert_eq!(self_pair.reason.as_deref(), Some("self_edge"));

    // 3. Reverse edge that WOULD form a cycle (ValKey -> nierto_com when nierto_com ->* ValKey exists)
    let cyc_pair = c.cycle_check(&mut conn, Some(("ValKey", "nierto_com"))).unwrap();
    assert!(!cyc_pair.acyclic);
    assert_eq!(cyc_pair.valid_phi, Some(false));
    assert_eq!(cyc_pair.would_cycle, Some(true));
    assert_eq!(cyc_pair.reason.as_deref(), Some("would_cycle"));
    assert_eq!(cyc_pair.path, vec!["nierto_com", "geodine", "gflow", "gCore", "ValKey"]);

    // 4. Uphill edge with NO reverse path (node-alpha -> gCore): acyclic=true, valid_phi=false
    let phi_pair = c.cycle_check(&mut conn, Some(("node-alpha", "gCore"))).unwrap();
    assert!(phi_pair.acyclic);
    assert_eq!(phi_pair.valid_phi, Some(false));
    assert_eq!(phi_pair.would_cycle, Some(false));
    assert_eq!(phi_pair.reason.as_deref(), Some("phi_violation"));

    // 5. Whole-graph Kahn topological sort (load order: dependencies first)
    let g = c.cycle_check(&mut conn, None).unwrap();
    assert_eq!(g.mode, "graph");
    assert!(g.acyclic);
    assert_eq!(g.entity_count, Some(9));
    assert_eq!(g.edge_count, Some(4));
    assert!(g.cycle_nodes.is_empty());
    let pos = |id: &str| g.load_order.iter().position(|x| x == id).unwrap();
    assert!(pos("ValKey") < pos("gCore"));
    assert!(pos("gCore") < pos("gflow"));
    assert!(pos("gflow") < pos("geodine"));
    assert!(pos("geodine") < pos("nierto_com"));
    assert_eq!(g.levels.len(), 5, "5 dependency waves");

    // 6. Inject raw cycle edge directly in ValKey to prove Kahn detects cycle_nodes
    let _: i64 = redis::cmd("SADD").arg(format!("{TK}:out:ValKey")).arg("gCore").query(&mut conn).unwrap();
    let g_cyc = c.cycle_check(&mut conn, None).unwrap();
    assert!(!g_cyc.acyclic);
    assert!(g_cyc.cycle_nodes.contains(&"ValKey".to_string()));
    assert!(g_cyc.cycle_nodes.contains(&"gCore".to_string()));
}

#[test]
#[ignore]
fn unmet_requires_detects_reach_labels_active_deny_and_missing_depends_on() {
    let Some(mut conn) = connect() else { return };
    seed(&mut conn);
    let c = Constellation::new("geodineum");

    // Register a component with m.depends_on referencing one materialized edge, one unmaterialized edge, and one missing entity
    let rec_with_deps = {
        let code = layer_code("3.2").unwrap();
        let mut pd = vec![0.0f64; 24];
        let mut pr = vec!["0".to_string(); 24];
        pd[0] = code as f64 / Q48;
        pr[0] = ((code as i128) << 16).to_string();
        pd[17] = 1.0; pr[17] = (1i128 << 64).to_string();
        pd[18] = 0.25; pr[18] = (1i128 << 62).to_string();
        serde_json::json!({
            "ly": code,
            "env": "production",
            "pd": pd,
            "pr": pr,
            "m": { "depends_on": ["gCore", "gflow", "ghost_db"] }
        }).to_string()
    };
    let _: String = fcall(&mut conn, "GNODE_TOPO_REGISTER", &["app_x", "3.2", &rec_with_deps, "{}", "{}"]).unwrap();

    // Materialize app_x -> gCore and gCore -> ValKey
    c.add_edge(&mut conn, "app_x", "gCore", &serde_json::json!({})).unwrap();
    c.add_edge(&mut conn, "gCore", "ValKey", &serde_json::json!({})).unwrap();

    // Label violation: ValKey requires ["audit", "credentials"], gCore holds only ["audit"]
    c.label(&mut conn, "ValKey", &[], &["audit".into(), "credentials".into()], &[]).unwrap();
    c.label(&mut conn, "gCore", &["audit".into()], &[], &[]).unwrap();

    // Active deny: app_x -> gCore denied from 1000..1500
    c.deny(&mut conn, "app_x", "gCore", 1000, 500).unwrap();

    // Whole-constellation check at t=1200
    let u = c.unmet_requires(&mut conn, None, Some(1200)).unwrap();
    assert!(u.ok);
    assert_eq!(u.scope, "constellation");
    assert!(!u.ok_all);
    assert_eq!(u.edge_reach_violations.len(), 2);
    let v_deny = u.edge_reach_violations.iter().find(|v| v.from == "app_x" && v.to == "gCore").unwrap();
    assert_eq!(v_deny.reason, "deny");
    let v_lbl = u.edge_reach_violations.iter().find(|v| v.from == "gCore" && v.to == "ValKey").unwrap();
    assert_eq!(v_lbl.reason, "label:credentials");
    assert_eq!(v_lbl.missing_labels, vec!["credentials"]);

    assert_eq!(u.missing_depends_on.len(), 2);
    assert!(u.missing_depends_on.iter().any(|m| m.from == "app_x" && m.target == "gflow" && m.reason == "unmaterialized_edge"));
    assert!(u.missing_depends_on.iter().any(|m| m.from == "app_x" && m.target == "ghost_db" && m.reason == "missing_entity"));

    // Scoped check for app_x at t=1600 (after deny TTL expires): 0 reach violations, still 2 missing_depends_on
    let scoped = c.unmet_requires(&mut conn, Some("app_x"), Some(1600)).unwrap();
    assert_eq!(scoped.scope, "app_x");
    assert!(!scoped.ok_all);
    assert!(scoped.edge_reach_violations.is_empty(), "deny expired at t=1600");
    assert_eq!(scoped.missing_depends_on.len(), 2);

    // Fix gCore labels -> gCore scoped check becomes completely clean!
    c.label(&mut conn, "gCore", &["audit".into(), "credentials".into()], &[], &[]).unwrap();
    let gcore_ok = c.unmet_requires(&mut conn, Some("gCore"), Some(1600)).unwrap();
    assert!(gcore_ok.ok_all);
    assert!(gcore_ok.edge_reach_violations.is_empty());
    assert!(gcore_ok.missing_depends_on.is_empty());
}
