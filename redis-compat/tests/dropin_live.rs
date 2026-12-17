//! Literal drop-in proof tests for `gnode-redis` against a real ACL-scoped ValKey 8.0.0 instance.
//!
//! Notice the single-line swap: `use gnode_redis as redis;` — all downstream calls use standard
//! unmodified `redis::Commands`, `redis::AsyncCommands`, `redis::cmd`, `redis::pipe`, `PubSub`,
//! `MultiplexedConnection`, `ConnectionManager`, and `r2d2`!

use std::collections::{BTreeMap, HashSet};
use std::net::TcpListener as StdTcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

#[cfg(all(feature = "tokio-comp", feature = "connection-manager"))]
use futures::StreamExt;

// LITERAL 1-LINE LIBRARY SWAP:
use gnode_redis as redis;
#[cfg(all(feature = "tokio-comp", feature = "connection-manager"))]
use redis::AsyncCommands;
use redis::Commands;

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct TestValkey {
    child: Child,
    port: u16,
    _dir: tempfile::TempDir,
}

impl Drop for TestValkey {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_ephemeral_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn spawn_valkey_with_tenants() -> TestValkey {
    let port = free_ephemeral_port();
    let dir = tempfile::tempdir().expect("tempdir");

    let child = Command::new("/usr/local/bin/valkey-server")
        .arg("--port")
        .arg(port.to_string())
        .arg("--bind")
        .arg("127.0.0.1")
        .arg("--save")
        .arg("")
        .arg("--appendonly")
        .arg("no")
        .arg("--dir")
        .arg(dir.path())
        .arg("--loglevel")
        .arg("warning")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn /usr/local/bin/valkey-server");

    let vk = TestValkey {
        child,
        port,
        _dir: dir,
    };

    // Wait for ValKey readiness using raw upstream ::redis client (admin)
    let admin_url = format!("redis://127.0.0.1:{port}/0");
    let admin_client = ::redis::Client::open(admin_url).unwrap();
    let mut admin = None;
    for _ in 0..50 {
        if let Ok(mut con) = admin_client.get_connection() {
            if ::redis::cmd("PING").query::<String>(&mut con).ok().as_deref() == Some("PONG") {
                admin = Some(con);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut admin = admin.expect("valkey-server did not become ready");

    // Create two isolated ACL tenants
    let _: String = ::redis::cmd("ACL")
        .arg(&[
            "SETUSER",
            "gnode_client_app1",
            "on",
            ">pw_app1",
            "resetkeys",
            "~{app1}:*",
            "resetchannels",
            "&{app1}:*",
            "+@all",
            "-@dangerous",
            "+scan",
            "+eval",
            "+evalsha",
            "+script|load",
            "+script|exists",
        ])
        .query(&mut admin)
        .unwrap();

    let _: String = ::redis::cmd("ACL")
        .arg(&[
            "SETUSER",
            "gnode_client_app2",
            "on",
            ">pw_app2",
            "resetkeys",
            "~{app2}:*",
            "resetchannels",
            "&{app2}:*",
            "+@all",
            "-@dangerous",
            "+scan",
        ])
        .query(&mut admin)
        .unwrap();

    // Seed sibling tenant secret key
    let _: () = ::redis::cmd("SET")
        .arg("{app2}:secret")
        .arg("top-secret")
        .query(&mut admin)
        .unwrap();
    let _: () = ::redis::cmd("SET")
        .arg("{app2}:vault")
        .arg("do-not-delete")
        .query(&mut admin)
        .unwrap();

    vk
}

fn app1_url(port: u16) -> String {
    format!("redis://gnode_client_app1:pw_app1@127.0.0.1:{port}/0")
}

fn admin_get(port: u16, raw_key: &str) -> Option<String> {
    let client = ::redis::Client::open(format!("redis://127.0.0.1:{port}/0")).unwrap();
    let mut con = client.get_connection().unwrap();
    ::redis::cmd("GET").arg(raw_key).query(&mut con).unwrap()
}

#[test]
fn sync_dropin_commands_pipelines_scan_pubsub_emulation_and_isolation() {
    let vk = spawn_valkey_with_tenants();
    let client = redis::Client::open_for_service(app1_url(vk.port), "app1").unwrap();
    let mut con = client.get_connection().unwrap();

    // Basic string CRUD via unmodified `redis::Commands`
    let _: () = con.set("session:1", "alice").unwrap();
    let val: String = con.get("session:1").unwrap();
    assert_eq!(val, "alice");

    // Verify directly in ValKey: `{app1}:session:1` exists, bare `session:1` does NOT!
    assert_eq!(admin_get(vk.port, "{app1}:session:1").as_deref(), Some("alice"));
    assert_eq!(admin_get(vk.port, "session:1"), None);

    // MSET / MGET / DEL
    let _: () = con.mset(&[("k1", "v1"), ("k2", "v2")]).unwrap();
    let mvals: Vec<String> = con.mget(&["k1", "k2"]).unwrap();
    assert_eq!(mvals, vec!["v1", "v2"]);
    let deleted: i64 = con.del("k2").unwrap();
    assert_eq!(deleted, 1);

    // HSET / HGETALL
    let _: () = con.hset("profile:42", "role", "admin").unwrap();
    let _: () = con.hset("profile:42", "tier", "pro").unwrap();
    let map: BTreeMap<String, String> = con.hgetall("profile:42").unwrap();
    assert_eq!(map.get("role").map(String::as_str), Some("admin"));
    assert_eq!(map.get("tier").map(String::as_str), Some("pro"));

    // ZADD / ZRANGE
    let _: () = con.zadd("leaderboard", "bob", 100).unwrap();
    let _: () = con.zadd("leaderboard", "carol", 200).unwrap();
    let top: Vec<String> = con.zrange("leaderboard", 0, -1).unwrap();
    assert_eq!(top, vec!["bob", "carol"]);

    // LPUSH / BLPOP (strips `{app1}:` from returned key!)
    let _: () = con.lpush("jobs:mail", "welcome").unwrap();
    let popped: (String, String) = con.blpop("jobs:mail", 1.0).unwrap();
    assert_eq!(popped, ("jobs:mail".to_string(), "welcome".to_string()));

    // XADD / XREAD (strips `{app1}:` from returned stream key!)
    let _id: String = con.xadd("events", "*", &[("kind", "signup")]).unwrap();
    let xread_reply: redis::streams::StreamReadReply =
        con.xread(&["events"], &["0-0"]).unwrap();
    assert_eq!(xread_reply.keys.len(), 1);
    assert_eq!(xread_reply.keys[0].key, "events");

    // SCAN iterator (`scan_match` uses private `Cmd::cursor`!)
    let _: () = con.set("scan:a", "1").unwrap();
    let _: () = con.set("scan:b", "2").unwrap();
    let scanned: HashSet<String> = con
        .scan_match::<_, String>("scan:*")
        .unwrap()
        .collect();
    assert_eq!(
        scanned,
        HashSet::from(["scan:a".to_string(), "scan:b".to_string()])
    );

    // Regular `redis::pipe()`
    let (p1, p2): (String, String) = redis::pipe()
        .set("pipe:1", "one")
        .ignore()
        .set("pipe:2", "two")
        .ignore()
        .get("pipe:1")
        .get("pipe:2")
        .query(&mut con)
        .unwrap();
    assert_eq!((p1, p2), ("one".to_string(), "two".to_string()));

    // Atomic `redis::pipe().atomic()` (MULTI/EXEC with BLPOP key stripping!)
    let _: () = con.lpush("atomic:q", "msg1").unwrap();
    let (a_get, a_pop): (String, (String, String)) = redis::pipe()
        .atomic()
        .get("pipe:1")
        .cmd("BLPOP")
        .arg("atomic:q")
        .arg(1)
        .query(&mut con)
        .unwrap();
    assert_eq!(a_get, "one");
    assert_eq!(a_pop, ("atomic:q".to_string(), "msg1".to_string()));

    // Manual MULTI / EXEC
    let _: () = con.lpush("manual:q", "m2").unwrap();
    let _: String = redis::cmd("MULTI").query(&mut con).unwrap();
    let _: String = redis::cmd("GET").arg("pipe:2").query(&mut con).unwrap();
    let _: String = redis::cmd("BLPOP")
        .arg("manual:q")
        .arg(1)
        .query(&mut con)
        .unwrap();
    let exec_out: (String, (String, String)) = redis::cmd("EXEC").query(&mut con).unwrap();
    assert_eq!(exec_out.0, "two");
    assert_eq!(exec_out.1, ("manual:q".to_string(), "m2".to_string()));

    // Sync PubSub (`subscribe`, `psubscribe *`, `publish`, `get_message`) with foreign publisher
    let pub_client = client.clone();
    let vk_port = vk.port;
    let pub_thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(80));
        // Foreign tenant app2 publishes directly to {app2}:chat
        let app2_client = ::redis::Client::open(format!(
            "redis://gnode_client_app2:pw_app2@127.0.0.1:{vk_port}/0"
        ))
        .unwrap();
        let mut app2_con = app2_client.get_connection().unwrap();
        let _: i64 = ::redis::cmd("PUBLISH")
            .arg("{app2}:chat")
            .arg("foreign-leak")
            .query(&mut app2_con)
            .unwrap();

        // Tenant app1 publishes through drop-in client to bare `chat`
        let mut app1_con = pub_client.get_connection().unwrap();
        let _: i64 = app1_con.publish("chat", "hello-tenant").unwrap();
    });

    let mut sub_con = client.get_connection().unwrap();
    let mut pubsub = sub_con.as_pubsub();
    pubsub.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    pubsub.subscribe("chat").unwrap();
    let msg = pubsub.get_message().unwrap();
    assert_eq!(msg.get_channel_name(), "chat");
    assert_eq!(msg.get_payload::<String>().unwrap(), "hello-tenant");
    drop(pubsub);
    pub_thread.join().unwrap();

    // Emulated KEYS, DBSIZE, RANDOMKEY, FLUSHDB — zero leakage of `{app2}:secret`!
    let keys: Vec<String> = redis::cmd("KEYS").arg("*").query(&mut con).unwrap();
    assert!(keys.contains(&"session:1".to_string()));
    assert!(!keys.iter().any(|k| k.contains("app2") || k.contains("secret")));

    let dbsize: i64 = redis::cmd("DBSIZE").query(&mut con).unwrap();
    assert_eq!(dbsize as usize, keys.len());

    let rnd: String = redis::cmd("RANDOMKEY").query(&mut con).unwrap();
    assert!(keys.contains(&rnd));
    assert!(!rnd.contains("secret"));

    // Forbidden commands refused
    for bad in [
        vec!["FLUSHALL"],
        vec!["CONFIG", "GET", "*"],
        vec!["ACL", "LIST"],
        vec!["SELECT", "1"],
        vec!["SORT", "leaderboard", "BY", "w_*"],
    ] {
        let mut c = redis::cmd(bad[0]);
        for arg in &bad[1..] {
            c.arg(*arg);
        }
        assert!(
            c.query::<redis::Value>(&mut con).is_err(),
            "expected {:?} to be refused",
            bad
        );
    }

    // FLUSHDB clears ONLY app1 — `{app2}:secret` and `{app2}:vault` survive!
    let _: () = redis::cmd("FLUSHDB").query(&mut con).unwrap();
    let after_size: i64 = redis::cmd("DBSIZE").query(&mut con).unwrap();
    assert_eq!(after_size, 0);
    assert_eq!(
        admin_get(vk.port, "{app2}:secret").as_deref(),
        Some("top-secret")
    );
    assert_eq!(
        admin_get(vk.port, "{app2}:vault").as_deref(),
        Some("do-not-delete")
    );

    // r2d2 pool check (when feature enabled)
    #[cfg(feature = "r2d2")]
    {
        let pool = r2d2::Pool::builder().max_size(2).build(client.clone()).unwrap();
        let mut pooled = pool.get().unwrap();
        let _: () = pooled.set("pool:k", "ok").unwrap();
        let v: String = pooled.get("pool:k").unwrap();
        assert_eq!(v, "ok");
    }
}

#[cfg(all(feature = "tokio-comp", feature = "connection-manager"))]
#[tokio::test]
async fn async_dropin_multiplexed_manager_and_pubsub() {
    let vk = spawn_valkey_with_tenants();
    let client = redis::Client::open_for_service(app1_url(vk.port), "app1").unwrap();

    // 1. MultiplexedConnection with standard AsyncCommands
    let mut mux = client.get_multiplexed_async_connection().await.unwrap();
    let _: () = mux.set("ak1", "av1").await.unwrap();
    let _: () = mux.set("ak2", "av2").await.unwrap();
    let v: String = mux.get("ak1").await.unwrap();
    assert_eq!(v, "av1");

    let mv: Vec<String> = mux.mget(&["ak1", "ak2"]).await.unwrap();
    assert_eq!(mv, vec!["av1", "av2"]);

    let _: () = mux.hset("ahash", "f1", "val1").await.unwrap();
    let hf: String = mux.hget("ahash", "f1").await.unwrap();
    assert_eq!(hf, "val1");

    // Async pipeline & atomic pipeline
    let (p1, p2): (String, String) = redis::pipe()
        .set("ap1", "x")
        .ignore()
        .get("ap1")
        .get("ak1")
        .query_async(&mut mux)
        .await
        .unwrap();
    assert_eq!((p1, p2), ("x".to_string(), "av1".to_string()));

    let (t1, t2): (String, String) = redis::pipe()
        .atomic()
        .get("ap1")
        .get("ak2")
        .query_async(&mut mux)
        .await
        .unwrap();
    assert_eq!((t1, t2), ("x".to_string(), "av2".to_string()));

    // Async scan_match iterator
    let mut iter: redis::AsyncIter<String> = mux.scan_match("ak*").await.unwrap();
    let mut found = HashSet::new();
    while let Some(k) = iter.next_item().await {
        found.insert(k);
    }
    drop(iter);
    assert_eq!(
        found,
        HashSet::from(["ak1".to_string(), "ak2".to_string()])
    );

    // Async DBSIZE / FLUSHDB
    let sz: i64 = redis::cmd("DBSIZE").query_async(&mut mux).await.unwrap();
    assert!(sz >= 4);

    // 2. ConnectionManager
    let mut mgr = client.get_connection_manager().await.unwrap();
    let _: () = mgr.set("mgr:key", "mgr_val").await.unwrap();
    let mv: String = mgr.get("mgr:key").await.unwrap();
    assert_eq!(mv, "mgr_val");

    // 3. aio::PubSub with foreign tenant publishing
    let mut apubsub = client.get_async_pubsub().await.unwrap();
    apubsub.subscribe("async_ch").await.unwrap();

    let mut pub_mux = mux.clone();
    let vk_port = vk.port;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Foreign app2 publishes directly to {app2}:async_ch
        let app2_client = ::redis::Client::open(format!(
            "redis://gnode_client_app2:pw_app2@127.0.0.1:{vk_port}/0"
        ))
        .unwrap();
        let mut app2_mux = app2_client
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: i64 = ::redis::cmd("PUBLISH")
            .arg("{app2}:async_ch")
            .arg("foreign-async")
            .query_async(&mut app2_mux)
            .await
            .unwrap();

        // App1 publishes via drop-in multiplexed connection
        let _: i64 = pub_mux.publish("async_ch", "own-async-msg").await.unwrap();
    });

    let mut stream = apubsub.on_message();
    let msg = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("timeout waiting for async pubsub msg")
        .expect("stream ended");
    assert_eq!(msg.get_channel_name(), "async_ch");
    assert_eq!(msg.get_payload::<String>().unwrap(), "own-async-msg");

    // Async FLUSHDB preserves {app2}:secret
    let _: () = redis::cmd("FLUSHDB").query_async(&mut mux).await.unwrap();
    let sz_after: i64 = redis::cmd("DBSIZE").query_async(&mut mux).await.unwrap();
    assert_eq!(sz_after, 0);
    assert_eq!(
        admin_get(vk.port, "{app2}:secret").as_deref(),
        Some("top-secret")
    );
}

#[test]
fn client_from_constellation_and_env_open() {
    let _guard = ENV_LOCK.lock().unwrap();
    let vk = spawn_valkey_with_tenants();

    // 1. Client::open without GNODE_SERVICE_ID errors clearly
    std::env::remove_var("GNODE_SERVICE_ID");
    std::env::remove_var("GNODE_PROXY_SERVICE_ID");
    let err = redis::Client::open(app1_url(vk.port)).unwrap_err();
    assert!(
        err.to_string().contains("GNODE_SERVICE_ID"),
        "unexpected error: {err}"
    );

    // 2. Client::open with GNODE_SERVICE_ID=app1 works seamlessly
    std::env::set_var("GNODE_SERVICE_ID", "app1");
    let env_client = redis::Client::open(app1_url(vk.port)).unwrap();
    let mut con = env_client.get_connection().unwrap();
    let _: () = con.set("env_open_k", "works").unwrap();
    assert_eq!(
        admin_get(vk.port, "{app1}:env_open_k").as_deref(),
        Some("works")
    );
    std::env::remove_var("GNODE_SERVICE_ID");

    // 3. Client::from_constellation("app1") with temp bootstrap.env + valkey_client_app1.password
    let dir = tempfile::tempdir().unwrap();
    let creds_dir = dir.path().join("creds");
    std::fs::create_dir_all(&creds_dir).unwrap();
    std::fs::write(creds_dir.join("valkey_client_app1.password"), "pw_app1\n").unwrap();
    let bootstrap_path = dir.path().join("bootstrap.env");
    std::fs::write(
        &bootstrap_path,
        format!(
            "VALKEY_HOST=127.0.0.1\nVALKEY_PORT={}\nVALKEY_CREDS_PATH={}\n",
            vk.port,
            creds_dir.display()
        ),
    )
    .unwrap();

    // Clear password env vars so step 5 (<creds>/valkey_client_app1.password) is exercised
    for k in [
        "VALKEY_PASSWORD",
        "VALKEY_PASSWORD_FILE",
        "GNODE_REDIS_AUTH",
        "GNODE_REDIS_AUTH_FILE",
        "VALKEY_HOST",
        "VALKEY_PORT",
        "VALKEY_TLS",
    ] {
        std::env::remove_var(k);
    }
    std::env::set_var("GEODINEUM_BOOTSTRAP_FILE", &bootstrap_path);
    std::env::set_var("GEODINEUM_BOOTSTRAP_DEV", "1");

    let c_client = redis::Client::from_constellation("app1").unwrap();
    let mut c_con = c_client.get_connection().unwrap();
    let _: () = c_con.set("constellation_k", "auto_connected").unwrap();
    let got: String = c_con.get("constellation_k").unwrap();
    assert_eq!(got, "auto_connected");
    assert_eq!(
        admin_get(vk.port, "{app1}:constellation_k").as_deref(),
        Some("auto_connected")
    );

    std::env::remove_var("GEODINEUM_BOOTSTRAP_FILE");
    std::env::remove_var("GEODINEUM_BOOTSTRAP_DEV");
}
