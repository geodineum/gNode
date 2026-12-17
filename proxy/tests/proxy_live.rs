//! Live integration tests for `gnode-proxy` against a real throwaway ValKey 8.0.0 instance.

use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::oneshot;

use gnode_proxy::config::ProxyConfig;
use gnode_proxy::resp::{decode_resp_frame, encode_command, RespValue};
use gnode_proxy::server::ProxyServer;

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

async fn spawn_valkey_with_tenants() -> TestValkey {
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

    let mut vk = TestValkey {
        child,
        port,
        _dir: dir,
    };

    // Wait until ValKey accepts connections
    let mut ready = false;
    for _ in 0..50 {
        if let Ok(mut conn) = RespClient::connect_tcp(([127, 0, 0, 1], port).into()).await {
            if let Ok(RespValue::SimpleString(s)) = conn.cmd(&["PING"]).await {
                if s == b"PONG" {
                    ready = true;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "valkey-server did not become ready on port {port}");

    // Provision two isolated ACL tenants + seed app2's secret key
    let mut admin = RespClient::connect_tcp(([127, 0, 0, 1], port).into())
        .await
        .unwrap();

    let acl_app1 = admin
        .cmd(&[
            "ACL",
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
        .await
        .unwrap();
    assert_eq!(acl_app1, RespValue::ok());

    let acl_app2 = admin
        .cmd(&[
            "ACL",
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
        .await
        .unwrap();
    assert_eq!(acl_app2, RespValue::ok());

    // Seed sibling tenant secret key directly
    let set_secret = admin
        .cmd(&["SET", "{app2}:secret", "top-secret"])
        .await
        .unwrap();
    assert_eq!(set_secret, RespValue::ok());

    let set_secret2 = admin
        .cmd(&["SET", "{app2}:other", "do-not-touch"])
        .await
        .unwrap();
    assert_eq!(set_secret2, RespValue::ok());

    // Ensure child didn't exit early
    assert!(vk.child.try_wait().unwrap().is_none());
    vk
}

struct RespClient<S> {
    stream: S,
    read_buf: BytesMut,
    write_buf: BytesMut,
}

impl RespClient<TcpStream> {
    async fn connect_tcp(addr: SocketAddr) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self {
            stream,
            read_buf: BytesMut::with_capacity(4096),
            write_buf: BytesMut::with_capacity(4096),
        })
    }
}

impl RespClient<UnixStream> {
    async fn connect_unix(path: &std::path::Path) -> std::io::Result<Self> {
        let stream = UnixStream::connect(path).await?;
        Ok(Self {
            stream,
            read_buf: BytesMut::with_capacity(4096),
            write_buf: BytesMut::with_capacity(4096),
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> RespClient<S> {
    async fn send(&mut self, args: &[&str]) -> std::io::Result<()> {
        let raw: Vec<Vec<u8>> = args.iter().map(|s| s.as_bytes().to_vec()).collect();
        self.write_buf.clear();
        encode_command(&raw, &mut self.write_buf);
        self.stream.write_all(&self.write_buf).await
    }

    async fn read_frame(&mut self) -> std::io::Result<RespValue> {
        loop {
            if let Some(frame) = decode_resp_frame(&mut self.read_buf).expect("decode resp") {
                return Ok(frame);
            }
            let n = self.stream.read_buf(&mut self.read_buf).await?;
            assert!(n > 0, "unexpected EOF reading RESP frame");
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> std::io::Result<RespValue> {
        self.send(args).await?;
        self.read_frame().await
    }
}

#[tokio::test]
async fn tcp_proxy_crud_emulation_auth_and_isolation() {
    let vk = spawn_valkey_with_tenants().await;
    let cfg = ProxyConfig::tcp_passthrough(
        "app1",
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1",
        vk.port,
    )
    .unwrap();
    let server = ProxyServer::bind(cfg).await.unwrap();
    let proxy_addr = server.local_tcp_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    // 1. AUTH pass-through variants: AUTH <pw>, AUTH default <pw>, HELLO 3 AUTH default <pw>, foreign user refused
    {
        let mut c = RespClient::connect_tcp(proxy_addr).await.unwrap();
        assert_eq!(c.cmd(&["AUTH", "pw_app1"]).await.unwrap(), RespValue::ok());
        assert_eq!(
            c.cmd(&["AUTH", "default", "pw_app1"]).await.unwrap(),
            RespValue::ok()
        );
        let foreign_auth = c.cmd(&["AUTH", "gnode_client_app2", "pw_app2"]).await.unwrap();
        assert!(
            matches!(&foreign_auth, RespValue::Error(e) if e.starts_with(b"WRONGPASS")),
            "expected WRONGPASS, got {foreign_auth:?}"
        );
    }

    // HELLO 3 AUTH default <pw>
    {
        let mut c3 = RespClient::connect_tcp(proxy_addr).await.unwrap();
        let hello = c3
            .cmd(&["HELLO", "3", "AUTH", "default", "pw_app1"])
            .await
            .unwrap();
        assert!(
            matches!(hello, RespValue::Map(_)),
            "expected RESP3 Map from HELLO 3, got {hello:?}"
        );

        // XADD + XREAD under RESP3 returns Map with stripped stream key!
        let _id = c3
            .cmd(&["XADD", "r3stream", "*", "f", "v"])
            .await
            .unwrap();
        let xread = c3
            .cmd(&["XREAD", "STREAMS", "r3stream", "0-0"])
            .await
            .unwrap();
        match xread {
            RespValue::Map(pairs) => {
                assert_eq!(pairs.len(), 1);
                assert_eq!(pairs[0].0, RespValue::BulkString(b"r3stream".to_vec()));
            }
            other => panic!("expected RESP3 Map for XREAD, got {other:?}"),
        }
        assert_eq!(c3.cmd(&["DEL", "r3stream"]).await.unwrap(), RespValue::Integer(1));
    }

    // 2. Full CRUD + advanced commands over TCP+AUTH proxy
    let mut c = RespClient::connect_tcp(proxy_addr).await.unwrap();
    assert_eq!(c.cmd(&["AUTH", "pw_app1"]).await.unwrap(), RespValue::ok());

    // SET / GET
    assert_eq!(c.cmd(&["SET", "greeting", "hello"]).await.unwrap(), RespValue::ok());
    assert_eq!(
        c.cmd(&["GET", "greeting"]).await.unwrap(),
        RespValue::BulkString(b"hello".to_vec())
    );

    // Verify directly in ValKey that ONLY {app1}:greeting exists (bare key does not!)
    let mut admin = RespClient::connect_tcp(([127, 0, 0, 1], vk.port).into())
        .await
        .unwrap();
    assert_eq!(
        admin.cmd(&["GET", "{app1}:greeting"]).await.unwrap(),
        RespValue::BulkString(b"hello".to_vec())
    );
    assert_eq!(admin.cmd(&["GET", "greeting"]).await.unwrap(), RespValue::Null);

    // MSET / MGET / RENAME / DEL
    assert_eq!(
        c.cmd(&["MSET", "k1", "v1", "k2", "v2"]).await.unwrap(),
        RespValue::ok()
    );
    assert_eq!(
        c.cmd(&["MGET", "k1", "k2"]).await.unwrap(),
        RespValue::Array(vec![
            RespValue::BulkString(b"v1".to_vec()),
            RespValue::BulkString(b"v2".to_vec()),
        ])
    );
    assert_eq!(c.cmd(&["RENAME", "k2", "k2_renamed"]).await.unwrap(), RespValue::ok());
    assert_eq!(
        c.cmd(&["GET", "k2_renamed"]).await.unwrap(),
        RespValue::BulkString(b"v2".to_vec())
    );
    assert_eq!(c.cmd(&["DEL", "k2_renamed"]).await.unwrap(), RespValue::Integer(1));

    // Hashes
    assert_eq!(
        c.cmd(&["HSET", "user:1", "name", "alice"]).await.unwrap(),
        RespValue::Integer(1)
    );
    assert_eq!(
        c.cmd(&["HGET", "user:1", "name"]).await.unwrap(),
        RespValue::BulkString(b"alice".to_vec())
    );

    // Sorted sets + ZUNIONSTORE (dest@1 + numkeys@2)
    assert_eq!(c.cmd(&["ZADD", "zs1", "10", "a"]).await.unwrap(), RespValue::Integer(1));
    assert_eq!(c.cmd(&["ZADD", "zs2", "20", "b"]).await.unwrap(), RespValue::Integer(1));
    assert_eq!(
        c.cmd(&["ZUNIONSTORE", "zs_out", "2", "zs1", "zs2"])
            .await
            .unwrap(),
        RespValue::Integer(2)
    );
    assert_eq!(c.cmd(&["ZCARD", "zs_out"]).await.unwrap(), RespValue::Integer(2));

    // Lists + BLPOP (strips key from reply, timeout untouched)
    assert_eq!(c.cmd(&["LPUSH", "jobs", "task-1"]).await.unwrap(), RespValue::Integer(1));
    assert_eq!(
        c.cmd(&["BLPOP", "jobs", "1"]).await.unwrap(),
        RespValue::Array(vec![
            RespValue::BulkString(b"jobs".to_vec()),
            RespValue::BulkString(b"task-1".to_vec()),
        ])
    );

    // Streams: XADD + XREAD (RESP2 strips stream name)
    let _sid = c.cmd(&["XADD", "events", "*", "ev", "login"]).await.unwrap();
    let xr = c.cmd(&["XREAD", "STREAMS", "events", "0-0"]).await.unwrap();
    match xr {
        RespValue::Array(streams) => {
            assert_eq!(streams.len(), 1);
            match &streams[0] {
                RespValue::Array(pair) => {
                    assert_eq!(pair[0], RespValue::BulkString(b"events".to_vec()));
                }
                other => panic!("unexpected stream entry: {other:?}"),
            }
        }
        other => panic!("unexpected XREAD reply: {other:?}"),
    }

    // BITOP (keys from index 2)
    assert_eq!(c.cmd(&["SET", "b1", "a"]).await.unwrap(), RespValue::ok());
    assert_eq!(c.cmd(&["SET", "b2", "b"]).await.unwrap(), RespValue::ok());
    assert_eq!(
        c.cmd(&["BITOP", "OR", "b_or", "b1", "b2"]).await.unwrap(),
        RespValue::Integer(1)
    );
    assert_eq!(
        c.cmd(&["GET", "b_or"]).await.unwrap(),
        RespValue::BulkString(b"c".to_vec())
    );

    // EVAL (numkeys@2, KEYS prefixed, ARGV untouched)
    let ev = c
        .cmd(&[
            "EVAL",
            "return redis.call('GET', KEYS[1]) .. ':' .. ARGV[1]",
            "1",
            "greeting",
            "world",
        ])
        .await
        .unwrap();
    assert_eq!(ev, RespValue::BulkString(b"hello:world".to_vec()));

    // MULTI / EXEC with reply stripping inside EXEC
    assert_eq!(c.cmd(&["LPUSH", "txq", "item"]).await.unwrap(), RespValue::Integer(1));
    assert_eq!(c.cmd(&["MULTI"]).await.unwrap(), RespValue::ok());
    assert_eq!(
        c.cmd(&["GET", "greeting"]).await.unwrap(),
        RespValue::SimpleString(b"QUEUED".to_vec())
    );
    assert_eq!(
        c.cmd(&["BLPOP", "txq", "1"]).await.unwrap(),
        RespValue::SimpleString(b"QUEUED".to_vec())
    );
    // FLUSHDB inside MULTI must be refused!
    let refused_in_tx = c.cmd(&["FLUSHDB"]).await.unwrap();
    assert!(refused_in_tx.is_error(), "expected FLUSHDB inside MULTI to fail");
    let exec_res = c.cmd(&["EXEC"]).await.unwrap();
    assert_eq!(
        exec_res,
        RespValue::Array(vec![
            RespValue::BulkString(b"hello".to_vec()),
            RespValue::Array(vec![
                RespValue::BulkString(b"txq".to_vec()),
                RespValue::BulkString(b"item".to_vec()),
            ]),
        ])
    );

    // 3. Emulated ops (SCAN, KEYS *, DBSIZE, RANDOMKEY, FLUSHDB) MUST NOT see/touch {app2}:secret!
    let keys_reply = c.cmd(&["KEYS", "*"]).await.unwrap();
    let RespValue::Array(keys_arr) = keys_reply else {
        panic!("expected Array from KEYS *");
    };
    let key_names: Vec<String> = keys_arr
        .iter()
        .map(|v| String::from_utf8_lossy(v.as_bytes().unwrap()).into_owned())
        .collect();
    assert!(key_names.contains(&"greeting".to_string()));
    assert!(!key_names.iter().any(|k| k.contains("app2") || k.contains("secret")));

    let dbsize = c.cmd(&["DBSIZE"]).await.unwrap();
    assert_eq!(dbsize, RespValue::Integer(key_names.len() as i64));

    let rnd = c.cmd(&["RANDOMKEY"]).await.unwrap();
    let rnd_str = String::from_utf8_lossy(rnd.as_bytes().unwrap()).into_owned();
    assert!(key_names.contains(&rnd_str));
    assert!(!rnd_str.contains("secret"));

    // SCAN 0 returns only app1 stripped keys
    let scan = c.cmd(&["SCAN", "0", "COUNT", "1000"]).await.unwrap();
    let RespValue::Array(scan_parts) = scan else {
        panic!("expected SCAN array");
    };
    let RespValue::Array(scan_keys) = &scan_parts[1] else {
        panic!("expected SCAN keys array");
    };
    for sk in scan_keys {
        let s = String::from_utf8_lossy(sk.as_bytes().unwrap());
        assert!(!s.contains("app2") && !s.contains("secret") && !s.starts_with("{app1}:"));
    }

    // 4. Refusals: FLUSHALL, CONFIG, ACL, SELECT 1, SORT ... BY, UNKNOWNCMD
    for forbidden in [
        &["FLUSHALL"][..],
        &["CONFIG", "GET", "*"],
        &["ACL", "LIST"],
        &["SELECT", "1"],
        &["SORT", "k1", "BY", "w_*"],
        &["UNKNOWNCMD", "foo"],
    ] {
        let r = c.cmd(forbidden).await.unwrap();
        assert!(
            r.is_error(),
            "expected {:?} to be refused, got {:?}",
            forbidden,
            r
        );
    }
    // SELECT 0 succeeds
    assert_eq!(c.cmd(&["SELECT", "0"]).await.unwrap(), RespValue::ok());

    // 5. FLUSHDB deletes ONLY app1 keys — {app2}:secret survives!
    assert_eq!(c.cmd(&["FLUSHDB"]).await.unwrap(), RespValue::ok());
    assert_eq!(c.cmd(&["DBSIZE"]).await.unwrap(), RespValue::Integer(0));
    assert_eq!(c.cmd(&["RANDOMKEY"]).await.unwrap(), RespValue::Null);
    assert_eq!(
        admin.cmd(&["GET", "{app2}:secret"]).await.unwrap(),
        RespValue::BulkString(b"top-secret".to_vec())
    );
    assert_eq!(
        admin.cmd(&["GET", "{app2}:other"]).await.unwrap(),
        RespValue::BulkString(b"do-not-touch".to_vec())
    );

    let _ = tx.send(());
    handle.await.unwrap();
}

#[tokio::test]
async fn unix_socket_proxy_auto_auth_and_pubsub_isolation() {
    let vk = spawn_valkey_with_tenants().await;
    let sock_dir = tempfile::tempdir().unwrap();
    let sock_path = sock_dir.path().join("app1.sock");

    let cfg = ProxyConfig::unix_socket(
        "app1",
        &sock_path,
        "127.0.0.1",
        vk.port,
        Some("pw_app1".into()),
    )
    .unwrap();
    let server = ProxyServer::bind(cfg).await.unwrap();

    // Verify 0660 permissions on the Unix socket
    let mode = std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o660, "expected 0660 mode on unix socket");

    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });

    // Unix socket client does NOT need to send AUTH
    let mut sub = RespClient::connect_unix(&sock_path).await.unwrap();
    assert_eq!(sub.cmd(&["SET", "ux_k", "ux_v"]).await.unwrap(), RespValue::ok());
    assert_eq!(
        sub.cmd(&["GET", "ux_k"]).await.unwrap(),
        RespValue::BulkString(b"ux_v".to_vec())
    );

    // Subscribe to channel `news` and pattern `alerts.*`
    sub.send(&["SUBSCRIBE", "news"]).await.unwrap();
    let sub_ack = sub.read_frame().await.unwrap();
    assert_eq!(
        sub_ack,
        RespValue::Array(vec![
            RespValue::BulkString(b"subscribe".to_vec()),
            RespValue::BulkString(b"news".to_vec()),
            RespValue::Integer(1),
        ])
    );

    sub.send(&["PSUBSCRIBE", "*"]).await.unwrap();
    let psub_ack = sub.read_frame().await.unwrap();
    assert_eq!(
        psub_ack,
        RespValue::Array(vec![
            RespValue::BulkString(b"psubscribe".to_vec()),
            RespValue::BulkString(b"*".to_vec()),
            RespValue::Integer(2),
        ])
    );

    // Foreign tenant app2 publishes directly to {app2}:news and {app2}:alerts.sec
    let mut app2_pub = RespClient::connect_tcp(([127, 0, 0, 1], vk.port).into())
        .await
        .unwrap();
    assert_eq!(
        app2_pub
            .cmd(&["AUTH", "gnode_client_app2", "pw_app2"])
            .await
            .unwrap(),
        RespValue::ok()
    );
    app2_pub
        .cmd(&["PUBLISH", "{app2}:news", "foreign-secret-1"])
        .await
        .unwrap();
    app2_pub
        .cmd(&["PUBLISH", "{app2}:alerts.sec", "foreign-secret-2"])
        .await
        .unwrap();

    // App1 publishes through unix proxy to `news` (matches both `news` and `*`) and `alerts.cpu` (matches `*`)
    let mut app1_pub = RespClient::connect_unix(&sock_path).await.unwrap();
    assert_eq!(
        app1_pub.cmd(&["PUBLISH", "news", "hello-app1"]).await.unwrap(),
        RespValue::Integer(2)
    );
    assert_eq!(
        app1_pub
            .cmd(&["PUBLISH", "alerts.cpu", "high-load"])
            .await
            .unwrap(),
        RespValue::Integer(1)
    );

    // Subscriber receives ONLY app1's messages, with prefixes stripped!
    let mut received = Vec::new();
    for _ in 0..3 {
        let m = tokio::time::timeout(Duration::from_secs(3), sub.read_frame())
            .await
            .expect("timeout reading pubsub message")
            .unwrap();
        received.push(m);
    }
    assert!(received.contains(&RespValue::Array(vec![
        RespValue::BulkString(b"message".to_vec()),
        RespValue::BulkString(b"news".to_vec()),
        RespValue::BulkString(b"hello-app1".to_vec()),
    ])));
    assert!(received.contains(&RespValue::Array(vec![
        RespValue::BulkString(b"pmessage".to_vec()),
        RespValue::BulkString(b"*".to_vec()),
        RespValue::BulkString(b"news".to_vec()),
        RespValue::BulkString(b"hello-app1".to_vec()),
    ])));
    assert!(received.contains(&RespValue::Array(vec![
        RespValue::BulkString(b"pmessage".to_vec()),
        RespValue::BulkString(b"*".to_vec()),
        RespValue::BulkString(b"alerts.cpu".to_vec()),
        RespValue::BulkString(b"high-load".to_vec()),
    ])));

    // Unsubscribe exits Pub/Sub mode cleanly back to normal commands
    sub.send(&["UNSUBSCRIBE", "news"]).await.unwrap();
    let _ = sub.read_frame().await.unwrap();
    sub.send(&["PUNSUBSCRIBE", "*"]).await.unwrap();
    let unsub_ack = sub.read_frame().await.unwrap();
    assert_eq!(
        unsub_ack,
        RespValue::Array(vec![
            RespValue::BulkString(b"punsubscribe".to_vec()),
            RespValue::BulkString(b"*".to_vec()),
            RespValue::Integer(0),
        ])
    );
    assert_eq!(
        sub.cmd(&["PING"]).await.unwrap(),
        RespValue::SimpleString(b"PONG".to_vec())
    );

    let _ = tx.send(());
    handle.await.unwrap();
}
