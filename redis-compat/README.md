# `gnode-redis` — Zero-Change Drop-In `redis` Crate for Geodineum Constellations

Swap out the upstream `redis` crate (`0.26.1`) with a single `Cargo.toml` change — keeping every `redis::Client`, `redis::Commands`, `redis::AsyncCommands`, `redis::cmd(...)`, `redis::pipe()`, `PubSub`, `SCAN` iterator, and `r2d2` call unchanged — to run transparently against a multi-tenant Geodineum Constellation ValKey under `{service_id}:*` ACL isolation with zero sidecar daemon and zero extra network hop.

## 1-Line Library Switch

```toml
[dependencies]
# Before:
# redis = { version = "0.26", features = ["tokio-comp", "connection-manager"] }

# After (all `use redis::...` imports and calls stay identical):
redis = { package = "gnode-redis", path = "../gNode/redis-compat", features = ["tokio-comp", "connection-manager"] }
```

### Usage

```rust
// Option A: Zero call-site changes (set GNODE_SERVICE_ID=my_app in env)
let client = redis::Client::open("redis://gnode_client_my_app:secret@127.0.0.1:47445/")?;
let mut con = client.get_connection()?;
let _: () = redis::Commands::set(&mut con, "session:42", "ok")?; // stored as {my_app}:session:42

// Option B: Auto-discover /etc/geodineum/bootstrap.env + valkey_client_my_app.password
let client = redis::Client::from_constellation("my_app")?;
```

Shares 100% of its RESP2/RESP3 parsing, ValKey 8.0 key-spec table, deny list, reply stripping, Pub/Sub filtering, and `FLUSHDB`/`DBSIZE`/`RANDOMKEY`/`KEYS` emulation with [`gnode-proxy`](../proxy/README.md).
