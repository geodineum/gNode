# `gnode-proxy` — Geodineum Constellation RESP2/RESP3 Namespace Translator

Transparent 1:1 ValKey/Redis proxy (`SPEC-VALKEY-PROXY.md`, P-3) enabling unmodified applications in any language to join a Geodineum Constellation under strict `{service_id}:*` ValKey ACL isolation.

## Quick Start

```bash
# TCP + AUTH pass-through (default; proxy holds zero secrets)
gnode-proxy --service-id my_app --listen tcp:127.0.0.1:6379

# Unix domain socket (mode 0660; auto-authenticates upstream from credential file)
gnode-proxy --service-id my_app \
  --listen unix:/run/geodineum/proxy/my_app.sock \
  --password-file /etc/geodineum/credentials/valkey_client_my_app.password
```

## Security & Compatibility Guarantees
- **Key & channel isolation**: Every key/channel `k` is rewritten to `{<service_id>}:k` (including `__keyspace@0__:{<service_id>}:*` and receive-side `__keyevent@0__:` payload filtering). Any foreign key/channel in a reply or push frame is dropped.
- **Fail-closed command table**: Unknown commands, `SORT ... BY/GET`, `SELECT n != 0`, and admin/dangerous commands (`FLUSHALL`, `CONFIG`, `ACL`, `DEBUG`, `MODULE`, `CLUSTER`, `MIGRATE`, `FUNCTION *`, `SCRIPT FLUSH/KILL`) are refused by name.
- **Scoped emulation (v1)**: `FLUSHDB`, `DBSIZE`, `RANDOMKEY`, and `KEYS` are emulated strictly over `{<service_id>}:*` via `SCAN`, never touching sibling tenants.
- **Shared core**: Powers both this daemon and [`gnode-redis`](../redis-compat/README.md) with zero duplicated translation logic.
