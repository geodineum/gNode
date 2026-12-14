# gNode ValKey Functions

This directory contains 23 Lua function libraries (210 functions) loaded into ValKey
via `./scripts/load-valkey-functions.sh`. Functions are first-class ValKey artifacts:
persisted, replicated, and callable via `FCALL` from any language.

## Loading

```bash
# Load every library discovered in base + registered extension dirs
./scripts/load-valkey-functions.sh
```

The script scans this directory plus any extension `functions/`
directories registered via `GNODE_EXT_<NAME>_PATH` or `GNODE_EXT_DIR`
(see [`docs/writing-extensions.md`](../../docs/writing-extensions.md)).

## Base Libraries (23)

### Core & Utilities
| Library | Functions | Purpose |
|---------|-----------|---------|
| `gnode_core` | 9 | Core utilities |
| `gnode_utils` | 8 | Key building, metrics, validation |
| `gnode_hash` | 8 | Hash field operations |
| `gnode_lock` | 4 | Distributed locking |
| `gnode_transaction` | 5 | Atomic multi-key operations |

### Discovery & Topology
| Library | Functions | Purpose |
|---------|-----------|---------|
| `gnode_topology` | 1 | Published schema reader (`GNODE_SCHEMA_GET`) |
| `gnode_topo` | 27 | The one topology distributed bus: entities, edges, placements, routing, reach (geometric queries run in daemon Horon) |
| `gnode_node` | 12 | Node registration + metrics |
| `gnode_site` | 13 | Site management + discovery |

### Streaming & Messaging
| Library | Functions | Purpose |
|---------|-----------|---------|
| `gnode_stream` | 26 | Stream ops + consumer groups |
| `gnode_protocol` | 6 | JSON/RESP3 encoding |
| `gnode_pubsub` | 5 | Channel-based pub/sub |
| `gnode_broadcast` | 4 | Pub-sub without consumer groups |
| `gnode_group` | 9 | Application-level consumer groups |
| `gnode_direct` | 5 | Direct channel provisioning |

### Data & Caching
| Library | Functions | Purpose |
|---------|-----------|---------|
| `gnode_cache` | 9 | Cache operations with TTL |
| `gnode_batch` | 11 | Batch multi-key operations |
| `gnode_batch_resp3` | 3 | RESP3 batch responses |

### Operations
| Library | Functions | Purpose |
|---------|-----------|---------|
| `gnode_config` | 13 | Configuration management |
| `gnode_gcore_config` | 9 | gCore configuration and secrets managers (`GCORE_MGR_*`) |
| `gnode_analytics` | 3 | Server-side visitor analytics |
| `gnode_monitoring` | 7 | System monitoring |
| `gnode_resilience` | 13 | Circuit breaker, idempotency, leader election |

## Optional Extension Libraries

Additional libraries ship via signed extension bundles. They are
discovered from `$GNODE_EXT_DIR` and loaded by the same script after
the base libraries. See [`docs/writing-extensions.md`](../../docs/writing-extensions.md)
for the discovery and signing protocol.

Companion (signed) extension: [geodineum/gNode-CMS](https://github.com/geodineum/gNode-CMS)
 — `gnode_asset` (10 functions).

## Calling Functions

```bash
# CLI
./scripts/valkey-cli-secure.sh FCALL GNODE_CACHE_GET 1 "mysite:cache" "user:123"

# Read-only variant (safe for replicas)
./scripts/valkey-cli-secure.sh FCALL_RO GNODE_TOPO_GET_ENTITY 1 "{geodineum}:gnode:constellation" "MyService"
```

## Conventions

- All functions use `server.*` API (ValKey 7.2+), never `redis.*`
- All `cjson.encode`/`cjson.decode` calls wrapped in `pcall`
- Keys follow `{site_id}:namespace:key` pattern for ACL isolation
- See [`COMMAND_SCHEMA.md`](../../COMMAND_SCHEMA.md) for every function's keys, arguments and return value
