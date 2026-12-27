# gNode — Integration Contract

**Role:** Stateless Rust daemon (std threads, each subsystem blocking on its own tokio runtime) that owns the RESP3 command-stream wire protocol, unified multi-tenant routing, the one-topology system, and the signed-extension pipeline between PHP services and ValKey. All state lives in ValKey; the daemon rediscovers everything on restart.

> This file is the human-readable **integration contract** — the wire format, stream keys, how to send a command, and the signed-extension expectation. For the exhaustive catalog of every command and Lua function, see **[COMMAND_SCHEMA.md](COMMAND_SCHEMA.md)** (do not duplicate it here).

---

## 1. PROVIDES (interfaces other components may rely on)

| Interface | Kind | Signature / Key | Evidence |
|---|---|---|---|
| Daemon commands | command | 52 base commands across 10 categories (system, geometric/Horon mesh, custom spatial topologies, one topology edges, service, introspection, config, stream, direct_channel [incl. `pq_handshake`], diagnostic) + 19 CMS extension commands (via standalone out-of-process `gnode-cms-worker` or `--features legacy-inprocess-cms`), delivered via RESP3 `XADD` to the unified stream | COMMAND_SCHEMA.md, daemon/src/integration/handlers/ |
| ValKey Lua functions | fcall | `FCALL <function_name> <numkeys> [keys...] [args...]` — 23 base libraries (210 functions) + 1 CMS library (10 functions) = **220** total, registered via `FUNCTION LOAD` (ValKey 7.2+) | COMMAND_SCHEMA.md, daemon/functions/*.lua |
| Unified stream | stream | `{site_id}:gnode:unified:{environment}` — RESP3 command stream, field aliases resolved by `utils::field_names` | config.rs, COMMAND_SCHEMA.md |
| Response polling key | stream (kv) | `SET {ss}:res:{request_id} '<json>' EX 10` — written by daemon after execution (sole local reply channel after T-D retirement of legacy `t=r`/`t=br` stream writes; relay `Deny`/`NotFound`/`Error` verdicts write `{origin}:res:{id}` + signed PQ receipt without `t=r` XADD; legacy `relayed: true` stream ack gated behind `GNODE_LEGACY_RELAY_ACK=true`, default `false`; `_rr` callee→daemon and `_rf` daemon→origin relay transport intact) | COMMAND_SCHEMA.md, integration/response_key.rs `RESPONSE_TTL_SECS`, integration/relay/reply.rs `RELAYED_REPLY_TTL_SECS` (300 s) |
| Receipt stream | stream | `XADD {site_id}:gnode:receipts:{environment}` — signed durable receipt per keyed response and relay verdict (`st=ok\|failed\|refused`, plus optional R-4 routing receipt fields `placement`, `rr_counter`, and `st=relayed` when recording relay placement decisions). Strict Post-Quantum policy (`NodeSigner`): default `hybrid-ed25519-mldsa65` (RFC 8032 Ed25519 strict + NIST FIPS 204 ML-DSA-65 deterministic), plus `ml-dsa-65` and `hmac-sha3-256`; **standalone `ed25519` is retired and rejected fail-closed** (refused via `GNODE_RECEIPT_ALG=ed25519` and `Receipt::verify`); legacy `ed25519:<64-hex>` keyfiles auto-upgrade atomically (`0600`) to `hybrid-ed25519-mldsa65:<128-hex>` on load. Verifiers resolve `signer` via `{topology_ns}:gnode:receipt_pubkeys` HASH; MINID trim: what every `geodineum-store:*` group has acknowledged goes at 3 d, nothing stays past 30 d (STORE's groups asked at most once a minute per stream) | integration/receipt.rs, daemon/src/pq_crypto.rs, daemon/tests/receipt-vectors.json |
| Health stream | stream | `{site_id}:gnode:health` — **no suffix**: the key `gnode_site.lua` provisions and reports through stream discovery, which is what publishers and the daemon meet on. Groups: `gnode-workers` (dynamic discovery path) and `gnode-daemon` (static fallback); a message is acked by whichever group read it. The daemon reads a health entry only to ack it: load is derived from its own observations (rows below), never from what a provider reports | config.rs `build_health_stream_key`, integration/processor/stream_reader.rs, consumer_groups.rs |
| Node observation | stream | `XADD {topology_ns}:gnode:health … t=rq by=gnode si=<node_id> cmd=<command> lat=<ms> ok=0\|1 ts=<ms>`, `MAXLEN ~ 2000`, one per command the daemon EXECUTES (Ordered lane). The daemon running a command is the provider for that work, so the observation names the node and its load lands on the node entity's `aggregate_load` — the axis "route to the least busy node" reads. Skipped entirely when `GNODE_SAMPLER=off` | integration/command_processor.rs |
| Relay observation | stream | `XADD {target_site}:gnode:health … t=rq by=gnode si=<target> cmd=<command> lat=<ms> ok=0\|1 ts=<ms>`, `MAXLEN ~ 2000`. `lat` is the ROUND TRIP — from the forward's stream entry id to the reply's, both on the target's stream, so one clock (the store's) and none of the daemon's read lag; `si` is the target entity, or the target site when `_rt` was an explicit stream key. The departure waits in `{ns}:gnode:relay:sent:<correlation_id>` (24h TTL) and whichever reader sees the reply claims it with `GETDEL`, so the observation is exactly-once across both consumer groups and both nodes. A reply read off a stream other than the target's credits nobody. A relay never answered produces no observation: `unknown`, not fast. Only the OWNING SERVICE's reply (the one carrying `_rr`) closes a trip, and it is the only reply there is: the daemon never answers a command carrying relay metadata (`_rt` or `_rr`), handler or not — `gnode-daemon` is one consumer group across nodes, so its answer would come from whichever node read the entry first and would reach the origin's `{site}:res:<id>` before the service's, a key the service's ACL cannot overwrite (`relay/reply.rs` `addressed_to_another_party`). A service that does not read its own stream is therefore never measured and never answered: a relayed `ping` to it times out, which is the truth. PRODUCER: `by=gnode` marks a record the arbitrator wrote; the sampler reads only those (`sampler.rs` `record_from_fields`). A provider's own report on the same stream (Geodine's runner writes `by=self` with its `pipeline`) is telemetry — it starts its clock after the read and never sees the queue, so it cannot inflate; counted beside the round trip it would halve the load signal. A record with no `by` is a self-report. Only the writer-lease holder aggregates, through its own consumer group `gnode-sampler` (never the workers' group, which splits messages between nodes and would let a holder aggregate a fraction of the traffic and write it as the truth) | integration/relay/roundtrip.rs, worker.rs `LoadSamplerWorker` |
| Load baseline | data | `{site}:gnode:baseline` HASH, field `<entity>\|<command>` → p50 ms. The provider's own normal, EWMA α 0.05, updated only from ticks below 1.5× inflation — without that guard a sustained overload teaches the baseline that the overload is normal | integration/sampler.rs |
| Derived load | data | `current_load` = `0.20 + 0.80·ρ` where `ρ = 1 − 1/(p50(60s) / baseline)`, the queueing identity R = R₀/(1−ρ) read backwards: 2× latency → 0.5, 4× → 0.75, 10× → 0.9. Per command, so a provider whose work is slow is not called saturated for being slow. Written on a band change (up at once, down after 2 ticks) or to refresh the stamp before the ranker abstains. `GNODE_SAMPLER=off\|shadow\|write`, shadow by default | integration/sampler.rs, worker.rs |
| Re-registration | command | `register_service` declares the whole entity only with `replace: true`; without it, leaving out an axis or colour the stored entity declares is refused with the names listed and nothing changes. Derived slots (16+) are not declarations and never count. The daemon's own declarations and `register-tools` (manifest or profile) pass `replace`; placements always replace. `geometric_discover` runs on the daemon's persistent Horon `0.21.0` `.htt` projection (`GNODE_HORON_DIR`, push-synced on register/deregister/place/health-derive with O(1) ValKey generation checks, dual-header Hybrid PQC checkpoints, and automatic legacy `.htt` PQ upgrade) and takes `absent: [name]`: entities that declare none of these (a shape without the axis declares none); an axis no shape in the layer has is an error | functions/gnode_topo.lua `register`; daemon/src/horon_mesh.rs; handlers/one_topology.rs |
| Derived axes | data | `load` (slot 16), `health` (17), `lifecycle` (18) and the per-shape slot 19 are written by the daemon's sampler and registrar through `FCALL GNODE_TOPO_SET_DERIVED` under the constellation's writer lease, never by a registering provider; a re-registration preserves them (`preserve`). Code 0.00 on a derived axis means **unknown**, never a real state. `m.ds` (seconds) is the load reading's age: written only by `GNODE_TOPO_SET_DERIVED`, preserved by a re-registration, and never touched by the health derive, which stamps its own `m.hs` | daemon/config/topology_schema.yaml, functions/gnode_topo.lua |
| Daemon heartbeat | data | `SETEX {c}:gnode:heartbeat:<env>:gnode-daemon:<node> 120`, refreshed ~60 s, one key per served constellation (`GNODE_CONSTELLATIONS`, else the namespace). Shape: CONTRACTS/heartbeat.md. Node identity and health live on the one topology; the daemon writes no `gnode:node:*` record | integration/heartbeat.rs `write_daemon_heartbeats` |
| Registration reconcile | data | Master only, every 120 s, per served constellation: each intent in `{c}:gnode:registrations` (sites and services, written at onboarding) and `{c}:gnode:registrations:components` (catalogue components, written by `register-tools --tier tool`) against its entity in `{c}:gnode:constellation:entities`; drift (shape, env, absent) logged at WARN. Never writes | registration_intent.rs `reconcile_served` |
| Scale-out and sickness signals | stream | `{c}:signals:global:stream`, one per served constellation, written through Pro gNode-SIGNALS `FCALL GNODE_SIGNAL_PUBLISH` by the constellation's writer-lease holder; entry fields `fingerprint, producer, schema_version, timestamp_fp, payload` (the library's), `payload` JSON `{constellation, kind: scale_out\|sick, state: start\|clear, subject, since, at, node, detail, producer: gnode-daemon@<ver>, schema_version: 1, fingerprint, timestamp_fp}`. One entry when a condition starts and one when it clears, never per tick. `scale_out`: the sampler's suggestion (I ≥ max(3, (b+2)/b) on 3 consecutive ticks, the record's `m.scale_out`), subject the entity (a node or a service), `detail {inflation, since_ticks, tier: node\|service}`; starts on the first tick it holds, clears after 3 ticks without it; written only with `GNODE_SAMPLER=write`. `sick`: a placement whose health reads `dead` (its heartbeat older than 75 s), subject the placement id, `detail {of, on, heartbeat, health}`; starts on the second dead pass (15 s apart), clears after two passes not dead or when the placement goes. A clear carries the start's `since` and `detail`; `at` is the transition's time (s), `timestamp_fp` its Q64.64 (decimal raw). `fingerprint` = SHA3-256 of `gnode-signal\|1\|<c>\|<kind>\|<state>\|<subject>\|<since>`, so a retried transition dedups and a new episode does not. Open conditions: `{c}:gnode:signals:open` HASH `<kind>\|<subject>` → `{since, detail}`, so a restart or a new lease holder neither repeats a start nor loses a clear. Without the library (`FUNCTION LIST LIBRARYNAME gnode_signal` empty, or the publish answers `Function not found`) nothing is published or recorded, one INFO line per process, asked again every 5 min; any other publish error is one WARN and the same transition is retried each pass. Read with plain `XRANGE` or `GNODE_STREAM_GROUP_READ` in a consumer group of your own | integration/signals.rs, worker.rs `LoadSamplerWorker`, constellation_worker.rs `sick_placements` |
| Broadcast stream | stream | `{topology_ns}:gnode:broadcast:global` — one-to-many, environment-independent; the daemon reads it with `XREAD` from `$` (no group) and trims it to 5 min (`MINID`). An event is `type=<event>` plus `data=<json>`. Events after which the daemon re-reads site discovery at once and wakes its workers to subscribe (one re-read per batch): `site_registered` (`data {site_id, environment, constellation, ts}`, written by `onboard-service.sh` once a registration is complete), `component_deployed` (`data {component, rev, node, ts}`, written by the installer's deploy sweep after a pull whose build and restart succeeded), `environment_changed` (`data {site_id, new_environment, ts}`, `geodineum env set`), `service_registered`, `service_deregistered`. Writers are best effort and write to the constellation the entity is in; the 60 s discovery poll stays the reconciliation, so a lost event costs at most one interval. Per-site `{site_id}:gnode:broadcast` streams written by some Lua functions are not read by the daemon | integration/processor/broadcast_reader.rs `triggers_discovery_refresh`, daemon.rs, stream_discovery.rs `refresh_now` |
| Field-alias resolver | method | `utils::get_field(map, keys) -> String` — resolves canonical alias lists | utils.rs (alias lists) |
| Inter-service routing | command | Commands carrying `_rt` (relay target) are routed to the target site's unified stream; The forward stamps `_rr` (the stream it was read from) and `ss` (that stream's site) over whatever the caller wrote, so a target may scope its answer by either (`relay/reply.rs` `stamp_origin`). Resolution: explicit stream key (contains `:gnode:`) → JSON capability query (`{layer, facets, axes}`, resolved through the one topology to a service, sites dropped, ranked by health, then `execution_priority`, then oldest registration) → service id, then its ring of placements. A site id is refused (sites take no relayed commands) (`router.rs`). The source of a relay is the hash tag of the stream the command was read from, never the `ss` field | README.md, integration/relay/router.rs |
| Lane execution | method | `Lane::Concurrent` (async-spawned, no ordering) vs `Lane::Ordered` (synchronous inline, bounded by `GNODE_ORDERED_TIMEOUT_MS` socket deadline + per-tenant fail-fast bulkhead so one slow tenant never starves others). 7 Ordered commands: `channel_open`, `channel_close`, `config_set`, `topology_edge_add`, `topology_edge_remove`, `topology_edge_list`, `topology_edge_validate` | COMMAND_SCHEMA.md, integration/handlers/types.rs, integration/ordered_lane.rs |
| Batch wrapper | command | `c=batch`, `p='{"commands":[{"id":...,"c":...,"p":{}}]}'` — groups commands for atomic-ish processing | COMMAND_SCHEMA.md |
| Topology schema | data | One schema file, `topology_schema.yaml`, with a body map per shape (node, component, site, app, daemon, placements). **Counts are not quoted here** — read the published schema (`FCALL_RO GNODE_SCHEMA_GET <ns> <shape key>`); a number copied into prose drifts from the YAML silently. Pro named topologies `{c}:gnode:topo:<name>` run on the same library | daemon/config/topology_schema.yaml, daemon/src/topology_schema.rs |
| Tool affordances | data | Component entities (shape 2) carry `metadata.affordances` — a list of `scheme:target` pointers saying how to ask that component what it can do: `describe:<component>` (machine-readable command schemas), `cli:<repo>/geodeploy.yaml` (the manifest declaring its commands; `geodineum --help` renders them), `doc:<repo>/<path>` (the floor). Returned verbatim by `service_describe` under `metadata` | daemon/src/tool_registration.rs; the catalogue is the installer's `config/ecosystem_tools.yaml` (Geodineum repo; `/etc/geodineum/ecosystem_tools.yaml` first when present) |
| Signed-extension loader | method | Verifies Ed25519 + optional NIST FIPS 204 ML-DSA-65 (`extension.pq.sig`) extension directories against the versioned rotatable `AUTHOR_KEYSET` (`key_id`, `Active`/`Deprecated`/`Revoked` status, `GNODE_EXT_REQUIRE_PQ` policy gate): at build time (`build.rs`), Lua load time (`gnode-daemon verify-extension`), and out-of-process v2 worker supervision (`ext_supervisor`, `gnode-ext-ipc-v1` with host-mediated site-scoped `valkey_fcall` RPC). Offline keygen/signing via `gnode-daemon pq-keygen` and `gnode-daemon sign-worker` | daemon/build.rs, ext_author.rs, ext_verify.rs, ext_supervisor.rs, main.rs |
| Daemon CLI | method | `gnode-daemon start\|stop\|status\|register-tools\|verify-extension\|dump-schema\|pq-keygen\|sign-worker\|receipt-keygen\|receipt-pubkey\|receipt-sign\|receipt-verify`; flags `--node-id` (`--daemon-name`), `--master`, `--node-type`, `--environment` (default `all`), `--topology-namespace`, `--stream-prefix`, `--stream-config`, `--node-config-dir`, `--ext-path`; `dump-schema`, `verify-extension`, `pq-keygen`, `sign-worker`, and `receipt-*` run offline (no ValKey needed) | daemon/src/main.rs |
| Environment | config | Connection: `VALKEY_HOST`, `VALKEY_PORT`, `VALKEY_USER`, `GNODE_REDIS_AUTH` or `GNODE_REDIS_AUTH_FILE` (`VALKEY_PASSWORD_FILE`). Identity: `GNODE_TOPOLOGY_NAMESPACE`, `GNODE_STREAM_PREFIX`, `GNODE_NODE_ID`, `GNODE_NODE_TYPE`, `GNODE_ENVIRONMENT`, `GNODE_MASTER`, `GNODE_CONSTELLATIONS`. `GNODE_LOG_LEVEL`. Paths: `GNODE_EXT_DIR`, `GNODE_FUNCTIONS_DIR`, `GNODE_SCHEMAS_DIR`, `GNODE_TOPOLOGY_SCHEMA`, `GNODE_NODE_CONFIG_DIR`, `GNODE_RECEIPT_KEY_FILE`, `GNODE_HORON_DIR`, `GNODE_CHECKPOINT_KEY_PATH`, `GEODINEUM_BOOTSTRAP_FILE`. Crypto/Receipts: `GNODE_RECEIPT_ALG` (`hybrid-ed25519-mldsa65` [default] \| `ml-dsa-65` \| `hmac-sha3-256`; `ed25519` refused), `GNODE_EXT_REQUIRE_PQ`. Behaviour: `GNODE_LEGACY_RELAY_ACK` (default `false`; opt-in legacy `relayed: true` stream ack), `GNODE_SAMPLER` and `GNODE_SAMPLER_{TICK_SECS,WINDOW_SECS,BASELINE_WINDOW_SECS,RING,MIN_SAMPLES,ALPHA,BASELINE_GUARD,HORIZON_SECS,DOWN_TICKS}`, `GNODE_SIGNED_EXT_ONLY`, `GNODE_RATELIMIT_CAPACITY`, `GNODE_RATELIMIT_REFILL_PER_SEC`, `GNODE_ROUTING_MODE`, `GNODE_ROUTING_HINTS`; stream and batch tuning is in `docs/operations/CONFIGURATION.md` | daemon/src/main.rs, config.rs `apply_env_overrides`, ecosystem_config.rs, integration/receipt.rs, integration/sampler.rs, handlers/horon_mesh.rs |
| Writer lease and liveness | data | `{c}:gnode:cluster:writer`, the constellation's single writer, renewed every 60 s with a 180 s TTL; its holder runs the sampler, the derived writes and the signals. `{stream_prefix}:daemon:pid:{env}:{node}` is the daemon's pid key (TTL refreshed to 120 s). `{site}:gnode:endpoints` is the default endpoint registry of `discover_with_endpoints`. `{site}:req:{id}` holds the body of a key-based command | integration/lease.rs `RENEW_INTERVAL_SECS`, `LEASE_TTL_SECS`, daemon.rs, handlers/service.rs, compute_handler.rs |

---

## 2. CONSUMES / REQUIRES (what gNode needs, and from whom)

| Need | From component | Expected format | Evidence |
|---|---|---|---|
| Stream input | ValKey 7.2+ (unified streams + consumer groups) | `XREAD`/`XREADGROUP` on `{site_id}:gnode:unified:{env}` returns `[[stream_key, [[entry_id, [field,value,...]],...]],...]` with canonical field aliases (`t,id,c,p,ss,sn,ts,…`) | config.rs, utils.rs, command_processor.rs |
| Function execution | ValKey Lua functions (daemon/functions/*.lua) | `FCALL <fn> <numkeys> [keys...] [args...]`; responses are JSON strings (pcall-wrapped `cjson.encode`) | COMMAND_SCHEMA.md, daemon/functions/gnode_stream.lua |
| Site discovery | the site registry (`gnode:sites:registry`, `{gcore:sites}:registry`, `gnode:site:<id>:meta` `active_environment`, written by `GNODE_PROVISION_SERVICE`) and the one topology (4.2 placements on this node) | `StreamDiscoveryManager` re-reads `GNODE_SERVICE_LIST_ALL` + `GNODE_SERVICE_GET_ALL_STREAMS` and this node's placements (`{service}:gnode:unified:<env>:<node>`) every 60 s and on a broadcast event (row above), then signals the worker to subscribe to new streams | stream_discovery.rs, daemon.rs, consumer_groups.rs |
| Relay permission | REACH labels + the TTL deny list in the constellation key | `GNODE_TOPO_CAN_REACH` once per relayed command: φ(target) < φ(caller) or a declared peer, env ∈ {caller's, global}, requires ⊆ holds, no live deny; undeclared ⇒ refused (fail closed); sites are never relay targets | integration/relay/router.rs, consumer_groups.rs, functions/gnode_topo.lua |
| Named topologies | Pro gNode-TOPO commands | `{c}:gnode:topo:<name>` stored by `gnode_topo.lua`, indexed in `{c}:gnode:topo:registry` / `{c}:gnode:topo:by_type:<t>`; `GNODE_TOPO_CREATE/LIST/DELETE` take `keys[1]` = the index key and refuse a topology key of another hash tag or not `{c}:gnode:topo:<name>` | functions/gnode_topo.lua |
| Geometric input | Caller (PHP gNode-Client, the CLI, a manifest) | A declaration by NAME: shape, axes as words of the shape's vocabulary, labels; the daemon encodes the Q64.64 point through the compiled `topology_schema.yaml` and the Lua stores records, indexes and facet sets under `{c}:gnode:constellation:*` | COMMAND_SCHEMA.md, daemon/functions/gnode_topo.lua |
| Signal publication (optional) | Pro gNode-SIGNALS (library `gnode_signal`, loaded by the master's loader) | `FCALL GNODE_SIGNAL_PUBLISH 1 <stream> <payload_json>` → `{ok, msg_id, deduped}`; absent ⇒ the daemon publishes nothing and runs as before | integration/signals.rs |
| DTAP environment | Caller (embedded in stream key) | Environment suffix on the stream key (`testing|staging|acceptance|production`) must match the daemon's `--environment` filter | config.rs (`DTAP_ENVIRONMENTS`) |

---

## 3. Wire formats

Field names are **canonical aliases** resolved EXACTLY by `daemon/src/utils.rs::field_names`, except `ri`, `bi`, `tc`, `_rt`, `_rr` and `_gh`, which are fixed names read by `integration/processor/resp3_protocol.rs`. Producers should emit the canonical-first (compact) name; legacy aliases resolve identically but are discouraged. `t` is `c` (command), `r` (response), `bc` (batch command), `br` (batch response); `b` and `i` are read as a batch and an init entry. `_cr` is written by the daemon on its batch responses; callers do not set it.

### 3.1 Field-name alias table

| Canonical | Aliases | Meaning |
|---|---|---|
| `t` | `type` | message type |
| `id` | `request_id` | request id |
| `c` | `cmd`, `command`, `command_name` | command name |
| `p` | `params`, `parameters` | params (JSON string) |
| `ss` | `source_site`, `service_id`, `site_id`, `st` | source site |
| `sn` | `source_node`, `node_id`, `n` | source node |
| `ds` | `dest_site` | dest site |
| `dn` | `dest_node` | dest node |
| `st` | `s`, `status` | status (**response only**) |
| `r` | `result` | result |
| `e` | `error` | error message |
| `ri` | — | request_id (in response) |
| `ts` | `timestamp` | timestamp |
| `bi` | — | batch_id |
| `tc` | — | total_count |
| `_rt` | — | relay_target |
| `_rr` | — | relay_reply_to |
| `_gh` | — | group_hint |
| `pz` | `persist`, `persistence` | persistence mark (any entry): `1` kept by STORE, `0` never kept, absent = detectors decide |

> **`st` is overloaded.** In a command (`t=c`) `st` = source_site; in a response (`t=r`) `st` = status. The daemon disambiguates by the `t` field. `st`-as-source-site and `n`-as-source-node are **LEGACY** aliases (COMMAND_SCHEMA.md). New writers MUST use `ss`/`sn`.

**Unclassifiable entries.** An entry whose type field (`t`/`type`) resolves to
nothing is neither command nor response: it is ACKed and dropped, and the
daemon logs a rate-limited warning (one line per 30 s, with a suppressed
count) naming the reader, entry id, and field keys present. A malformed
producer is visible in the journal, never silent.

### 3.2 Message shapes

**Command (`t=c`):**
```json
{"id":"", "t":"c", "c":"command_name", "p":"{...json...}", "ss":"source_site", "sn":"source_node", "ts":"<milliseconds>"}
```

**Response (`t=r`):**
```json
{"id":"", "t":"r", "st":"ok|error", "r":"{...json...}", "e":"error message", "ri":"<request_id>", "ts":"<milliseconds>"}
```

**Batch command (`t=bc`):**
```json
{"id":"", "t":"bc", "bi":"batch_id", "tc":"<count>", "p":"{\"commands\":[{\"id\":\"...\",\"c\":\"...\",\"p\":{}}]}"}
```

**Response polling key JSON** (plain JSON, *not* field-pair format):
```json
{"id":"", "status":"ok|error", "result":{...}, "error":null, "timestamp":<float>}
```

**Stream response (XREAD):** `[[stream_key, [[entry_id, [field1, value1, field2, value2, ...]],...]],...]`

**Topology entity JSON:**
```json
{"id":"", "sh":"3.3", "ly":<layer code>, "ro":<registration order>, "env":"production", "pd":[24 doubles], "pr":[24 Q64.64 raw strings], "q":{axis: ordered value}, "c":{facet:[values]}, "m":{metadata}, "ra":<registered at, unix s>}
```

A placement (shapes 4.1, 4.2) also carries `of` (the component or service), `on` (the node), `hb` (heartbeat) and `w` (ring weight).

**Declaration:** `{id, shape, environment, axes: {axis: word | [words] | fraction}, metadata}`. The daemon encodes the words through the published per-shape schema (`<tk>:schema:<shape>`) and refuses a word it does not know; callers never send coordinates.

**FCALL args (Lua):** positional, auto-JSON-encoded for non-scalar; keys array first, then args array per ValKey function spec.

### 3.3 Field requirement / type by message type

| Field | Command (`t=c`) | Response (`t=r`) | Type |
|---|---|---|---|
| `t` | required | required | scalar |
| `id` | required | — | scalar |
| `c` | required | — | scalar |
| `p` | required | — | **JSON-string** |
| `ss` | required | — | scalar |
| `sn` | required | — | scalar |
| `ts` | required (ms) | required (ms) | scalar |
| `st` | — | required (status) | scalar |
| `r` | — | optional | **JSON-string** |
| `e` | — | optional | scalar |
| `ri` | — | required | scalar |

---

## 4. Public types

```text
daemon::Command            { id, command, parameters: serde_json::Value, site_id, node_id, timestamp }
daemon::Response           { id, status: ok|error, result: Option<Value>, error: Option<String>, timestamp, batch_id, sequence }
handlers::types::Lane      enum { Concurrent (default, async-spawned), Ordered (synchronous inline) }
handlers::types::CommandDescriptor
                           { name, category, description, params_schema: JSONSchema, returns_schema: JSONSchema, example, async_capable, lane }
integration::RelayDecision enum { Forward { target_site_id, target_stream_key, target_entity_id, target_placement, rr_counter: Option<u64> }, Local, NotFound(String), Error(String) }
integration::OptimizedCommand
                           RESP3-native command struct with optional routing fields (relay_target, relay_reply_to, group_hint)
compute_handler::ComputeRequest
                           { command, parameters, requested_at, timeout_ms, site_id }
compute_handler::ComputeResponse
                           { status, result, error, error_code, computed_at, compute_time_ms, request_id }
```

---

## 5. Copy-paste: send a command and poll the response

```text
# 1. Write a command to the site's unified stream (production environment)
XADD {mysite}:gnode:unified:production *
     id   req-001
     t    c
     c    register_service
     p    {"id":"svc-1","shape":"daemon","axes":{"protocol":["gnode_stream"],"latency_class":"responsive"}}
     ss   mysite
     sn   node-1
     ts   1718000000000

# 2. Poll the response polling key (10-second TTL — poll within a few seconds)
GET {mysite}:res:req-001
# -> {"id":"req-001","status":"ok","result":{...},"error":null,"timestamp":1718000000.123}

# 3. Call a Lua function directly (the PHP client accepts ^(GNODE|GCUBE|COMMS|GC|GCORE_MGR_(CONFIG|SECRETS))_[A-Z0-9_]+$)
FCALL_RO GNODE_SCHEMA_GET 0 geodineum 3.3
# (semantic discovery is a daemon command — send `discover` via the unified stream, not FCALL)
```

Inter-service relay: add `_rt service-b` to the command fields; the daemon resolves the target service over its ring of placements, checks `GNODE_TOPO_CAN_REACH`, and forwards to the chosen placement's stream (`{site_b}:gnode:unified:{env}:{node}`). The daemon sets `_rr` to the stream the command was read from; a caller's `_rr` is overwritten.

---

## 6. Cross-deps (who else is in the loop)

- **ValKey 7.2+** — `FUNCTION LOAD`, RESP3, consumer groups, streams. gNode reads commands from unified streams, runs Lua, writes responses to `{ss}:res:{id}`.
- **PHP gNode-Client** (`gCore/gNode/gNodeClient`) & **Rust `gNode-ClientRS`** (`v0.1.0`) — `XADD` commands, poll `{site_id}:res:{id}`, call `FCALL`.
- **Geodineum-COMMS daemon** — reads `{site_id}:gnode:comms:{env}` (written by its producers; gNode neither creates nor reads it), archives to SQLite, ACKs **only after persistence**.
- **gCore** (WordPress plugin ecosystem) — consumes topology discovery and service registration via gNode-Client.
- **gTemplate** (Tera CMS extension) — relies on `GNODE_ASSET_*` and `render_template`.
- **Geodineum installer** — provisioning/bootstrap; writes `/etc/geodineum/credentials/*`, `config/dtap_schema.yaml`; the one schema is `daemon/config/topology_schema.yaml`, shipped with the daemon.

---

## 7. Signed-extension expectation

Extensions are directories under `$GNODE_EXT_DIR` (or out-of-process worker directories under `$GNODE_EXT_WORKER_DIR`):
- **v1 build-staged / Lua extensions** ship `extension.sig`, optional `extension.pq.sig` (NIST FIPS 204 ML-DSA-65), `extension.yaml`, handler files (e.g. `template/content/asset/format.rs`), and `lua_libraries` (e.g. `gnode_asset.lua`).
- **v2 out-of-process IPC workers (`ext_supervisor`, `gnode-ext-ipc-v1`)** ship `extension.yaml`, `extension.sig`, optional `extension.pq.sig`, the worker binary (e.g. `gnode-cms-worker`), and any Lua libraries; workers run under kernel `prlimit` + `env_clear()` with host-mediated site-scoped `valkey_fcall` RPC.
- `build.rs`, `gnode-daemon verify-extension <dir>`, and `ext_supervisor` run `ext_verify.rs`, which computes a canonical hash over `extension.yaml` + handler files/worker binary + lua libraries and verifies against the versioned, rotatable `AUTHOR_KEYSET` (`ext_author.rs`: `key_id`, primary fingerprint `2ff9966fcad06b6d`, lifecycle `Active`/`Deprecated`/`Revoked`, optional ML-DSA-65 pubkey). When `GNODE_EXT_REQUIRE_PQ=true`, a valid `extension.pq.sig` is mandatory alongside `extension.sig`. Offline keygen and signing use `gnode-daemon pq-keygen` and `gnode-daemon sign-worker`.

Verification is fail-soft: a failed/unsigned extension is skipped and the daemon runs with a reduced feature set. Zero-downtime rotation adds a new `Active` key entry to `AUTHOR_KEYSET`, re-signs extensions, and transitions the old key through `Deprecated` to `Revoked`.

---

## 8a. Tenants

The caller of a command is the stream it was read from; `ss` is what the caller wrote, and on a tenant's stream it is replaced. A served constellation's own tag is the daemon's and the operator's, unrestricted (clients only read it). Every other tag is a tenant, and through its own stream:

- `register_service`: only itself, shape site or app, without `holds`, `peers`, `on`, `constellation`. Services, providers and placements come from the operator's manifest.
- `deregister_service`: only itself. `topology_edge_add`/`remove`: only `from` itself.
- `stream_*`: only its own streams. `endpoint_registry`: only its own.
- `channel_open`, `direct_provision`, `channel_info`, `channel_list`, `register_format`, `topo_*`, `registry_*`, `cross_*`: refused.
- Handlers get the tenant as their site, so CMS content and assets are `{tenant}:*`. Template ids and their includes are stored as `<tenant>__<id>`.
- A reply with `_rr` is carried home only when the daemon forwarded that correlation id to the stream's owner, for that origin (`{ns}:gnode:relay:grant:<origin>:<id>`). The grant is spent when its one answer is carried home; an unanswered command's grant lapses after a week.
- Discovery (`discover`, `discover_with_endpoints`) answers a tenant with the operator-registered entities and its own records, never another tenant's site or app record (layers 3.1, 3.2: url, name, gCore managers, PHP version); the served constellation's own tag sees every record.
- Templates have no `get_env`.

`GNODE_TOPO_GEN tk` is the constellation's generation: it moves on every change a reader would see, never on reads or routing counters.

Proof: `tests/tenant-guard/attack.sh <binary>`, `tests/pickup-latency/compare.sh`.

## 8. Adherence (known cross-component facts & risks)

Verified-aligned (from ecosystem cross-check):
- **Comms message wire format** — gNode-Client (`queueCommsMessage`/`queueContactForm`), child themes and gTemplate direct-XADD all emit exactly the fields Geodineum-COMMS `parse_message` reads on brace-literal `{site_id}:gnode:comms:{env}`: scalar `id/type/timestamp/site_id/environment/priority` + JSON-string `sender/content/metadata/dispatch`. The non-prod-gating field is the **top-level scalar `environment`** (not nested `metadata.environment`). ✓
- **Unified command field names** — gNode-Client emits `t/c/p/id/ss/sn/ts`, matching `utils::field_names` (utils.rs) with no legacy `st/n` aliases. ✓
- **FCALL allowlist** — client-side `^(GNODE|GCUBE|COMMS|GC|GCORE_MGR_(CONFIG|SECRETS))_[A-Z0-9_]+$` (gNodeClient.php) covers every registered function (210 base: 201 `GNODE_*`, 9 `GCORE_MGR_*`, plus 10 CMS = 220 total). `COMMS_/GCUBE_/GC_` are reserved, unused by core. ✓
- **Signed extension** — extensions (including `gNode-CMS`) verify against the versioned rotatable `AUTHOR_KEYSET` (primary key `2ff9966fcad06b6d`) + optional ML-DSA-65 `extension.pq.sig` (`GNODE_EXT_REQUIRE_PQ`); every `GNODE_ASSET_*` the handlers call is registered in `gnode_asset.lua` (Lua registers a superset). ✓

Operator-relevant risks (design, not divergence):
- Relay permission fails closed: an undeclared pair, a layer or environment mismatch, an unmet `requires` label or a live deny is refused with its reason on the caller's verdict key.
- ⚠️ **`st` overloaded** between source_site (`t=c`) and status (`t=r`); disambiguated by `t`. New writers use `ss`. (COMMAND_SCHEMA.md)
- ⚠️ **`t` is required on every unified-stream entry.** The key-based lane acts only on `t=c` with an `id` and no inline body (the body waits under `{site}:req:{id}`). An entry without a known type is reported (one warning per stream per hour), acknowledged and not acted on: it is never taken for a request. A service's own replies on its stream carry `t=r`.
- ⚠️ **An error from the daemon never replaces a reply, on any lane:** it is written with `SET … EX 10 NX` on `{site}:res:{id}`; a reply already there stays, and a service's reply written after it replaces it.
- ⚠️ **Response polling key TTL = 10s** (response_key.rs). Slow/late pollers silently lose the response; no retry. Poll within a few seconds, handle 404 gracefully.
- ⚠️ **`Lane::Ordered` commands execute synchronously** with a hard socket timeout (`GNODE_ORDERED_TIMEOUT_MS`, default 5 s) and per-tenant fail-fast bulkhead (`ordered_lane.rs`), preventing one slow tenant from stalling other tenants while preserving ordered execution per stream.

Latent inconsistency (not a live mismatch):
- The `face_mapping` cache key is written **braced** by gCube (`content-sync.php`) and **unbraced** by other child themes; `GNODE_CACHE_SET` `build_key` (gnode_cache.lua) normalizes both to identical `{site_id}:gnode:face_mapping`. Harmless today; would split the keyspace if either ever wrote via raw `XADD`/`SET`.

Unconfirmed:
- **Health-metrics compressed field names** (`t='lu',si,l,cpu,mem,rq,lat,err,ts`) on `{site_id}:gnode:health` — producer (gNode-Client `HealthMetrics`) verified; the daemon acks these entries and does not read them. Load is derived by the daemon from reply latency against each provider's own baseline, in bands from `idle` 0.20 to `saturated` 1.00; 0.00 stays reserved for unknown.
