<p align="center">
  <a href="https://geodineum.com">
    <img src="https://geodineum.com/wp-content/uploads/2026/07/logo_geodineum_launch.png" alt="Geodineum" width="128">
  </a>
</p>

# gNode

The Rust daemon at the centre of a Geodineum Constellation: it owns the RESP3
command-stream wire protocol between PHP services and ValKey, the one-topology
system, inter-service routing, and the signed-extension pipeline.

Built by **Niels Erik Toren** · Rust daemon, crate `gnode-daemon` (see `daemon/Cargo.toml` for the version)

---

## What it is

gNode is a stateless Rust daemon: plain threads, each subsystem blocking on its own
[tokio](https://tokio.rs) runtime. Services do not call it
directly - they `XADD` commands onto a ValKey stream, and gNode consumes them,
runs the work (native handlers or ValKey Lua functions), and writes the response
back to a polling key. Because every request carries its own routing and identity
fields, one daemon serves many tenants and environments at once.

All authoritative cluster state lives in ValKey - topology records, service registry,
DAG edges, placement rings, reach labels and denies, telemetry. On top of that
distributed write/relay bus, each daemon maintains a persistent local **Horon `0.21.0`**
`.htt` topology projection (`GNODE_HORON_DIR`, push-synced on register, deregister,
placement, and health derivation, with O(1) ValKey generation checks on reads,
dual-header Hybrid PQC checkpoints, and automatic legacy `.htt` PQ upgrade).
Restart the daemon (or wipe `GNODE_HORON_DIR`) and it seamlessly hydrates from disk
or reconciles from ValKey. It exposes no HTTP surface; the wire is RESP3 over ValKey
(port 47445), and the protocol is the contract.

## Public build surface

What you build against is the **wire protocol**, not the daemon's Rust
internals:

- **Commands** - the canonical command catalogue (names, aliases, parameters,
  returns, execution lane) delivered by `XADD` to a site's unified stream.
- **Lua functions** - the `FCALL` surface that runs inside ValKey.
- **Wire format** - the RESP3 field contract (one canonical alias list, resolved
  identically on every path) and the stream/response-key layout.

The complete catalogue of every command and every Lua function is
**[`COMMAND_SCHEMA.md`](COMMAND_SCHEMA.md)** - the single home for that surface.
It is a curated reference, kept honest by a checker: `php
scripts/check-command-schema.php` diffs it against the compiled command
inventory (`gnode-daemon dump-schema`) and the Lua sources, so a command or
function can never be added or renamed without the doc failing until it matches.

**Internal** - the daemon crate under `daemon/src/` (handlers, dispatch, topology
storage, the extension loader) is implementation. It changes without notice;
nothing outside the daemon should build against Rust symbols.

Most callers never touch the wire at all - PHP services use the reference client
**gNode-Client**, and Rust services use **`gNode-ClientRS`** (`v0.1.0`), both of
which turn the protocol into ordinary method calls.

## Capabilities

- **One topology (ValKey bus + Horon `0.21.0` discovery engine)** - a constellation has one
  topology, `{<c>}:gnode:constellation`: nodes, components, sites, apps, daemons
  and their placements, declared by name and encoded by the daemon. ValKey owns
  distributed writes, DAG edges, weighted round-robin rings, and fail-closed REACH;
  the daemon's persistent **Horon `0.21.0`** `.htt` projection (`GNODE_HORON_DIR`,
  with dual-header Hybrid PQC checkpoints and automatic legacy `.htt` PQ upgrade)
  owns all geometric discovery and ranking:
  - `geometric_discover` — find-by-capability (multi-valued `facets` any-of + AND),
    closed Q0.48 intervals across all 24 schema ordered `axes`, `layer` ranges,
    `absent` exclusion, strict pre-limit tenant isolation, and deterministic
    SHA3-256 `QueryReceipt`.
  - `stratified_discover` & `pareto_discover` — two-stage Q64.64 asymmetric
    shortfall ranking and exact multi-objective Pareto non-dominated frontiers.
  - `topology_checkpoint` & `topology_what_if` — dual Ed25519 + hybrid ML-DSA-65
    (FIPS 204) signed checkpoints for zero-credential edge mirrors and dry-run
    routing simulation.
  - **Custom spatial Horon topologies** (`custom_topo_create`, `custom_topo_upsert`,
    `custom_topo_discover`, `custom_topo_checkpoint`, `custom_topo_drop`) — spin up
    dedicated spatial `.htt` cartridges (`users`, `actions`, `logs-anomalies`) with
    `spatial` or bounded `windowed_stream` retention, Q64.64 stratified shortfall,
    and exact Pareto frontiers.
- **Post-Quantum Cryptography (`pq_crypto.rs`)** — NIST FIPS 204 **ML-DSA-65**
  (Dilithium3) + hybrid **`hybrid-ed25519-mldsa65`** receipts (default; standalone
  `ed25519` receipts are retired and rejected fail-closed, and legacy `ed25519:`
  keyfiles auto-upgrade atomically to `hybrid-ed25519-mldsa65`), Horon `0.21.0`
  dual-header checkpoints, and `extension.pq.sig` verification; NIST FIPS 203
  **ML-KEM-768** (Kyber768) authenticated session envelopes (`pq_handshake`); and a
  pure symmetric **`hmac-sha3-256`** MAC fallback.
- **Lean Tera-free base + Out-of-process signed extensions (`gnode-ext-ipc-v1`)** —
  default `gnode-daemon` builds with zero `tera`, `lightningcss`, or `minifier`
  dependencies; `gNode-CMS` runs as a standalone `gnode-cms-worker` binary under
  kernel `prlimit` + `env_clear()` with host-mediated site-scoped `valkey_fcall` RPC.
- **Inter-service routing** - a command tagged with a relay target is resolved,
  permission-checked, optionally format-translated, and forwarded to the target's
  stream, so the sender needs no ACL on the target's keyspace.
- **Two execution lanes** - Concurrent (async-spawned, unordered, the default) and
  Ordered (synchronous inline) for commands with cross-request ordering
  semantics.
- **Stateless multi-tenancy** - one daemon serves many `(site, environment)`
  pairs; DTAP environments stay isolated across relays.
- **Signed extensions** - additional command and Lua surface loads only from
  signed extension bundles verified against the versioned, rotatable
  `AUTHOR_KEYSET` (`key_id` + `Active`/`Deprecated`/`Revoked` lifecycle) with
  optional NIST FIPS 204 ML-DSA-65 `extension.pq.sig` companion signatures
  (`GNODE_EXT_REQUIRE_PQ`). A named multi-topology command set (`topo_*`,
  `registry_*`, `cross_*`) ships this way as the **gNode-TOPO** extension
  (Chapter 2); dependency edges and the Lua library are in the base daemon.

## Contract

The precise integration surface - wire field aliases, message shapes, stream and
response-key layout, required ValKey capabilities, and the signed-extension
expectation - is in **[`CONTRACT.md`](CONTRACT.md)**. Agents should prime from
**[`CONTRACT.scn.md`](CONTRACT.scn.md)**. The exhaustive command and function
catalogue is **[`COMMAND_SCHEMA.md`](COMMAND_SCHEMA.md)**. Building a fully
integrated service? Start at the installer repo's
**[`docs/BUILD_WITH_GNODE.md`](https://github.com/geodineum/Geodineum/blob/main/docs/BUILD_WITH_GNODE.md)**
— the map of every subsystem's canonical doc plus the full-integration
checklist. Onboarding canon is the same repo's `CONTRACTS/SERVICE_ONBOARDING.md`.

## Quick start

The Geodineum installer builds the binary and provisions ValKey; these commands
talk to a running daemon. `redis-cli` on a Geodineum host is a symlink to
`valkey-cli`.

```sh
# The daemon and its ValKey instance
systemctl status gnode-daemon
systemctl status valkey-gnode

# Round-trip a command end-to-end: register a service, then read the response.
AUTH="$(sudo cat /etc/geodineum/credentials/valkey.password)"

# 1. XADD a command onto the site's unified stream (production environment).
#    The braces are literal - a ValKey cluster hash-tag that keeps a site's
#    keys in one slot. Write {mysite}, not mysite.
REDISCLI_AUTH="$AUTH" redis-cli -p 47445 XADD '{mysite}:gnode:unified:production' '*' \
    id req-001 t c c register_service \
    p '{"id":"svc-1","shape":"daemon","axes":{"protocol":["gnode_stream"],"latency_class":"responsive"}}' \
    ss mysite sn node-1 ts 1718000000000

# 2. Poll the response key (10-second TTL - read within a few seconds)
REDISCLI_AUTH="$AUTH" redis-cli -p 47445 GET '{mysite}:res:req-001'
# -> {"id":"req-001","status":"ok","result":{...},"error":null,"timestamp":...}

# 3. Call a Lua function directly
REDISCLI_AUTH="$AUTH" redis-cli -p 47445 FCALL_RO GNODE_SCHEMA_GET 0 geodineum 3.3
```

From PHP, the same round-trip is `gNodeClient::forSite('mysite','production')`
followed by ordinary method calls - see `gNode-Client/README.md` (for Rust
services, see `gNode-ClientRS` `v0.1.0`). Field shapes, aliases, and every
command's parameters are in [`COMMAND_SCHEMA.md`](COMMAND_SCHEMA.md).

## Limits worth knowing

- **No HTTP surface - RESP3 only.** Clients reach the daemon through ValKey
  streams; there is no REST endpoint by design.
- **ValKey 7.2+ is required** (port 47445) for `FUNCTION LOAD`, RESP3, and
  consumer groups.
- **Response keys expire after ~10 seconds.** A late poller silently loses the
  response; poll within a few seconds and handle a missing key gracefully.
- **Relay permission fails closed.** A pair that is not declared reachable is
  refused - see [`CONTRACT.md`](CONTRACT.md).
- **Ordered-lane commands execute synchronously** with a hard socket timeout
  (`GNODE_ORDERED_TIMEOUT_MS`, default 5 s) and a per-tenant fail-fast bulkhead
  (`ordered_lane.rs`), so one slow tenant cannot stall other tenants. Reserve
  the Ordered lane for commands that truly need cross-request ordering.
- **Standalone `ed25519` receipts are retired and rejected fail-closed.** Use the
  default `hybrid-ed25519-mldsa65` (legacy `ed25519:` keyfiles auto-upgrade on
  load), `ml-dsa-65`, or `hmac-sha3-256`.
- **Extension author keys use a versioned, rotatable `AUTHOR_KEYSET`**
  (`ext_author.rs`: `Active`/`Deprecated`/`Revoked` entries plus optional
  ML-DSA-65 `extension.pq.sig`, enforced when `GNODE_EXT_REQUIRE_PQ=true`).
  Zero-downtime rotation adds a new `Active` entry, re-signs with
  `gnode-daemon sign-worker`, then deprecates/revokes the old entry.

## Collaborate

Contributions are welcome. Open issues and pick up work on the ecosystem board
at [geodineum.com](https://geodineum.com); issues tagged `good-first-issue` are
a good place to start.

- Fork, branch, and open a pull request against `main`.
- Any change to a wire contract must update **both** `CONTRACT.md` and
  `CONTRACT.scn.md` in the same commit.
- A change to a signed extension must be re-signed in the same commit.

## Author & support

Built by **Niels Erik Toren**.

If you want to support the work:

| Currency | Address |
|---|---|
| Bitcoin (BTC) | `bc1qwf78fjgapt2gcts4mwf3gnfkclvqgtlg4gpu4d` |
| Ethereum (ETH) | `0xf38b517Dd2005d93E0BDc1e9807665074c5eC731` / `nierto.eth` |
| Monero (XMR) | `8BPaSoq1pEJH4LgbGNQ92kFJA3oi2frE4igHvdP9Lz2giwhFo2VnNvGT8XABYasjtoVY2Qb3LVHv6CP3qwcJ8UnyRtjWRZ5` |

## Disclaimer

This software is provided **"as is"**, without warranty of any kind, express or
implied. Use of this software is entirely at your own risk. In no event shall the
author or contributors be held liable for any damages arising from the use or
inability to use this software.

## License

Licensed under either of

* [Apache License, Version 2.0](LICENSE-APACHE)
* [MIT License](LICENSE-MIT)

at your option.
