# Changelog

All notable changes to this project are documented here. The format follows Keep a Changelog.

## [0.2.1] — 2026-12-08

### Packaging & Standalone Build

- **Standalone crates.io release (`gnode-daemon = "0.2.1"`):** switched `horon` from sibling path dependency to published `horon = "0.19.0"` (and `horon-engine = "0.12.0"`), inlined `geodineum_schema` directly into `daemon/src/geodineum_schema.rs` (zero local path dependencies), declared MSRV `rust-version = "1.89"`, and configured the `Cargo.toml` packaging metadata & `include` allowlist (`157` files, `611 KiB` compressed).
- **Single-repo CI:** simplified `.github/workflows/ci.yml` to a standalone `gNode` checkout with zero sibling checkouts required.

## [0.2.0] — 2026-12-08

### Security & Isolation

- **Process-isolated Tera rendering (`gnode-render-worker`)**: Both `render_string` and `render_template_for_site` run in a short-lived OS process bounded by `/usr/bin/prlimit` (`64 MiB` AS, `2 MiB` stack, `2s` CPU, `16` FDs, `0` core), `env_clear()`, hard `SIGKILL` timeout, per-tenant transitive template closures, and static recursive-macro/loop/expression-nesting guards (zero `unsafe`). Eliminates both recursive-macro aborts and quadratic memory blowups.
- **Injective template scoping**: Replaced `__` with `|` (`TEMPLATE_KEY_SEP`) across `template_renderer.rs` and `tenant_guard.rs`, eliminating collisions for site IDs ending in `_`.
- **Fail-closed grants HMAC verification**: `scripts/cli/grants.sh watch` now verifies `geodineum-comms-inbound-v1` HMAC-SHA256 signatures (matching `watch-decisions.py`), uses `0x1f` field delimiters, and validates grant request IDs.
- **Introspection tenant visibility**: `service_describe` (sync & async) enforces tenant visibility on `3.1`/`3.2` entities, their `4.2` placements, and edge neighbour lists with zero existence oracle; `constellation_status` and `extension_supervisor_status` are operator-only.
- **Joined-node ACL hardening**: Extended `ACL_NODE_TIER_DENY` (`scripts/acl-tiers.sh`) with `-eval -evalsha -eval_ro -evalsha_ro -script` alongside Lua library writes.
- The caller is the stream a command came from. A tenant may register and deregister only itself, reads only its own streams, and has no named topologies or channels. CMS state and templates are per tenant. A relayed reply needs the grant its command left. Templates have no `get_env`. A client login has no `SCAN` unless its manifest declares `keyspace_scan: true` or it is a site.

### Native `horon 0.19.0` Verifiable Mesh Orchestrator

- Added `HoronTopologyProjection` (`horon_mesh.rs`, 20-dim layout with 8 named `g_math` Q64.64 SLA axes, SHA-256 ValKey sync digest cache, atomic `0700` ephemeral storage) and 4 commands:
  - `stratified_discover`: Stage-1 exact categorical predicates + Stage-2 Q64.64 asymmetric shortfall SLA ranking + replayable SHA3-256 `QueryReceipt` (tenant-isolated, refuses inline entity overrides).
  - `pareto_discover`: Exact multi-objective non-dominated Pareto frontier + replayable SHA3-256 `QueryReceipt`.
  - `topology_checkpoint` *(operator-only)*: Compacts, seals a Horon epoch, runs `Horon::fsck()`, and emits an Ed25519 C2SP-style `SignedCheckpoint` + `X-Horon-Signature` for zero-credential `HoronPuller` edge mirrors.
  - `topology_what_if` *(operator-only)*: Speculative dry-run simulation on an isolated `.htt` clone returning baseline vs. simulated rankings, Pareto frontier, receipts, and routing diff with zero live mutation.

### Out-of-Process Ed25519-Verified Extension Supervisor

- Added format-version 2 worker verification (`ext_verify.rs`, strict Ed25519 over `extension.yaml` + `worker_binary` SHA-256 + `lua_libraries`, rejecting symlinks and world-writable binaries) while preserving format-version 1 compatibility for compiled-in signed extensions.
- Added zero-`unsafe` `ExtensionSupervisor` (`ext_supervisor.rs`, `gnode-ext-ipc-v1` NDJSON over stdin/stdout): atomic `0700`/`0500` binary staging with post-copy SHA-256 re-check, `/usr/bin/prlimit` ceilings clamped to daemon maximums, `env_clear()`, `persistent` and `oneshot` (concurrency-limited) modes, hard `SIGKILL` timeouts, bounded stdout/stderr, per-extension circuit breaker, canonical camelCase/snake_case anti-shadowing, and `extension_supervisor_status`.
- Added reference worker binary `gnode-ext-worker-ref` and real-OS-process adversarial isolation tests (`tests/ext_supervisor_isolation.rs`).

### Clean-Clone Build, Privacy & CI

- Replaced `minify-html = "0.11"` (build-time `unpkg.com` fetch) with a pure-Rust, zero-network, UTF-8-safe HTML minifier; vendored `geodineum-schema`; tracked `daemon/Cargo.lock`; upgraded to `g_math 0.7.8`.
- Scrubbed internal hostnames and customer names from HEAD; fixed all clippy lints (`--all-targets -- -D warnings`); added `.github/workflows/ci.yml`.

### Signals

- With Pro gNode-SIGNALS loaded, the writer-lease holder publishes scale-out (the sampler's suggestion) and sickness (a placement whose heartbeat went dead) to `{c}:signals:global:stream`: one entry when a condition starts, one when it clears. Without the library the daemon publishes nothing and says so once.

### Registration

- `GNODE_TOPO_GEN` returns the constellation's generation: it moves on every change a reader would see, never on reads or routing counters.

- A registration or a deploy announced on `{c}:gnode:broadcast:global` (`site_registered` from `onboard-service.sh`, `component_deployed` from the installer's deploy sweep) makes the daemon re-read its site discovery and subscribe at once instead of at the next minute; the poll stays and a lost announcement costs at most one interval.
- `register-tools --tier tool` records each component's intent in `{c}:gnode:registrations:components`; the reconciler reports a component that goes missing or changes shape, as it does for sites and services. `deregister-service.sh` removes either intent.
- The reconciler takes the shape an intent names; a site or service onboarded with the `component` profile (a daemon) is no longer reported as drift.

### Faster

- One wait over all streams instead of a short block per stream: a command is picked up at once, however many sites there are.
- g_math 0.7.3: wide division, square roots and the decimal engine are several times faster; every value is the same as on 0.7.0.

### Breaking: the one topology

- The constellation is one topology: one schema for every shape (node, component, site, app, daemon, placement), declared by name, queried by layer, facet and axis word.
- Registration, relay, load sampling and health run on the constellation; the legacy numeric capability and tier-schema paths and the in-memory topology engine are removed.
- Custom-topology, unified-topology and geometric store/load/distance commands are removed; the command schema shrinks to match.
- Nodes declare themselves; GNODE_CONSTELLATIONS names the constellations a node serves.
- The manifest `gnode:` block is the declaration; the CLI registers a site on its host and deregister removes it from the topology.
- Extensions load against a topology-free handler signature.

