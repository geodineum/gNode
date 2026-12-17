# The One Topology

A constellation has one topology: `{<c>}:gnode:constellation` (`<c>` defaults to `geodineum`). Every entity of the constellation is one record in it. The layer is a coordinate, not a separate store.

## Shapes

| Shape | Layer | Declared by |
|-------|-------|-------------|
| `1` | node | installer |
| `2` | component | installer (`register-components.sh`) |
| `3.1` | site | manifest `gnode:` block or `register_service` |
| `3.2` | app | same |
| `3.3` | daemon | same |
| `4.1` | placement of a component on a node | daemon, from heartbeats |
| `4.2` | placement of a service on a node | daemon, from `register_service` with `on` |

A shape names its own axes and their vocabularies (`daemon/config/topology_schema.yaml`, published per shape under `<tk>:schema:<shape>`). A layer and its sub-layers form one interval, so a query over layer `3` covers sites, apps and daemons.

## Declaration

A provider declares an entity by name: a shape, an environment, axis words (`protocol: gnode_stream`, `latency_class: responsive`) and metadata. The daemon encodes the words into coordinates and refuses a word it does not know; a number for an axis word is refused. Nothing outside the daemon computes a coordinate. The declaration lives in the component's manifest under a single `gnode:` block (`constellation`, `shape`, `heartbeat`, `holds`, `requires`, `fundamentality`, `capacity_weight`, `axes`) and reaches the daemon through `register_service`.

## Keys

| Key | Holds |
|-----|-------|
| `<tk>:entities` | id to record |
| `<tk>:meta` | counters and schema version |
| `<tk>:ix:<axis>` | ids scored by an axis (ranking and range queries) |
| `<tk>:c:<facet>:<value>` | ids holding a facet value |
| `<tk>:edges`, `<tk>:out:<id>`, `<tk>:in:<id>` | dependency edges |
| `<tk>:plof:<id>`, `<tk>:plon:<node>` | placements of an entity, placements on a node |
| `<tk>:pl:<service>` | the service's ring of active placements |
| `<tk>:holds:<id>`, `<tk>:req:<id>`, `<tk>:peers:<id>`, `<tk>:deny` | reach labels, declared peers, deny list |

Readers (gCore sites, gDash, the CLI) use plain reads; sites hold a read-only ACL. Every write goes through a daemon command.

## Derived state

The daemon holding the constellation's writer lease (`{<c>}:gnode:cluster:writer`) writes the derived axes: heartbeat becomes placement, placement becomes health, health and measured load decide ring membership. Edges are accepted only when the dependency potential strictly decreases from caller to target.

## Routing and permission

A relayed command resolves once over the target service's ring (exact weighted round-robin over healthy active placements) and is addressed to the chosen placement. Before it is forwarded, `GNODE_TOPO_CAN_REACH` decides: the target sits below the caller or is a declared peer, the environment matches or is global, the target's `requires` labels are a subset of the caller's `holds`, and no live deny exists. Anything else is refused; there is no default allow. Operators add and remove denies with `geodineum gnode deny` and `undeny`. See `INTER_SERVICE_ROUTING.md`.

## Horon `0.21.0` `.htt` Projection & Discovery

While ValKey remains the authoritative distributed bus for writes, DAG edges, weighted round-robin rings, and fail-closed REACH checks, each daemon maintains a persistent local **Horon `0.21.0`** `.htt` spatial projection under `GNODE_HORON_DIR` (`daemon/src/horon_mesh.rs`). The projection is push-synced on register, deregister, placement, and health derivation, guarded by O(1) ValKey generation (`GNODE_TOPO_GEN`) checks on reads, and supports dual-header Hybrid PQC checkpoints with automatic legacy `.htt` PQ upgrade.

Discovery and simulation commands execute directly on the Horon projection (replacing the retired Lua scan functions `GNODE_TOPO_QUERY` / `GNODE_TOPO_ORDER`):

- `geometric_discover` — find-by-capability across `layer`, `facets` (any-of + AND), closed Q0.48 intervals on schema ordered `axes`, and `absent` exclusions, with strict pre-limit tenant isolation and a deterministic SHA3-256 `QueryReceipt`.
- `stratified_discover` — two-stage Q64.64 asymmetric shortfall ranking.
- `pareto_discover` — exact multi-objective Pareto non-dominated frontier queries.
- `topology_checkpoint` — dual Ed25519 + hybrid ML-DSA-65 (FIPS 204) signed checkpoints for zero-credential edge mirrors.
- `topology_what_if` — dry-run routing and placement simulation without mutating ValKey state.

### Custom Spatial Horon Topologies

Independent spatial `.htt` cartridges (e.g. `users`, `actions`, `logs-anomalies`) can also be provisioned via `daemon/src/integration/handlers/custom_topology.rs` (`custom_topo_create`, `custom_topo_list`, `custom_topo_upsert`, `custom_topo_delete_entity`, `custom_topo_discover`, `custom_topo_checkpoint`, `custom_topo_drop`) with `spatial` or bounded `windowed_stream` retention, Q64.64 stratified shortfall, and exact Pareto frontiers.

## Named topologies

`{<c>}:gnode:topo:<name>` with the registry `{<c>}:gnode:topo:registry` (and `{<c>}:gnode:topo:by_type:<t>`): independent topologies built on the same library, created by the gNode-TOPO extension.

## DTAP environment detection

`daemon/config/dtap_schema.yaml` maps domain prefixes to environments for the installer; the daemon itself takes the environment from the stream key suffix:
- `staging.example.com` is staging (ViewKey-gated)
- `dev.example.com` is development (ViewKey-gated)
- `example.com` is production (public)

Schema-driven with i18n aliases (Dutch: `acceptatie` is acceptance).

## Files

| File | Purpose |
|------|---------|
| `daemon/config/topology_schema.yaml` | Shapes, axes, vocabularies |
| `daemon/config/dtap_schema.yaml` | DTAP prefix to environment mapping |
| `daemon/functions/gnode_topo.lua` | The topology library |
| `daemon/src/horon_mesh.rs` | Persistent Horon `0.21.0` `.htt` projection & discovery engine |
| `daemon/src/integration/handlers/custom_topology.rs` | Custom spatial Horon topology cartridges (`custom_topo_*`) |
