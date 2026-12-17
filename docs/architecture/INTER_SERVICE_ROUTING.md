# Inter-Service Routing & Format Translation

gNode provides curated inter-service communication where all cross-service messages flow through the daemon. Services post to their own unified stream — gNode decides whether the message should reach the target, translates the format if needed, and delivers it. No stream-key pollution, no direct cross-keyspace access.

---

## How It Works

```
Service A                      gNode Daemon                     Service B
    │                               │                                │
    ├── XADD to own stream ────────►│                                │
    │   {cmd, params, _rt:"svc_b"}  │                                │
    │                               ├── resolve target               │
    │                               ├── check reach (permission)     │
    │                               ├── detect source format         │
    │                               ├── look up target format pref   │
    │                               ├── translate params if needed   │
    │                               ├── XADD to B's unified stream ─►│
    │   (no t=r XADD by default;    │                     processes ─┤
    │    Deny/NotFound/Error →      │                                │
    │    {A}:res:<id> + PQ receipt) │                                │
    │                               │                                │
    │◄── daemon sets {A}:res:<id> from B's reply carrying _rr ──────┤
```

1. Service A sends a command to its own unified stream with `_rt` (relay target)
2. gNode resolves the target — by service ID (one pick over the service's ring of healthy placements), or explicit stream key
3. Permission check — may A reach B? (`GNODE_TOPO_CAN_REACH`; refused unless every condition holds)
4. Format translation — if A speaks `standard_json` and B expects `compact_json`, params are converted automatically
5. gNode posts the translated command to B's unified stream; the daemon stamps `_rr` (the stream the command was read from) and `ss` (that stream's site) over whatever the caller wrote
6. Relay verdicts (`Deny` / `NotFound` / `Error`) write directly to `{A}:res:<id>` plus a signed Hybrid PQ receipt on `{A}:gnode:receipts:{env}` without writing a legacy `t=r` entry to A's stream. The legacy `{relayed: true}` stream ack is retired by default (`GNODE_LEGACY_RELAY_ACK=false`; opt-in via `GNODE_LEGACY_RELAY_ACK=true`)
7. B processes the command and answers on its own stream with `t=r`, `ri` and the `_rr` it was given
8. gNode, reading B's stream, writes that reply to `{A}:res:<id>`, the key A polls (only for a command it forwarded to B)

Services never need to know each other's stream keys. They never need cross-keyspace ACL permissions. gNode handles all routing, permission, and translation.

---

## Sending a Relay Command

Add the `_rt` field to any command on your unified stream. Everything else stays the same.

### By service ID

```json
{
  "i": "cmd-001",
  "t": "c",
  "c": "get_status",
  "p": "{\"verbose\": true}",
  "ss": "my_service",
  "sn": "worker_1",
  "_rt": "target_service"
}
```

gNode resolves `target_service` on the constellation's one topology (`{<c>}:gnode:constellation`) and picks one placement from the service's ring (exact weighted round-robin over healthy active placements; weight 0 only when the ring is empty). The command is addressed to that placement's stream. Sites are never relay targets.

### By explicit stream key

```json
{
  "_rt": "target_service:gnode:unified:production"
}
```

Bypasses discovery — use when you know the exact stream. gNode still enforces permission.

### Environment isolation

The source environment is preserved. A command from `my_service:gnode:unified:staging` is delivered to `target_service:gnode:unified:staging`. Commands never cross DTAP boundaries.

---

## Permission

Every relayed command passes `GNODE_TOPO_CAN_REACH caller target` before it is forwarded. It is allowed only when all of these hold:

1. Both ends are declared on the topology (undeclared is refused).
2. The target sits below the caller (lower potential: layer first, then fundamentality), or is a declared peer of the caller.
3. The target's environment is the caller's or `global`.
4. Every label in the target's `requires` is in the caller's `holds`.
5. No live deny exists for the pair.

A refusal is written to the caller's verdict key with its reason (`undeclared`, `layer`, `env`, `label:<l>`, `deny`). There is no default allow and no allow on a store error: the check fails closed.

Labels come from the manifest's `gnode:` block:

```yaml
gnode:
  holds: [infra]       # labels this entity carries
  requires: [internal] # labels a caller must hold to reach it
```

A manifest without `holds` holds nothing and reaches only layers below it.

### Denies

A deny is a TTL-bounded `caller>target` entry on the constellation key. Operators manage them with the CLI:

```bash
geodineum gnode deny <caller> <target> --ttl 1h
geodineum gnode undeny <caller> <target>
```

---

## Format Translation

When services use different wire formats, gNode translates automatically during relay.

### Supported formats

| Format | Description | Detection | Field mapping |
|--------|-------------|-----------|---------------|
| `standard_json` | Full field names: `id`, `command`, `parameters` | Prefix `{` | Identity (canonical) |
| `resp3` | Compact: `i`, `c`, `p`, `ss`, `sn`, `ts` | Prefix `*`, `+`, `:`, `$` | `i`→`id`, `c`→`command`, `ts` with ms→s transform |
| `compact_json` | Bandwidth-optimized: `i`, `c`, `p`, `s`, `n`, `t` | Regex `^\s*\{\s*"i":` | `i`→`id`, `c`→`command`, `t` with s precision |

Custom formats can be added via JSON/YAML definition files.

### How translation works

1. **Detect** — gNode detects the source format natively via the base daemon's `FormatProcessor` (`relay/translator.rs::detect_format`). Returns format name + confidence score (0.0–1.0). Minimum confidence: 0.5.
2. **Look up** — gNode reads the target entity's `native_format` from its topology metadata.
3. **Skip if same** — If source and target formats match (common case), no work done.
4. **Convert** — gNode converts natively via the same `FormatProcessor` (`relay/translator.rs::convert_format`) with source/target format names and the params payload. Field mappings and transforms are applied bidirectionally.
5. **Apply** — Converted params replace the originals in the forwarded command.
6. **Fallback** — If translation fails, the original params are forwarded unchanged. A warning is logged. The relay is never blocked by a translation failure.

### Declaring format preference

Services declare their preferred format in topology metadata during registration:

```yaml
# In .geodineum/gnode_services.yaml
metadata:
  native_format: "standard_json"
  accepts_formats: "standard_json,compact_json,resp3"
  output_format: "standard_json"
```

If no `native_format` is declared, translation is skipped (NoOp).

### Field mapping and transforms

Each format defines a field mapping with optional transforms:

| Transform | Effect | Example |
|-----------|--------|---------|
| `string` | Cast to string | `123` → `"123"` |
| `number` | Cast to number | `"123"` → `123` |
| `boolean` | Cast to boolean | `"true"` → `true` |
| `timestamp_ms` | Milliseconds ↔ seconds | `1711900800000` → `1711900800` |
| `timestamp_s` | Seconds precision | `1711900800.123` → `1711900800` |
| `iso_date` | ISO 8601 conversion | `1711900800` → `"2024-03-31T..."` |
| `json` | Parse/stringify JSON | `"{\"a\":1}"` → `{"a":1}` |

Transforms are applied in the forward direction (source → target) and automatically reversed when converting back.

---

## Direct Channels (High-Throughput Alternative)

For services that need sustained high-throughput communication, direct channels bypass per-message relay processing. gNode provisions the channel, then steps out of the data path.

```json
{"c": "channel_open", "p": "{\"target_site\": \"service_b\", \"mode\": \"persistent\"}"}
```

Response:
```json
{
  "channel_id": "dc_abc123",
  "stream_key": "{topology_ns}:gnode:direct:dc_abc123",
  "mode": "persistent"
}
```

Both services get their own consumer group on the shared stream. Communication is direct — gNode does not process individual messages.

| Command | Parameters | Description |
|---------|-----------|-------------|
| `channel_open` | `target_site`, `mode` (persistent\|temporary), `ttl_seconds`, `metadata` | Provision a channel |
| `channel_close` | `channel_id` | Clean up channel (delete stream + metadata) |
| `channel_info` | `channel_id` | Get channel metadata and stream stats |
| `channel_list` | `site_filter`, `env_filter` | List active channels |
| `pq_handshake` | `channel_id`, `pq_encapsulation_key_hex`, `[target_pq_encapsulation_key_hex]`, `[target_site]`, `[environment]` | Perform a 1-RTT NIST FIPS 203 **ML-KEM-768** post-quantum key-encapsulation handshake / re-key for end-to-end encrypted direct-channel envelopes |

### When to use which

| Pattern | Use case | gNode in data path? | Format translation? | Permission enforced? |
|---------|----------|---------------------|---------------------|-----------------|
| **Relay** (`_rt`) | Infrequent cross-service commands, heterogeneous formats, permission-controlled access | Yes | Yes | Yes |
| **Direct channel** | High-throughput streaming between two services, homogeneous format | No (provision only) | No | At provision time only |
| **Broadcast** | One-to-many announcements, topology updates, service events | No | No | No (shared bus) |

---

## Telemetry & Diagnostics

Every relay operation is tracked. Metrics are aggregated per source:target pair and flushed to ValKey every 30 seconds.

### Reading relay stats

There is no command for them. Read the HASH directly: one field per `<source_site>:<target_site>` pair, each a JSON counter object.

```sh
HGETALL '{geodineum}:gnode:telemetry:relay'
```

```json
{"count": 142, "ok": 140, "err": 2, "total_ms": 426, "translated": 12, "commands": {"send_notification": 130, "get_status": 12}}
```

Fields:
- `count` — total relay operations for this pair
- `ok` / `err` — successful / failed relays
- `translated` — relays where format translation was applied
- `total_ms` — summed relay processing time (resolve + permission + translate + XADD); divide by `count` for the average
- `commands` — per-command breakdown

Storage key: `{topology_ns}:gnode:telemetry:relay` (HASH, `{topology_ns}` is the constellation, e.g. `geodineum`). Counters are additive across daemon restarts and worker threads.

---

## Response Routing

Responses are routed back to the source via the `_rr` (relay_reply_to) field.

When gNode forwards a command, it sets `_rr` to the stream the command was read from (a caller's own `_rr` is overwritten). The target service processes the command and answers on its own stream with the ordinary response shape (`t=r`, `ri`, `st`, `r`) plus that `_rr`. The daemon never answers a command that carries `_rt` or `_rr` itself. It reads the service's reply and writes it to the origin's `{site}:res:<ri>` key, but only when it forwarded that correlation id to this stream's owner for that origin. The response carries the original `ri` for correlation.

If the target never responds, the source will not receive a response. The RelayTracker evicts stale tracking entries after 30 seconds. Client-side timeouts should be implemented by the calling service.

---

## Security Model

| Layer | Mechanism |
|-------|-----------|
| **Stream isolation** | Each service can only XADD/XREADGROUP on its own `{service_id}:*` keyspace |
| **Relay gating** | gNode daemon (`~*` ACL) is the only entity that can write to another service's stream |
| **Permission** | `GNODE_TOPO_CAN_REACH` (layer, environment, holds/requires, deny list) checked on every relay, fail closed |
| **DTAP isolation** | Environment preserved — staging commands never reach production streams |
| **No credential sharing** | Services never receive another service's ValKey credentials |
| **Audit trail** | Every relay logged (info level) + telemetry counters in ValKey |
| **Graceful degradation** | Translation failures forward original params; XADD failures return error to source |

---

## Quick Reference

### Command fields for relay

| Field | Description | Required |
|-------|-------------|----------|
| `_rt` | Relay target: service ID or explicit stream key | Yes (triggers relay) |
| `_rr` | Reply-to stream (set by gNode; a caller's value is overwritten) | No (auto-set) |

### Channel commands

| Command | Parameters |
|---------|-----------|
| `channel_open` | `{target_site, mode, ttl_seconds, metadata}` |
| `channel_close` | `{channel_id}` |
| `channel_info` | `{channel_id}` |
| `channel_list` | `{site_filter, env_filter}` |
| `pq_handshake` | `{channel_id, pq_encapsulation_key_hex, target_pq_encapsulation_key_hex?, target_site?, environment?}` |

### Diagnostics

| Command | Description |
|---------|-------------|
| (none) | Relay counters are read from `{topology_ns}:gnode:telemetry:relay`; see Telemetry & Diagnostics |

### Format commands

Format detection/conversion is a **base daemon** capability: the relay path uses the native `FormatProcessor` directly, and the base daemon itself exposes the `register_format`, `list_formats`, `detect_format`, and `convert_format` commands (not a CMS extension handler; see `COMMAND_SCHEMA.md`).

| Function | Description |
|----------|-------------|
| `GNODE_ENDPOINT_TRANSLATE` (Pro, gNode-BROKER Lua) | Translate between named endpoints with field mapping |
