#!/bin/bash
# ACL command sets of the ValKey users gNode mints. Sourced by onboard-service.sh,
# constellation-setup.sh and mint-node-identity.sh; not run.

[[ -n "${_GNODE_ACL_TIERS_SH:-}" ]] && return 0
_GNODE_ACL_TIERS_SH=1

# A joined node's daemon login is the master's daemon tier (acl-daemon-tier.rule) minus
# every write to the Lua library namespace and ad-hoc Lua execution (`eval`/`script`),
# which all constellations on the ValKey share.
ACL_NODE_TIER_DENY=(
    "-function|load" "-function|delete" "-function|flush" "-function|restore"
    "-eval" "-evalsha" "-eval_ro" "-evalsha_ro" "-script"
)

# The node tier as ACL SETUSER tokens, from the daemon-tier rule file.
acl_node_tier() {
    local rule
    rule="$(cat "$1" 2>/dev/null)" && [[ -n "$rule" ]] || return 1
    printf '%s %s\n' "$rule" "${ACL_NODE_TIER_DENY[*]}"
}

# Every registered site's and service's commands. SCAN is not among them: key patterns do
# not hide key names, so SCAN lists every tenant's keys (acl_client_scan decides it).
ACL_CLIENT_COMMANDS=(
    +xread +xreadgroup +xadd +xack +xclaim +xpending +xinfo +xlen +xtrim +xrange +xrevrange +xgroup +xdel
    +fcall +fcall_ro
    +get +set +setex +setnx +del +exists +ttl +expire +mget +mset +incr +decr +incrby +decrby
    +hget +hset +hgetall +hdel +hexists +hkeys +hvals +hlen +hincrby +hmget +hmset
    +sadd +smembers +sismember +srem +scard
    +lpush +rpush +lpop +rpop +lrange +llen +lindex +ltrim
    +zadd +zrange +zrevrange +zrem +zscore +zcard
    +ping +publish +auth +select +info "+client|id" "+client|getname" "+client|setname" "+client|setinfo"
    +multi +exec +discard +time +type +object
)

# Per-tenant ValKey proxy ACL commands (SPEC-VALKEY-PROXY.md D6).
ACL_PROXY_COMMANDS=(
    +@read +@write +@list +@hash +@set +@sortedset +@string +@stream +@pubsub +@transaction +@connection
    +fcall +fcall_ro +eval +evalsha +eval_ro "+script|load" "+script|exists" +scan
    -@dangerous -@admin
    "-function|load" "-function|delete" "-function|flush" "-function|restore"
    "-script|flush" "-script|kill"
    -keys -flushdb -flushall -swapdb -move -migrate -sort -debug -config -acl
    -module -cluster -replicaof -shutdown -save -bgsave -bgrewriteaof -monitor
)

# Roaming admin workstation / operator identity (`gnode_operator_<name>`).
# Grants constellation inspect, topology/stream operations and command dispatch without
# exposing master-only ValKey root (`valkey.password`), ACL/CONFIG mutation, or Lua library writes.
# Revocable in one `geodineum node remove <name>` if a workstation is lost.
ACL_OPERATOR_COMMANDS=(
    +@read +@stream +@pubsub +@connection +@transaction
    +xadd +xack +xclaim +xgroup +xdel +xtrim
    +set +setex +del +expire +incr +decr
    +hset +hdel +hmset +hincrby
    +sadd +srem +lpush +rpush +lpop +rpop +zadd +zrem
    +fcall +fcall_ro +scan
    -@dangerous -@admin
    "-function|load" "-function|delete" "-function|flush" "-function|restore"
    -eval -evalsha -eval_ro -evalsha_ro -script
    -keys -flushdb -flushall -swapdb -move -migrate -debug -config -acl
    -module -cluster -replicaof -shutdown -save -bgsave -bgrewriteaof -monitor
)

acl_operator_tier() {
    printf 'on resetkeys ~* resetchannels &* nocommands %s\n' "${ACL_OPERATOR_COMMANDS[*]}"
}

# GeoMesh PrivateOwner worker identity (`geomesh_worker_<node>` — MAN-014 A3).
# STRICTLY for PrivateOwner (owner hardware) ONLY; ComputeOnly & ShardVolunteer MUST hold
# ZERO ValKey credentials. Scoped exclusively to `{<constellation>}:geomesh:*`.
ACL_GEOMESH_WORKER_COMMANDS=(
    +ping +auth +select +hello "+client|id" "+client|getname" "+client|setname" "+client|setinfo"
    +xread +xreadgroup +xadd +xack +xclaim +xpending +xinfo +xlen +xgroup
    +get +set +setex +del +exists +ttl +expire
    +hget +hset +hgetall +hexists +hkeys
    +sismember +smembers
    +publish +subscribe +unsubscribe
    +multi +exec +discard +time
)

acl_geomesh_worker_tier() {
    local ns="${1:-geodineum}"
    printf 'on clearselectors resetkeys ~{%s}:geomesh:* resetchannels &{%s}:geomesh:* nocommands %s\n' \
        "$ns" "$ns" "${ACL_GEOMESH_WORKER_COMMANDS[*]}"
}

# GeoMesh DMZ stateless broker identity (`geomesh_broker_public` — MAN-014 A1).
# Bridges outbound volunteer HTTPS/QUIC workers to ONLY the public volunteer job namespace,
# revocation set, node heartbeats, invites, and fraud-proof log — never private/cartridge jobs.
acl_geomesh_broker_tier() {
    local ns="${1:-geodineum}"
    printf 'on clearselectors resetkeys ~{%s}:geomesh:public:* %%R~{%s}:geomesh:revoked ~{%s}:geomesh:nodes ~{%s}:geomesh:fraud_proofs ~{%s}:geomesh:invites resetchannels &{%s}:geomesh:public:* nocommands %s\n' \
        "$ns" "$ns" "$ns" "$ns" "$ns" "$ns" "${ACL_GEOMESH_WORKER_COMMANDS[*]}"
}

# "+scan" or "-scan" for the manifest at $1 and the shape at $2. The manifest's
# `keyspace_scan: true|false` decides; without it a site keeps SCAN (gCore's cache
# invalidation and admin pages list the site's keys through it) and any other shape does not.
acl_client_scan() {
    local v="" line=""
    if [[ -n "${1:-}" && -r "$1" ]]; then
        if command -v yq >/dev/null 2>&1; then
            v="$(yq eval '.keyspace_scan' "$1" 2>/dev/null | tr -d '[:space:]"'"'"'' || true)"
        fi
        # Fallback when yq is missing/unavailable or returns empty/null: strict line-anchored
        # grep so `keyspace_scan: false` on a site manifest NEVER silently falls through to `+scan`.
        if [[ "$v" != "true" && "$v" != "false" ]]; then
            line="$(grep -m 1 -E '^[[:space:]]*keyspace_scan:[[:space:]]*["'"'"']?(true|false)["'"'"']?([[:space:]]*(#.*)?)?$' "$1" 2>/dev/null || true)"
            if [[ -n "$line" ]]; then
                v="$(sed -E 's/^[[:space:]]*keyspace_scan:[[:space:]]*["'"'"']?(true|false).*$/\1/' <<<"$line")"
            fi
        fi
    fi
    case "$v" in
        true) echo "+scan" ;;
        false) echo "-scan" ;;
        *) [[ "${2:-}" == site ]] && echo "+scan" || echo "-scan" ;;
    esac
}
