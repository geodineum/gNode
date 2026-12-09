#!/bin/bash
# Verify GNODE_SERVICE_RATE_LIMIT preserves TTL on both initial set, window
# rollover reset, and legacy persistent-key healing.
set -euo pipefail

GNODE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/gnode-ratelimit-test.XXXXXX")"
PID=""
cleanup() {
    [[ -n "$PID" ]] && kill "$PID" 2>/dev/null || true
    rm -rf "${TMP:?}"
}
trap cleanup EXIT

SOCK="${TMP}/valkey.sock"
valkey-server --port 0 --unixsocket "$SOCK" --unixsocketperm 700 \
    --dir "$TMP" --save "" --appendonly no --loglevel warning >/dev/null 2>&1 &
PID=$!

for _ in $(seq 1 30); do
    valkey-cli -s "$SOCK" PING >/dev/null 2>&1 && break
    sleep 0.1
done

vk() { valkey-cli -s "$SOCK" --raw "$@"; }

vk FUNCTION LOAD REPLACE "$(cat "${GNODE_DIR}/daemon/functions/gnode_site.lua")" >/dev/null

pass=0; fail=0
ok()  { pass=$((pass + 1)); echo "  ok   $*"; }
bad() { fail=$((fail + 1)); echo "  FAIL $*"; }
is()  { if [[ "$2" == "$3" ]]; then ok "$1"; else bad "$1: got '$2', want '$3'"; fi; }

# 1. Initial window: limit=2, window=2s
r1="$(vk FCALL GNODE_SERVICE_RATE_LIMIT 0 test_site login 2 2)"
r2="$(vk FCALL GNODE_SERVICE_RATE_LIMIT 0 test_site login 2 2)"
r3="$(vk FCALL GNODE_SERVICE_RATE_LIMIT 0 test_site login 2 2)"
is "call 1 allowed" "$r1" "1"
is "call 2 allowed" "$r2" "1"
is "call 3 blocked" "$r3" "0"

ttl_k="$(vk TTL '{test_site}:ratelimit:login')"
ttl_m="$(vk TTL '{test_site}:ratelimit:login:meta')"
is "initial rate_key has positive TTL" "$(( ttl_k > 0 ))" "1"
is "initial meta_key has positive TTL" "$(( ttl_m > 0 ))" "1"

# 2. Simulate pre-expiry rollover (key still present at limit, window_start aged out)
vk SET '{test_site}:ratelimit:roll' 2 >/dev/null
vk HSET '{test_site}:ratelimit:roll:meta' window_start 1 >/dev/null
r_reset="$(vk FCALL GNODE_SERVICE_RATE_LIMIT 0 test_site roll 2 10)"
is "rollover reset allowed" "$r_reset" "1"
ttl_rk="$(vk TTL '{test_site}:ratelimit:roll')"
ttl_rm="$(vk TTL '{test_site}:ratelimit:roll:meta')"
is "post-reset rate_key has positive TTL (not -1)" "$(( ttl_rk > 0 ))" "1"
is "post-reset meta_key has positive TTL (not -1)" "$(( ttl_rm > 0 ))" "1"
is "post-reset counter equals 1" "$(vk GET '{test_site}:ratelimit:roll')" "1"

# 3. Legacy persistent blocked key gets healed with bounded TTL
now_s="$(date +%s)"
vk SET '{test_site}:ratelimit:heal' 2 >/dev/null
vk HSET '{test_site}:ratelimit:heal:meta' window_start "$now_s" >/dev/null
r_heal="$(vk FCALL GNODE_SERVICE_RATE_LIMIT 0 test_site heal 2 30)"
is "active-window blocked key still denied" "$r_heal" "0"
ttl_hk="$(vk TTL '{test_site}:ratelimit:heal')"
ttl_hm="$(vk TTL '{test_site}:ratelimit:heal:meta')"
is "legacy persistent rate_key healed with positive TTL" "$(( ttl_hk > 0 ))" "1"
is "legacy persistent meta_key healed with positive TTL" "$(( ttl_hm > 0 ))" "1"

echo "== ${pass} ok, ${fail} failed"
exit $(( fail > 0 ))
