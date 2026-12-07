#!/bin/bash
# GNODE_TOPO_QUERY on a throwaway ValKey (never the live port). (1) Equivalence: on a synthetic topology, hundreds
# of random queries (layer ranges with -inf/+inf and exclusive bounds, axis ranges, colour any-of, absent, limit)
# return exactly what the layer-driven scan returned, order included. (2) Cost: a selective constraint is planned
# as the driver, so its time follows the candidates, not the layer (server time from SLOWLOG).
#   bash tests/topo-query/run.sh [quick]
set -uo pipefail
HERE="$(cd "$(dirname "$0")/../.." && pwd)"; LUA="$HERE/daemon/functions/gnode_topo.lua"
P=${TOPO_TEST_PORT:-34891}; [[ $P != 47445 ]] || { echo "never the live port" >&2; exit 2; }
W="$(mktemp -d)"; trap 'valkey-cli -p $P SHUTDOWN NOSAVE >/dev/null 2>&1; rm -rf "$W"' EXIT
valkey-server --port $P --bind 127.0.0.1 --dir "$W" --save '' --daemonize yes --logfile "$W/v.log" >/dev/null
until valkey-cli -p $P PING 2>/dev/null | grep -q PONG; do sleep 0.05; done
V() { valkey-cli -p $P "$@"; }
V -x FUNCTION LOAD REPLACE < "$LUA" >/dev/null || { echo "load failed"; exit 1; }
pass=0; fail=0; ok() { pass=$((pass+1)); echo "ok   $*"; }; bad() { fail=$((fail+1)); echo "FAIL $*"; }
TK='{c}:gnode:topo:t'

# populate <n> <seed>: layer 0..9, axis a1 0..999 (90% declare it), a2 0..99 (60%), colour cap one or two of 20
# values (most entities), rare on exactly 50 entities whatever n, region eu|us. Upper LCG bits (the low ones cycle).
populate() {
    V FLUSHALL >/dev/null; V -x FUNCTION LOAD REPLACE < "$LUA" >/dev/null
    V EVAL "
local tk, n, x = KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2])
local function r(m) x = (x * 1103515245 + 12345) % 2147483648; return math.floor(x / 65536) % m end
for i = 1, n do
  local id = 'e' .. i
  local q, c = {}, {}
  server.call('ZADD', tk .. ':ix:layer', r(10), id)
  if r(10) < 9 then q.a1 = r(1000); server.call('ZADD', tk .. ':ix:a1', q.a1, id) end
  if r(10) < 6 then q.a2 = r(100); server.call('ZADD', tk .. ':ix:a2', q.a2, id) end
  if r(10) < 8 then c.cap = { 'k' .. r(20) }; if r(4) == 0 then c.cap[2] = 'k' .. r(20) end end
  if i <= 50 then c.rare = { 'yes' } end
  c.region = { r(2) == 0 and 'eu' or 'us' }
  for f, vs in pairs(c) do for _, v in ipairs(vs) do server.call('SADD', tk .. ':c:' .. f .. ':' .. v, id) end end
  server.call('HSET', tk .. ':entities', id, cjson.encode({ id = id, q = q, c = c }))
end
return n" 1 "$TK" "$1" "$2" >/dev/null
}

# The layer-driven scan this query used before the planner: the reference. With opts.private, an entity whose layer
# lies in one of those intervals passes only if it is opts.own (a tenant's view of discovery), checked before limit.
REF='
local tk = KEYS[1]
local filt = cjson.decode(ARGV[3]); local opts = (ARGV[4] and ARGV[4] ~= "") and cjson.decode(ARGV[4]) or {}
local limit = tonumber(opts.limit) or 0
local ids = server.call("ZRANGEBYSCORE", tk .. ":ix:layer", ARGV[1], ARGV[2])
local keep = {}
for _, id in ipairs(ids) do
  local pass = true
  if type(opts.private) == "table" and id ~= tostring(opts.own or "") then
    local ls = tonumber(server.call("ZSCORE", tk .. ":ix:layer", id))
    for _, iv in ipairs(opts.private) do if ls >= tonumber(iv[1]) and ls <= tonumber(iv[2]) then pass = false; break end end
  end
  if pass then for axis, r in pairs(filt.axes or {}) do
    local s = server.call("ZSCORE", tk .. ":ix:" .. axis, id)
    if not s or tonumber(s) < tonumber(r[1]) or tonumber(s) > tonumber(r[2]) then pass = false; break end
  end end
  if pass then for facet, vals in pairs(filt.facets or {}) do
    if type(vals) ~= "table" then vals = { vals } end
    local any = false
    for _, v in ipairs(vals) do if server.call("SISMEMBER", tk .. ":c:" .. facet .. ":" .. v, id) == 1 then any = true; break end end
    if not any then pass = false; break end
  end end
  if pass and type(filt.absent) == "table" and #filt.absent > 0 then
    local rec = cjson.decode(server.call("HGET", tk .. ":entities", id))
    for _, name in ipairs(filt.absent) do if (rec.q and rec.q[name] ~= nil) or (rec.c and rec.c[name] ~= nil) then pass = false; break end end
  end
  if pass then keep[#keep + 1] = id; if limit > 0 and #keep >= limit then break end end
end
local out = {}
if #keep > 0 then for _, r in ipairs(server.call("HMGET", tk .. ":entities", unpack(keep))) do out[#out + 1] = r end end
return out'

populate 3000 7
python3 - "$W/queries" <<'PY'
import json, random, sys
random.seed(11)
caps = ['k%d' % i for i in range(20)]
with open(sys.argv[1], 'w') as f:
    for _ in range(400):
        lo, hi = sorted(random.sample(range(0, 10), 2))
        lo = random.choice([str(lo), '-inf', '(' + str(lo)]); hi = random.choice([str(hi), '+inf', '(' + str(hi)])
        flt = {}
        if random.random() < .6:
            ax = {}
            for a, m in (('a1', 1000), ('a2', 100)):
                if random.random() < .5: x, y = sorted(random.sample(range(m), 2)); ax[a] = [x, y]
            if ax: flt['axes'] = ax
        if random.random() < .7:
            fc = {}
            if random.random() < .6: fc['cap'] = random.sample(caps, random.choice([1, 1, 2, 3]))
            if random.random() < .3: fc['rare'] = ['yes']
            if random.random() < .3: fc['region'] = random.choice([['eu'], 'us', ['eu', 'us'], []])
            if fc: flt['facets'] = fc
        if random.random() < .2: flt['absent'] = random.sample(['a2', 'rare', 'cap', 'a1'], random.choice([1, 2]))
        o = {'limit': random.choice([0, 1, 5, 50])} if random.random() < .5 else {}
        if random.random() < .35:
            # A tenant's view: layers 3 and 7 are private to their own entity; sometimes the asker is one of them.
            o['private'] = [['3', '3'], ['7', '7']]; o['own'] = random.choice(['e%d' % random.randint(1, 3000), 'nobody'])
        opts = json.dumps(o) if o else ''
        f.write('\t'.join([lo, hi, json.dumps(flt), opts]) + '\n')
PY
diffs=0; n=0; nonempty=0
while IFS=$'\t' read -r lo hi flt opts; do
    n=$((n+1))
    a=$(V FCALL GNODE_TOPO_QUERY 1 "$TK" "$lo" "$hi" "$flt" "$opts" | md5sum); b=$(V EVAL "$REF" 1 "$TK" "$lo" "$hi" "$flt" "$opts" | md5sum)
    [[ -n $(V FCALL GNODE_TOPO_QUERY 1 "$TK" "$lo" "$hi" "$flt" "$opts") ]] && nonempty=$((nonempty+1))
    [[ "$a" == "$b" ]] || { diffs=$((diffs+1)); (( diffs <= 3 )) && echo "     differs: $lo $hi $flt $opts"; }
done < "$W/queries"
(( diffs == 0 )) && ok "$n random queries on 3,000 entities ($nonempty with results): the same records in the same order as the layer scan" || bad "$diffs of $n queries differ"

[[ "${1:-}" == quick ]] && { echo "== $pass ok, $fail failed"; exit $(( fail > 0 )); }
us() { V CONFIG SET slowlog-log-slower-than 0 >/dev/null; V SLOWLOG RESET >/dev/null; V "$@" >/dev/null; V SLOWLOG GET 1 | sed -n 3p; }
echo "     entities   50-entity colour, planned   the same, layer scan   narrow axis (0.5%)   one layer (10%)"
declare -A T
for n in 1000 10000 100000; do
    populate $n 3
    t1=$(us FCALL GNODE_TOPO_QUERY 1 "$TK" -inf +inf '{"facets":{"rare":["yes"]}}')
    t0=$(us EVAL "$REF" 1 "$TK" -inf +inf '{"facets":{"rare":["yes"]}}' '')
    t2=$(us FCALL GNODE_TOPO_QUERY 1 "$TK" -inf +inf '{"axes":{"a1":[100,104]}}')
    t3=$(us FCALL GNODE_TOPO_QUERY 1 "$TK" 3 3 '{}')
    T[$n]="$t1 $t0"; printf '     %8d   %18d us   %16d us   %14d us   %12d us\n' $n "$t1" "$t0" "$t2" "$t3"
done
read p1 s1 <<<"${T[1000]}"; read p3 s3 <<<"${T[100000]}"
# The same 50 results at 100x the entities: the planned query should not grow with the topology; the scan does.
(( p3 < 3 * p1 + 200 )) && ok "50 results from 1,000 or 100,000 entities: ${p1} us and ${p3} us (it follows the candidates, not the topology)" || bad "planned grew: ${p1} -> ${p3} us"
(( s3 > 20 * s1 )) && ok "the layer scan of the same query grew ${s1} -> ${s3} us" || bad "scan did not grow as expected: ${s1} -> ${s3} us"
echo "== $pass ok, $fail failed"; exit $(( fail > 0 ))
