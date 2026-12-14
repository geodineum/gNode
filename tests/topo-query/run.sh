#!/bin/bash
# Topology discovery equivalence & 10k-entity scaling verification.
#
# Note: Duplicate Lua geometric querying/ordering (GNODE_TOPO_QUERY / GNODE_TOPO_ORDER)
# was retired from daemon/functions/gnode_topo.lua in favor of gNode's persistent Horon
# topology projection (daemon/src/horon_mesh.rs).
#
# This script verifies:
#   1. GNODE_TOPO_QUERY and GNODE_TOPO_ORDER are no longer registered in gnode_topo.lua.
#   2. Horon one-topology capability/facet/axis/absent/tenant parity and 10,000-entity
#      discovery scaling pass via `cargo test --test horon_mesh_orchestrator`.
#
# Usage:
#   bash tests/topo-query/run.sh [quick]
set -euo pipefail

HERE="$(cd "$(dirname "$0")/../.." && pwd)"
LUA="$HERE/daemon/functions/gnode_topo.lua"

if grep -qE "function_name\s*=\s*['\"]GNODE_TOPO_(QUERY|ORDER)['\"]" "$LUA"; then
    echo "FAIL: retired Lua function GNODE_TOPO_QUERY or GNODE_TOPO_ORDER still present in $LUA" >&2
    exit 1
fi
echo "ok   gnode_topo.lua: GNODE_TOPO_QUERY and GNODE_TOPO_ORDER retired"

PROFILE_FLAGS=()
if [[ "${1:-}" != "quick" ]]; then
    PROFILE_FLAGS=(--release)
fi

cargo test --offline "${PROFILE_FLAGS[@]}" \
    --manifest-path "$HERE/daemon/Cargo.toml" \
    --test horon_mesh_orchestrator
echo "ok   Horon topology parity + 10k-entity scaling tests passed"
