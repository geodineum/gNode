#!/usr/bin/env bash
# =============================================================================
# Mint a GeoMesh ValKey identity (MAN-014 A3 / A1)
# =============================================================================
# Strictly enforces the 3-tier trust boundary from zero-trust-distributed-inference.scn.md:
#   - PrivateOwner (`--tier private-owner`): mints `geomesh_worker_<node>` scoped
#     EXCLUSIVELY to `{<constellation>}:geomesh:*`.
#   - DMZ Broker (`--broker`): mints `geomesh_broker_public` scoped EXCLUSIVELY to
#     `{<constellation>}:geomesh:public:*` + revoked/nodes/fraud_proofs/invites.
#   - ComputeOnly / ShardVolunteer: HARD REFUSED (exit 2). Volunteer GPUs MUST
#     hold ZERO ValKey credentials and ZERO WireGuard access to 10.66.0.0/24.
#
# Usage (run ON THE MASTER as root):
#   sudo ./mint-geomesh-worker-identity.sh <node-name> --tier private-owner [--constellation geodineum] [--rotate|--regrant|--revoke]
#   sudo ./mint-geomesh-worker-identity.sh --broker [--constellation geodineum] [--rotate|--regrant|--revoke]
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=acl-tiers.sh
source "${SCRIPT_DIR}/acl-tiers.sh"

NODE=""
TIER=""
BROKER=false
MODE="mint"
CONSTELLATION="geodineum"
DRY_RUN=false

usage() {
    cat <<'EOF'
Usage:
  sudo ./mint-geomesh-worker-identity.sh <node-name> --tier private-owner [options]
  sudo ./mint-geomesh-worker-identity.sh --broker [options]

Options:
  --tier <tier>           MUST be 'private-owner' (compute-only & shard-volunteer are REFUSED)
  --broker                Mint/manage the stateless DMZ broker identity (geomesh_broker_public)
  --constellation <ns>    Constellation namespace (default: geodineum)
  --rotate                Rotate password for existing identity
  --regrant               Re-apply ACL rules without changing password
  --revoke                Delete the ValKey ACL user immediately
  --dry-run               Print ACL command shape without connecting to ValKey
  -h, --help              Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --tier)           TIER="${2:-}"; shift 2 ;;
        --broker)         BROKER=true; shift ;;
        --constellation)  CONSTELLATION="${2:-}"; shift 2 ;;
        --rotate)         MODE="rotate"; shift ;;
        --regrant)        MODE="regrant"; shift ;;
        --revoke)         MODE="revoke"; shift ;;
        --dry-run)        DRY_RUN=true; shift ;;
        -h|--help)        usage; exit 0 ;;
        -*)               echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
        *)                [[ -z "$NODE" ]] || { echo "Unexpected arg: $1" >&2; exit 2; }; NODE="$1"; shift ;;
    esac
done

[[ "$CONSTELLATION" =~ ^[a-z0-9_]{1,48}$ ]] || { echo "FATAL: invalid constellation '${CONSTELLATION}'" >&2; exit 2; }

USER_NAME=""
GRANT_SPEC=""
if [[ "$BROKER" == "true" ]]; then
    USER_NAME="geomesh_broker_public"
    GRANT_SPEC="$(acl_geomesh_broker_tier "$CONSTELLATION")"
else
    [[ -n "$NODE" ]] || { echo "FATAL: <node-name> is required (or pass --broker)" >&2; usage >&2; exit 2; }
    case "${TIER,,}" in
        private-owner|private_owner|privateowner)
            ;;
        compute-only|compute_only|computeonly|shard-volunteer|shard_volunteer|shardvolunteer|volunteer)
            echo "REFUSED (MAN-014 zero-trust invariant): tier '${TIER}' MUST NOT receive a ValKey identity." >&2
            echo "  Volunteer GPUs connect outbound-only over HTTPS/QUIC to geomesh-broker (ZERO ValKey, ZERO WireGuard)." >&2
            exit 2
            ;;
        "")
            echo "FATAL: --tier private-owner is required (explicit opt-in prevents accidental volunteer minting)." >&2
            exit 2
            ;;
        *)
            echo "FATAL: unknown tier '${TIER}' (only --tier private-owner may hold a ValKey identity)." >&2
            exit 2
            ;;
    esac
    SAFE="$(printf '%s' "$NODE" | tr -c 'a-zA-Z0-9_' '_')"
    USER_NAME="geomesh_worker_${SAFE}"
    GRANT_SPEC="$(acl_geomesh_worker_tier "$CONSTELLATION")"
fi

if [[ "$DRY_RUN" == "true" ]]; then
    echo "[DRY] mode=${MODE} user=${USER_NAME}"
    echo "[DRY] grant=${GRANT_SPEC}"
    exit 0
fi

CREDS="${GNODE_CREDENTIAL_DIR:-/etc/geodineum/credentials}"
[[ -r /etc/geodineum/bootstrap.env ]] && source /etc/geodineum/bootstrap.env
HOST="${VALKEY_HOST:-127.0.0.1}"
PORT="${VALKEY_PORT:-47445}"
PW_FILE="${CREDS}/valkey.password"
[[ -r "$PW_FILE" ]] || PW_FILE="${CREDS}/valkey_admin.password"
[[ -r "$PW_FILE" ]] || { echo "FATAL: no ValKey admin credential at ${PW_FILE} — run as root ON THE MASTER." >&2; exit 1; }

vk() { REDISCLI_AUTH="$(<"$PW_FILE")" valkey-cli --no-auth-warning -h "$HOST" -p "$PORT" "$@"; }

if [[ "$MODE" == "revoke" ]]; then
    if [[ -n "$(vk ACL GETUSER "$USER_NAME" 2>/dev/null)" ]]; then
        vk ACL DELUSER "$USER_NAME" >/dev/null
        vk ACL SAVE >/dev/null 2>&1 || true
        echo "Revoked ${USER_NAME}"
    else
        echo "${USER_NAME} does not exist (already revoked)"
    fi
    exit 0
fi

EXISTS="false"
[[ -n "$(vk ACL GETUSER "$USER_NAME" 2>/dev/null)" ]] && EXISTS="true"

if [[ "$MODE" == "regrant" ]]; then
    [[ "$EXISTS" == "true" ]] || { echo "FATAL: ${USER_NAME} does not exist; mint it first." >&2; exit 1; }
    set -f
    # shellcheck disable=SC2086
    SETOUT="$(vk ACL SETUSER "$USER_NAME" $GRANT_SPEC 2>&1)"
    set +f
    [[ "$SETOUT" == "OK" ]] || { echo "FATAL: ACL SETUSER ${USER_NAME} failed: ${SETOUT}" >&2; exit 1; }
    vk ACL SAVE >/dev/null 2>&1 || true
    echo "Regranted ${USER_NAME} (password unchanged)"
    exit 0
fi

if [[ "$EXISTS" == "true" && "$MODE" != "rotate" ]]; then
    echo "Identity ${USER_NAME} already exists (pass --rotate to reissue or --regrant to refresh ACLs)."
    exit 0
fi

NEW_PW="$(head -c 32 /dev/urandom | base64 | tr -d '/+=' | head -c 32)"
PW_HASH="#$(printf '%s' "$NEW_PW" | sha256sum | cut -d' ' -f1)"
set -f
# shellcheck disable=SC2086
SETOUT="$(vk ACL SETUSER "$USER_NAME" resetpass "$PW_HASH" $GRANT_SPEC 2>&1)"
set +f
[[ "$SETOUT" == "OK" ]] || { echo "FATAL: ACL SETUSER ${USER_NAME} failed: ${SETOUT}" >&2; exit 1; }
vk ACL SAVE >/dev/null 2>&1 || true

echo "Minted ${USER_NAME} ($( [[ "$EXISTS" == "true" ]] && echo rotated || echo new ))"
echo "Grant:  ${GRANT_SPEC}"
if [[ "$BROKER" == "true" ]]; then
    local_file="${CREDS}/valkey_geomesh_broker.password"
    ( umask 077; printf '%s\n' "$NEW_PW" > "$local_file" )
    chown root:geodineum-creds "$local_file" 2>/dev/null || chown root:root "$local_file"
    chmod 0640 "$local_file"
    echo "Saved broker credential: ${local_file} (0640, never printed)"
else
    echo "One-time password for ${NODE} (install as 0640 /etc/geomesh/valkey_worker.password):"
    echo "  VALKEY_USER=${USER_NAME}"
    echo "  VALKEY_PASSWORD=${NEW_PW}"
fi
