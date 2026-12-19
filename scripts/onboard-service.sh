#!/bin/bash
#
# gNode Service Onboarding — One-command setup for new services
#
# Creates everything a service needs to participate in the gNode mesh:
#   1. ACL user (idempotent — skips if already exists)
#   2. ValKey streams + registry (via GNODE_PROVISION_SERVICE)
#   3. Manifest location (adds to discovery-paths.conf: the CLI finds a service's .geodineum there;
#      the daemon has read none of it since the one-topology flip)
#   4. Tenant/owner group (optional, for cross-site discovery)
#
# Default environment is "testing" — sites are gated behind a ViewKey
# until explicitly promoted to production. This prevents new sites from
# being publicly visible before they are ready.
#
# Usage:
#   ./scripts/onboard-service.sh <site_id> [OPTIONS]
#
# Examples:
#   # Full onboarding with YAML discovery (default: testing environment)
#   ./scripts/onboard-service.sh my_inference --yaml /opt/my-inference-service
#
#   # Production-ready service
#   ./scripts/onboard-service.sh my_app --yaml /opt/app --environment production
#
#   # With tenant grouping for cross-site discovery
#   ./scripts/onboard-service.sh my_app --owner acme --yaml /opt/acme/app/config
#
#   # Dry-run to preview
#   ./scripts/onboard-service.sh my_service --yaml /opt/my-service --dry-run
#
# For service removal, see: deregister-service.sh
#

set -euo pipefail

# ─── PERMISSION / ACL MODEL — 2 COORDINATED LOCATIONS (keep in sync) ─────────
# ValKey credential ownership + client ACL grants are defined in TWO places
# that MUST change together (fixing one alone is what caused the geodine
# NOAUTH crash-loop). Canonical model + rationale: the installer repos' CONTRACTS/permission-model.md.
#   [1] THIS FILE (command set: acl-tiers.sh) — every service's and site's creds: ACL grant + root:<group> 0640
#                   (--cred-group: geodineum-web for sites, the component's own group
#                   for services) + .owner sidecar
#   [2] Geodineum[-pro]/lib/geodeploy.sh :: geodeploy_fix_all_credentials()
#                   — deploy-time enforcement from the .owner sidecars (NO www-data default)
# Change the cred owner/group/mode or the client ACL command set in any one →
# mirror it in the other (and any live-migration script).
# ────────────────────────────────────────────────────────────────────────────

# =============================================================================
# Configuration
# =============================================================================

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"
source "$SCRIPT_DIR/cli/constellation.sh"
source "$SCRIPT_DIR/cli/grants-ledger.sh"
source "$SCRIPT_DIR/acl-tiers.sh"

# Credential and config directories (centralized FHS layout)
CREDENTIAL_DIR="${GNODE_CREDENTIAL_DIR:-/etc/geodineum/credentials}"
DISCOVERY_PATHS_FILE="${GNODE_DISCOVERY_PATHS_FILE:-/etc/geodineum/components/gnode-daemon/discovery-paths.conf}"
VALKEY_CLI="$SCRIPT_DIR/valkey-cli-secure.sh"

# ValKey is local on the master and the master's VPN address on every other
# node. VALKEY_HOST comes from bootstrap.env via load_ecosystem_config; without
# it these calls silently target localhost, which on a worker is nothing.
valkey_target_host() { echo "${VALKEY_HOST:-127.0.0.1}"; }

# Admin password for ACL operations (gnode_daemon has -@dangerous, so we need
# default user). The admin credential lives ONLY on the node that owns the
# ValKey — minting ACL users is the master's job, not a worker's.
VALKEY_ADMIN_PASSWORD_FILE="${CREDENTIAL_DIR}/valkey.password"
valkey_admin_cli() {
    if [[ -f "$VALKEY_ADMIN_PASSWORD_FILE" ]]; then
        REDISCLI_AUTH="$(cat "$VALKEY_ADMIN_PASSWORD_FILE")" \
            valkey-cli -h "$(valkey_target_host)" -p "${VALKEY_PORT:-47445}" "$@"
    else
        log_error "Admin password file not found: $VALKEY_ADMIN_PASSWORD_FILE"
        log_error "ACL provisioning requires the ValKey admin credential, which by"
        log_error "design exists only on the constellation master. Run this on the"
        log_error "master: geodineum register <name> --node <node>"
        return 1
    fi
}

# Manifest-policy composer (same lib the web path sources) — the service path
# composes grants from the manifest's consumes/produces. There is NO fallback:
# a service that declares nothing gets refused, not a uniform powerset.
_GEO_LIB_DIR="${GEODINEUM_ROOT:-/opt/geodineum}/Geodineum/lib"
if [[ -r "$_GEO_LIB_DIR/manifest-policy.sh" ]]; then
    # shellcheck source=/opt/geodineum/Geodineum/lib/manifest-policy.sh
    source "$_GEO_LIB_DIR/manifest-policy.sh"
fi

# Apply keyspace + channel grants for $ACL_USER, composed from the manifest's
# consumes/produces (validated, own-namespace + well-known trees only,
# REFUSAL ABORTS). The old legacy-uniform grant block is gone: it existed as
# a silent default, silently handed the historical powerset to any service
# that declared nothing, and was indistinguishable from a correct grant on
# every own-namespace check. A service without declarations now fails loud
# here instead — `geodineum register` writes a
# declaring manifest for you.
# Cross-service access is NEVER a self-declared grant — that is the daemon
# relay's lane, with its own authorization (relay/policy.rs).
apply_service_grants() {
    local _key_grants=() _channel_grants=() _use_manifest=false

    # A manifest that DECLARES grants but cannot be READ must never fall back
    # to the broad legacy set. policy_manifest_has_data returns false both when
    # a manifest declares nothing and when yq is absent — indistinguishable to
    # the caller, and the second case hands out
    # {testing,staging,acceptance,production}:gnode:*, ~gnode:*, ~topology:*,
    # ~template:*, ~membership:* to a service that asked for five patterns.
    #
    # Detected with grep rather than yq, precisely because yq is what might be
    # missing. Three services were onboarded this way and every own-namespace
    # ACL check still passed, so nothing looked wrong.
    if [[ -n "$RESOLVED_YAML" ]] && grep -qE '^[[:space:]]*(consumes|produces):' "$RESOLVED_YAML" 2>/dev/null; then
        if ! command -v yq >/dev/null 2>&1; then
            log_error "Manifest declares consumes/produces but yq is not on PATH."
            log_error "  Falling back to the broad legacy grant set would silently give"
            log_error "  this service far more than it asked for, and every own-namespace"
            log_error "  check would still pass. Refusing."
            log_error "  Fix: install yq system-wide (e.g. /usr/local/bin/yq), then re-run"
            log_error "       with --regrant."
            exit 1
        fi
        if ! declare -F policy_manifest_has_data >/dev/null 2>&1; then
            log_error "Manifest declares consumes/produces but manifest-policy.sh was not"
            log_error "  sourced (looked in ${_GEO_LIB_DIR}). Refusing rather than granting"
            log_error "  the legacy set."
            exit 1
        fi
    fi

    if [[ -n "$RESOLVED_YAML" ]] && declare -F policy_manifest_has_data >/dev/null 2>&1 \
       && policy_manifest_has_data "$RESOLVED_YAML"; then
        log_info "Manifest declarations detected: $RESOLVED_YAML"
        if mapfile -t _key_grants < <(policy_compose_key_grants "$RESOLVED_YAML" "$SITE_ID" "$SITE_ID" "$TOPOLOGY_NS") \
           && mapfile -t _channel_grants < <(policy_compose_channel_grants "$RESOLVED_YAML" "$SITE_ID" "$SITE_ID" "$TOPOLOGY_NS") \
           && [[ ${#_key_grants[@]} -gt 0 ]]; then
            _use_manifest=true
        else
            log_error "Manifest grant composition refused — aborting onboarding (namespace policy)"
            exit 1
        fi
    fi

    if [[ "$_use_manifest" == "true" ]]; then
        # Safe base: own namespace (tagged + legacy alias), the service's OWN
        # heartbeat key, and READ on the shared gnode bus. The shared topology is
        # written by the daemon tier only; a client that could HDEL another
        # entity or DEL the whole hash was the TOPOLOGY-ACL-SCOPE finding. Reads
        # of no-writes functions go through FCALL_RO (the rw form is refused on
        # a read-only pattern by design). clearselectors keeps regrants
        # idempotent; the grant ledger's approvals in force are replayed, so a
        # regrant never silently revokes what an operator approved.
        local _ledger
        _ledger="$(valkey_admin_cli XRANGE "{${TOPOLOGY_NS}}:gnode:grants:ledger" - + 2>&1)"
        if [[ -n "$_ledger" && ! "$_ledger" =~ ^[0-9]+-[0-9]+ ]]; then
            log_error "Cannot read the grant ledger (${_ledger%%$'\n'*}); refusing a regrant that would drop approved grants"
            exit 1
        fi
        local -a _ledger_grants=()
        mapfile -t _ledger_grants < <(printf '%s\n' "$_ledger" | grants_in_force "$SITE_ID")
        valkey_admin_cli ACL SETUSER "$ACL_USER" clearselectors resetkeys \
            "~${SITE_ID}:*" \
            "~{${SITE_ID}}:*" \
            "~{${TOPOLOGY_NS}}:gnode:heartbeat:*:${SITE_ID}:*" \
            "%R~{${TOPOLOGY_NS}}:gnode:*" \
            "${_key_grants[@]}" "${_ledger_grants[@]}" >/dev/null
        log_success "Keyspace grants set (manifest-driven: ${#_key_grants[@]} declared + ${#_ledger_grants[@]} approved in the ledger + safe base; shared bus read-only)"
    else
        log_error "No manifest declarations — refusing to grant."
        log_error "  This service's manifest declares no consumes:/produces:, and the old"
        log_error "  fallback (the broad legacy-uniform grant set) is retired: it silently"
        log_error "  handed out {testing..production}:gnode:*, gnode:*, topology:*,"
        log_error "  template:*, membership:* to services that asked for nothing."
        log_error "  Fix: declare consumes:/produces: in the manifest"
        log_error "       (.geodineum/gnode_services.yaml — see CONTRACTS/SERVICE_ONBOARDING.md),"
        log_error "       or write it with:  sudo geodineum register <name> --new <type> --env <env> --dry-run"
        log_error "  Then re-run with --regrant."
        exit 1
    fi

    if [[ "$_use_manifest" == "true" && ${#_channel_grants[@]} -gt 0 ]]; then
        valkey_admin_cli ACL SETUSER "$ACL_USER" resetchannels "${_channel_grants[@]}" >/dev/null
        log_success "Channel grants set (manifest-driven, ${#_channel_grants[@]})"
    else
        valkey_admin_cli ACL SETUSER "$ACL_USER" resetchannels "&*" >/dev/null
    fi

    # PERSIST. ACL SETUSER is in-memory until ACL SAVE writes the aclfile, so
    # without this a ValKey restart silently reverts to whatever was last
    # persisted. That happened: --regrant recomposed three services correctly,
    # the box restarted, and all three came back holding the broad legacy set
    # with nothing reporting it — the ACL simply WAS the old one again.
    #
    # Saved HERE rather than at each call site, because the function that
    # mutates the grants is the one that must durably record them. The create
    # paths also save after setting COMMAND grants; a second save is harmless
    # and idempotent, and is cheaper than a call site forgetting.
    valkey_admin_cli ACL SAVE >/dev/null 2>&1 \
        || log_warning "ACL SAVE failed — grants are live but will NOT survive a ValKey restart"
}

# Daemon password for non-ACL operations (topology registration). Every node
# that joined the constellation holds this credential.
valkey_daemon_cli() {
    local daemon_pass_file="${CREDENTIAL_DIR}/valkey_daemon.password"
    if [[ -f "$daemon_pass_file" ]]; then
        REDISCLI_AUTH="$(cat "$daemon_pass_file")" \
            valkey-cli -h "$(valkey_target_host)" -p "${VALKEY_PORT:-47445}" --user gnode_daemon "$@"
    else
        log_error "Daemon password file not found: $daemon_pass_file"
        return 1
    fi
}

# Canonical ecosystem config loader (installed by Geodineum installer).
GEODINEUM_LIB="${GEODINEUM_LIB:-/usr/local/lib/geodineum}"
if [[ ! -r "$GEODINEUM_LIB/bootstrap-loader.sh" ]]; then
    echo "FATAL: $GEODINEUM_LIB/bootstrap-loader.sh not found. Run installer first." >&2
    exit 1
fi
# shellcheck source=/usr/local/lib/geodineum/bootstrap-loader.sh
source "$GEODINEUM_LIB/bootstrap-loader.sh"
load_ecosystem_config

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

# Logging
log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[OK]${NC} $1"; }
log_warning() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1" >&2; }
log_step() { echo ""; echo -e "${CYAN}==>${NC} ${BOLD}$1${NC}"; }
log_dry() { echo -e "${YELLOW}[DRY-RUN]${NC} Would: $1"; }

# =============================================================================
# Usage
# =============================================================================

usage() {
    cat << 'EOF'
Usage: onboard-service.sh <site_id> [OPTIONS]

Arguments:
  site_id              Unique identifier (lowercase, numbers, underscores only)

Options:
  --yaml PATH          Path to service YAML (file or directory)
                       Directories are probed for gnode_services.yaml / geometric_topology.yaml
  --owner OWNER_ID     Tenant/owner group for cross-site discovery
  --environment ENV    Single DTAP environment (default: testing)
  --environments JSON  JSON array of environments (e.g. '["testing","production"]')
  --notify-email EMAIL Notification recipient (configures COMMS email channel)
  --dry-run            Preview all actions without making changes
  --no-mail-probe      Skip the Step 5.5 dispatch probe (ACL-only operations such as --regrant;
            a probe emails the site's configured recipients)
  --force              Regenerate ACL password even if it exists
  -h, --help           Show this help message

Manifest format (gnode_services.yaml — ONE schema, all generators emit it):
  profile: service              # web|headless|service|system|component
  environment: production       # DTAP tier — REQUIRED (flag|manifest|abort)
  services:
    - id: "myservice"
      metadata:
        description: "What this service does"
        type: "service"
        tier: "SERVICE"
  consumes: []                  # REQUIRED section — grants compose from these;
  produces:                     # an undeclared manifest is REFUSED (no fallback)
    - "{myservice}:gnode:comms:*"

Full documentation: Geodineum[-pro]/CONTRACTS/SERVICE_ONBOARDING.md
EOF
}

# =============================================================================
# Argument Parsing
# =============================================================================

SITE_ID=""
YAML_PATH=""
# Capability profile for the service's own (C) entity (web|headless|service|
# system|component). The site registers ONE entity from this profile's 30-dim
# defaults. Defaults to `web` (the common case); override with --profile.
PROFILE="${GNODE_SERVICE_PROFILE:-}"
PROFILE_SOURCE=""
OWNER=""
ENVIRONMENT=""
ENVIRONMENTS=""
NOTIFY_EMAIL=""
DRY_RUN="false"
FORCE="false"
# Re-apply manifest grants WITHOUT rotating the credential. Distinct from
# --force, which regenerates the password: recomposing policy is not the same
# operation as re-minting an identity, and conflating them means every policy
# fix costs a rotation.
REGRANT="false"
MAIL_PROBE="true"
# Per-component cred isolation: the single-member group that may read THIS
# component's cred (only its own runtime identity). Defaults to the shared
# geodineum group for back-compat; `register component` passes the component's
# private group so no component can read another's cred.
CRED_GROUP="${GNODE_CRED_GROUP:-geodineum}"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --yaml)         YAML_PATH="$2"; shift 2 ;;
        --profile)      PROFILE="$2"; PROFILE_SOURCE="--profile"; shift 2 ;;
        --cred-group)   CRED_GROUP="$2"; shift 2 ;;
        --owner)        OWNER="$2"; shift 2 ;;
        --environment)  ENVIRONMENT="$2"; shift 2 ;;
        --environments) ENVIRONMENTS="$2"; shift 2 ;;
        --notify-email) NOTIFY_EMAIL="$2"; shift 2 ;;
        --dry-run)      DRY_RUN="true"; shift ;;
        --force)        FORCE="true"; shift ;;
        --regrant)      REGRANT="true"; shift ;;
        --no-mail-probe) MAIL_PROBE="false"; shift ;;
        -h|--help)      usage; exit 0 ;;
        -*)             log_error "Unknown option: $1"; usage; exit 1 ;;
        *)
            if [[ -z "$SITE_ID" ]]; then
                SITE_ID="$1"
            else
                log_error "Unexpected argument: $1"
                usage; exit 1
            fi
            shift ;;
    esac
done

# =============================================================================
# Validation
# =============================================================================

if [[ -z "$SITE_ID" ]]; then
    log_error "Site ID is required"
    usage
    exit 1
fi

# --regrant re-runs registration, which re-stamps dim-20 of the capability
# vector from ENVIRONMENT. Defaulting that to "testing" on a RE-run silently
# moves a live service out of production discovery — the grants and the
# topology entry both still look correct, so nothing reports it. A first
# onboard may default (gated until promoted); a re-grant may not guess.
if [[ "$REGRANT" == "true" && -z "$ENVIRONMENT" && -z "$ENVIRONMENTS" ]]; then
    log_error "--regrant requires --environment explicitly."
    log_error "  Re-registration re-stamps dim-20 (environment) of the capability"
    log_error "  vector. Defaulting to 'testing' here would DTAP-gate a service that"
    log_error "  is already in production, and nothing downstream would say so."
    log_error "  e.g.  --environment production"
    exit 1
fi

# Validate site_id format
if ! [[ "$SITE_ID" =~ ^[a-z0-9_]+$ ]]; then
    log_error "Invalid site_id: '$SITE_ID' (must be lowercase letters, numbers, and underscores only)"
    exit 1
fi

# Resolve YAML path
RESOLVED_YAML=""
if [[ -n "$YAML_PATH" ]]; then
    if [[ -f "$YAML_PATH" ]]; then
        RESOLVED_YAML="$YAML_PATH"
    elif [[ -d "$YAML_PATH" ]]; then
        # Probe for recognized filenames (same order as daemon).
        #
        # .geodineum/ is checked FIRST because it is the convention the other
        # half of this toolchain writes: `geodineum register` creates
        # .geodineum/gnode_services.yaml in the service root. This script not
        # looking there meant a service onboarded the paved way could not be
        # onboarded by the paved tool — you had to know to pass the hidden
        # subdirectory yourself.
        if [[ -f "$YAML_PATH/.geodineum/gnode_services.yaml" ]]; then
            RESOLVED_YAML="$YAML_PATH/.geodineum/gnode_services.yaml"
        elif [[ -f "$YAML_PATH/gnode_services.yaml" ]]; then
            RESOLVED_YAML="$YAML_PATH/gnode_services.yaml"
        elif [[ -f "$YAML_PATH/config/gnode_services.yaml" ]]; then
            RESOLVED_YAML="$YAML_PATH/config/gnode_services.yaml"
        elif [[ -f "$YAML_PATH/geometric_topology.yaml" ]]; then
            RESOLVED_YAML="$YAML_PATH/geometric_topology.yaml"
        elif [[ -f "$YAML_PATH/config/geometric_topology.yaml" ]]; then
            RESOLVED_YAML="$YAML_PATH/config/geometric_topology.yaml"
        else
            log_error "No manifest found under: $YAML_PATH"
            log_error "  probed: .geodineum/gnode_services.yaml, gnode_services.yaml,"
            log_error "          config/gnode_services.yaml, geometric_topology.yaml,"
            log_error "          config/geometric_topology.yaml"
            exit 1
        fi
    else
        log_error "YAML path does not exist: $YAML_PATH"
        exit 1
    fi
    log_info "Service config: $RESOLVED_YAML"
fi

# Resolve environments
TOPOLOGY_NS="$(gnode_cli_constellation)"
# The manifest's gnode.constellation names where the service registers and whose
# heartbeat family it writes (SPEC-ONE-TOPOLOGY §10); the environment is the fallback.
if [[ -n "${RESOLVED_YAML:-}" && -f "${RESOLVED_YAML:-}" ]] && command -v yq >/dev/null 2>&1; then
    _manifest_constellation=$(yq eval '.gnode.constellation // ""' "$RESOLVED_YAML" 2>/dev/null | tr -d '"')
    if [[ -n "$_manifest_constellation" && "$_manifest_constellation" != "null" ]]; then
        TOPOLOGY_NS="$_manifest_constellation"
    fi
fi
if [[ -n "$ENVIRONMENT" && -n "$ENVIRONMENTS" ]]; then
    log_error "Cannot specify both --environment and --environments"
    exit 1
fi
if [[ -n "$ENVIRONMENT" ]]; then
    ENVIRONMENTS="[\"$ENVIRONMENT\"]"
fi
if [[ -z "$ENVIRONMENTS" ]]; then
    # No silent default (the old '["testing"]' fallback registered production
    # sites as testing without anyone noticing — audit SB-8.108 finding 3).
    # Precedence: --environment/--environments > manifest `environment:` > ABORT.
    _manifest_env=""
    if [[ -n "${RESOLVED_YAML:-}" && -f "${RESOLVED_YAML:-}" ]] && command -v yq >/dev/null 2>&1; then
        _manifest_env=$(yq eval '.environment // ""' "$RESOLVED_YAML" 2>/dev/null | tr -d '"')
        [[ "$_manifest_env" == "null" ]] && _manifest_env=""
    fi
    if [[ -n "$_manifest_env" ]]; then
        ENVIRONMENTS="["$_manifest_env"]"
        log_info "Environment:  $_manifest_env (from manifest)"
    else
        log_error "No environment given. Pass --environment <tier> or declare 'environment:' in the manifest."
        log_error "(dev|test|testing|staging|acceptance|production — nothing is assumed.)"
        exit 1
    fi
fi
# Primary DTAP env for dim-20 embedding — the first (and, for sites, only) of
# ENVIRONMENTS, which now subsumes both --environment and the default.
PRIMARY_ENV=$(echo "$ENVIRONMENTS" | python3 -c "import sys,json; print(json.loads(sys.stdin.read())[0])" 2>/dev/null || echo "")

ACL_USER="gnode_client_${SITE_ID}"
PASSWORD_FILE="${CREDENTIAL_DIR}/valkey_client_${SITE_ID}.password"

# =============================================================================
# COMMS Settings Builder
# =============================================================================

# Build a SiteSettings JSON blob matching the Rust SiteSettings struct
# (Geodineum-COMMS deserializes this with serde — must match exactly)
build_comms_settings_json() {
    local site_id="$1"
    local email="$2"
    local domain="${site_id//_/.}"

    cat <<ENDJSON
{
  "site_id": "${site_id}",
  "enabled": true,
  "channels": {
    "email": {
      "enabled": true,
      "config": {
        "smtp_host": "localhost",
        "smtp_port": 25,
        "smtp_tls": false,
        "from_address": "noreply@${domain}",
        "from_name": "Geodineum"
      },
      "recipients": [
        {"email": "${email}", "types": ["all"], "min_priority": 5}
      ]
    }
  },
  "routing_rules": [
    {"type": "all", "channels": ["email"]}
  ],
  "rate_limits": {},
  "filters": {"spam_enabled": false},
  "retry": {"max_attempts": 5, "base_delay_secs": 30, "max_delay_secs": 3600}
}
ENDJSON
}

# =============================================================================
# Summary
# =============================================================================

# =============================================================================
# Resolve the capability profile
# =============================================================================
# Precedence: --profile > manifest `profile:` > web.
#
# The manifest is the right home. No caller in this estate passes --profile —
# site.sh, register.sh and pipeline.sh all relied on the bare default, which is
# correct for a website and wrong for everything else, and pipeline.sh onboards
# SERVICES. A repo that declares its own nature once fixes every caller at the
# same time, without breaking the web path.
#
# `services[].capabilities` looks like it should do this and does not — nothing
# reads it. The profile is what actually produces the 30-dim vector, so the
# SOURCE is logged rather than assumed: a service silently registered as a
# client-facing website gets matched by discovery for work it cannot do.
if [[ -z "$PROFILE" && -n "$RESOLVED_YAML" ]] && command -v yq >/dev/null 2>&1; then
    _manifest_profile=$(yq eval '.profile // ""' "$RESOLVED_YAML" 2>/dev/null | tr -d '"')
    if [[ -n "$_manifest_profile" && "$_manifest_profile" != "null" ]]; then
        PROFILE="$_manifest_profile"
        PROFILE_SOURCE="manifest"
    fi
fi
# The manifest's gnode: block is the declaration; a profile only stands in for it.
_manifest_shape=""
if [[ -n "$RESOLVED_YAML" ]] && command -v yq >/dev/null 2>&1; then
    _manifest_shape=$(yq eval '.gnode.shape // ""' "$RESOLVED_YAML" 2>/dev/null | tr -d '"')
    [[ "$_manifest_shape" == null ]] && _manifest_shape=""
fi
if [[ -n "$_manifest_shape" ]]; then
    case "$_manifest_shape" in site) _shape_profile=web ;; app) _shape_profile=headless ;; *) _shape_profile=service ;; esac
    if [[ -z "$PROFILE" ]]; then
        PROFILE="$_shape_profile"; PROFILE_SOURCE="manifest gnode.shape"
    elif [[ "$(gnode_cli_shape "$PROFILE")" != "$_manifest_shape" ]]; then
        log_warning "Profile '$PROFILE' ($PROFILE_SOURCE) disagrees with the manifest's gnode.shape '$_manifest_shape' — the shape wins"
        PROFILE="$_shape_profile"; PROFILE_SOURCE="manifest gnode.shape"
    fi
fi
SHAPE="${_manifest_shape:-$(gnode_cli_shape "${PROFILE:-web}")}"
if [[ -z "$PROFILE" ]]; then
    PROFILE="web"
    PROFILE_SOURCE="DEFAULT"
    log_warning "No profile given and none declared in the manifest — defaulting to 'web'."
    log_warning "  A 'web' vector describes a client-facing HTTP service. If this is an"
    log_warning "  internal daemon, discovery will match it for work it cannot do."
    log_warning "  Declare 'profile: service' in the manifest, or pass --profile."
fi

echo ""
echo -e "${BOLD}gNode Service Onboarding${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
log_info "Site ID:      $SITE_ID"
log_info "ACL User:     $ACL_USER"
log_info "Environments: $ENVIRONMENTS"
log_info "Profile:      $PROFILE (from ${PROFILE_SOURCE})"
if [[ -n "$OWNER" ]]; then
    log_info "Owner/Tenant: $OWNER"
fi
if [[ -n "$NOTIFY_EMAIL" ]]; then
    log_info "Notify Email: $NOTIFY_EMAIL"
fi
if [[ -n "$RESOLVED_YAML" ]]; then
    log_info "YAML Config:  $RESOLVED_YAML"
fi
if [[ "$DRY_RUN" == "true" ]]; then
    log_warning "DRY RUN — No changes will be made"
fi
echo ""

# =============================================================================
# Step 1: ACL User Creation (idempotent)
# =============================================================================

log_step "Step 1: ACL User Setup"

# Check current state
ACL_EXISTS="false"
PASSWORD_EXISTS="false"
PASSWORD=""

if [[ -f "$PASSWORD_FILE" ]]; then
    PASSWORD_EXISTS="true"
    PASSWORD=$(cat "$PASSWORD_FILE")
fi

# Check if ACL user exists in ValKey
if valkey_admin_cli ACL GETUSER "$ACL_USER" >/dev/null 2>&1; then
    ACL_EXISTS="true"
fi

if [[ "$ACL_EXISTS" == "true" && "$PASSWORD_EXISTS" == "true" && "$REGRANT" == "true" ]]; then
    # The identity is fine; only the POLICY is stale. This exists because the
    # skip below is silent about grants: a service onboarded while yq was
    # missing holds the broad legacy powerset, and re-running produced
    # "already provisioned (skipping)" without ever recomposing it. The ACL
    # looked correct on every own-namespace check and was wider than declared.
    # Reset the full command allowlist as well (nocommands + ACL_CLIENT_COMMANDS
    # + acl_client_scan) so stale legacy commands like +scan or +keys are stripped.
    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "Re-apply keyspace/channel grants and reset command list (nocommands + ACL_CLIENT_COMMANDS + $(acl_client_scan "$RESOLVED_YAML" "$SHAPE")) for ${ACL_USER}"
    else
        log_info "Re-applying grants from the manifest (credential untouched)"
        apply_service_grants
        valkey_admin_cli ACL SETUSER "$ACL_USER" nocommands "${ACL_CLIENT_COMMANDS[@]}" \
            "$(acl_client_scan "$RESOLVED_YAML" "$SHAPE")" >/dev/null
        valkey_admin_cli ACL SAVE >/dev/null 2>&1 || log_warning "ACL SAVE failed — the recomposed command/SCAN grants will NOT survive a ValKey restart"
        log_success "Grants recomposed for ${ACL_USER}"
    fi
elif [[ "$ACL_EXISTS" == "true" && "$PASSWORD_EXISTS" == "true" && "$FORCE" != "true" ]]; then
    log_success "ACL user already provisioned (skipping — use --regrant to re-apply manifest policy)"
elif [[ "$PASSWORD_EXISTS" == "true" && "$ACL_EXISTS" == "false" ]]; then
    log_warning "Password file exists but ACL user missing — recreating user"
    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "ACL SETUSER $ACL_USER on resetpass >*** (using existing password)"
    else
        valkey_admin_cli <<EOF >/dev/null
ACL SETUSER $ACL_USER on resetpass >$PASSWORD
EOF
        # Keyspace + channel grants: manifest-composed when declared, legacy
        # uniform otherwise (apply_service_grants, top of file).
        apply_service_grants
        valkey_admin_cli ACL SETUSER "$ACL_USER" nocommands "${ACL_CLIENT_COMMANDS[@]}" \
            "$(acl_client_scan "$RESOLVED_YAML" "$SHAPE")" >/dev/null
        valkey_admin_cli ACL SAVE >/dev/null
        log_success "ACL user recreated with existing password"
    fi
else
    # Generate new password and create ACL user
    if [[ "$FORCE" == "true" && "$PASSWORD_EXISTS" == "true" ]]; then
        log_warning "Regenerating credentials (--force)"
    fi
    PASSWORD=$(openssl rand -hex 32)

    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "Generate 64-char hex password"
        log_dry "Store at: $PASSWORD_FILE (640, gnode:www-data)"
        log_dry "ACL SETUSER $ACL_USER on resetpass >***"
        log_dry "Set keyspace + command permissions"
        log_dry "ACL SAVE"
    else
        # Store password file first (fail-safe for re-runs)
        echo -n "$PASSWORD" > "$PASSWORD_FILE"
        chmod 640 "$PASSWORD_FILE"
        # Service cred — PER-COMPONENT isolation: owner root (integrity), group
        # = this component's single-member group (CRED_GROUP), so ONLY its own
        # runtime user reads it and no component can read another's cred.
        # Defaults to geodineum (shared) for back-compat; `register component`
        # passes the private group. www-data is in NEITHER → a web-tier
        # compromise cannot read service creds. The .owner sidecar lets the
        # deploy credentials pass preserve this.
        if [[ "$CRED_GROUP" != "geodineum" ]] && ! getent group "$CRED_GROUP" >/dev/null 2>&1; then
            groupadd --system "$CRED_GROUP" 2>/dev/null || CRED_GROUP="geodineum"
        fi
        chown "root:${CRED_GROUP}" "$PASSWORD_FILE" 2>/dev/null || true
        printf 'root:%s:640\n' "$CRED_GROUP" > "${PASSWORD_FILE}.owner" 2>/dev/null || true
        log_success "Password stored: $PASSWORD_FILE (group ${CRED_GROUP})"
        # Minted in this run: if the run fails from here, take it back, so a refused
        # manifest leaves no identity without a service behind it.
        _NEW_IDENTITY=1
        trap '_rc=$?; if [[ $_rc -ne 0 && "${_NEW_IDENTITY:-0}" == 1 ]]; then valkey_admin_cli ACL DELUSER "$ACL_USER" >/dev/null 2>&1; valkey_admin_cli ACL SAVE >/dev/null 2>&1; rm -f "$PASSWORD_FILE" "${PASSWORD_FILE}.owner"; log_warning "Onboarding failed: the identity it had just minted (${ACL_USER}) was removed again; geodineum deregister ${SITE_ID} clears the rest"; fi' EXIT

        # Create ACL user
        valkey_admin_cli <<EOF >/dev/null
ACL SETUSER $ACL_USER on resetpass >$PASSWORD
EOF
        # Keyspace + channel grants: manifest-composed when declared, legacy
        # uniform otherwise (apply_service_grants, top of file).
        apply_service_grants
        valkey_admin_cli ACL SETUSER "$ACL_USER" nocommands "${ACL_CLIENT_COMMANDS[@]}" \
            "$(acl_client_scan "$RESOLVED_YAML" "$SHAPE")" >/dev/null
        valkey_admin_cli ACL SAVE >/dev/null
        log_success "ACL user created: $ACL_USER"
    fi
fi

# =============================================================================
# Step 2: Stream Provisioning (always — single registration path)
# =============================================================================

log_step "Step 2: Stream Provisioning"

PROVISION_ARGS="$SITE_ID $ENVIRONMENTS $TOPOLOGY_NS"
if [[ -n "$OWNER" ]]; then
    PROVISION_ARGS="$PROVISION_ARGS $OWNER"
fi

if [[ "$DRY_RUN" == "true" ]]; then
    log_dry "FCALL GNODE_PROVISION_SERVICE 0 $PROVISION_ARGS"
else
    RESULT=$(valkey_daemon_cli FCALL GNODE_PROVISION_SERVICE 0 "$SITE_ID" "$ENVIRONMENTS" "$TOPOLOGY_NS" "${OWNER:-}" 2>&1) || {
        log_error "Stream provisioning failed: $RESULT"
        log_error "Cannot continue without streams — registration incomplete"
        exit 1
    }
    log_success "Streams provisioned for $SITE_ID"
fi

# =============================================================================
# Step 3: Register Discovery Path
# =============================================================================

if [[ -n "$YAML_PATH" ]]; then
    log_step "Step 3: Manifest Location"

    # Use the original --yaml path (directory or file), not the resolved YAML
    DISCOVERY_ENTRY="$YAML_PATH"

    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "Add to $DISCOVERY_PATHS_FILE: $DISCOVERY_ENTRY"
    else
        # Create discovery paths file if it doesn't exist
        if [[ ! -f "$DISCOVERY_PATHS_FILE" ]]; then
            cat > "$DISCOVERY_PATHS_FILE" << 'HEADER'
# Manifest locations: where the geodineum CLI looks for a service's .geodineum (a .registered file names
# the site). The daemon does not read this file; registration is by name on the one topology.
HEADER
            chmod 640 "$DISCOVERY_PATHS_FILE"
            chown gnode:gnode "$DISCOVERY_PATHS_FILE" 2>/dev/null || true
        fi

        # Idempotent append
        if grep -qxF "$DISCOVERY_ENTRY" "$DISCOVERY_PATHS_FILE" 2>/dev/null; then
            log_info "Manifest location already listed (skipping)"
        else
            echo "$DISCOVERY_ENTRY" >> "$DISCOVERY_PATHS_FILE"
            log_success "Manifest location listed: $DISCOVERY_ENTRY"
            # The registration ledger (Geodineum lib/common.sh): what registering
            # created on this host, so `geodineum deregister` undoes exactly that.
            _ledger_dir="${GEODINEUM_REGISTRATIONS_DIR:-/etc/geodineum/registrations}"
            install -d -m 0750 "$_ledger_dir"
            _ledger_line="config"$'\t'"discovery"$'\t'"$DISCOVERY_ENTRY"
            grep -qxF -- "$_ledger_line" "$_ledger_dir/${SITE_ID}.tsv" 2>/dev/null \
                || { printf '%s\n' "$_ledger_line" >> "$_ledger_dir/${SITE_ID}.tsv"; chmod 0640 "$_ledger_dir/${SITE_ID}.tsv"; }
        fi
    fi
else
    log_step "Step 3: Discovery Path Registration (skipped — no --yaml)"
    log_info "Pass --yaml to register a service YAML for daemon discovery"
fi

# =============================================================================
# Step 3.5: Topology registration
# The service's own entity by name on the one topology, through the daemon's
# register-tools (it codes the words the manifest's gnode: block declares; the
# profile stands in when there is no block). A site is placed on this node: its
# health is this node's daemon heartbeat. An app or daemon is placed by its own
# heartbeat. Then the intent: what was declared, so the daemon can re-derive it.
# =============================================================================

if [[ "$DRY_RUN" == "true" ]]; then
    log_dry "register-tools --tier service --site $SITE_ID (shape $SHAPE in {$TOPOLOGY_NS})$([[ "$SHAPE" == site ]] && echo ", placed on $(gnode_cli_node_id)")"
    log_dry "HSET {$TOPOLOGY_NS}:gnode:registrations $SITE_ID"
else
    log_step "Step 3.5: Topology Registration"
    DAEMON_BIN="${GNODE_DAEMON_BIN:-${PROJECT_ROOT}/daemon/target/release/gnode-daemon}"
    [[ -x "$DAEMON_BIN" ]] || DAEMON_BIN="$(command -v gnode-daemon 2>/dev/null || true)"
    DAEMON_CRED="${CREDENTIAL_DIR}/valkey_daemon.password"
    [[ -n "$DAEMON_BIN" ]] || { log_error "gnode-daemon binary not found — '$SITE_ID' is NOT on the topology"; exit 1; }
    [[ -r "$DAEMON_CRED" ]] || { log_error "Cannot read $DAEMON_CRED — '$SITE_ID' is NOT on the topology"; exit 1; }
    _manifest_arg=()
    [[ -n "${RESOLVED_YAML:-}" && -f "${RESOLVED_YAML:-}" ]] && _manifest_arg=(--manifest "$RESOLVED_YAML")
    _on=""
    [[ "$SHAPE" == site ]] && _on="$(gnode_cli_node_id)"
    if ! _reg_out="$(GNODE_TOPOLOGY_NAMESPACE="$TOPOLOGY_NS" VALKEY_USER=gnode_daemon GNODE_REDIS_AUTH_FILE="$DAEMON_CRED" \
            "$DAEMON_BIN" register-tools --tier service --site "$SITE_ID" --profile "$PROFILE" "${_manifest_arg[@]}" \
            ${PRIMARY_ENV:+--environment "$PRIMARY_ENV"} ${_on:+--on "$_on"} 2>&1)"; then
        log_error "Topology registration of '$SITE_ID' failed:"
        printf '%s\n' "$_reg_out" | tail -n 5 | sed 's/^/    /' >&2
        exit 1
    fi
    log_success "Registered '$SITE_ID' as $SHAPE in {$TOPOLOGY_NS}${_on:+, placed on $_on}"
    # One intent per id across the constellations this node serves: an older one
    # left in another constellation would report drift for an entity that moved.
    while IFS= read -r _c; do
        [[ "$_c" == "$TOPOLOGY_NS" ]] && continue
        if [[ "$(valkey_daemon_cli HDEL "{${_c}}:gnode:registrations" "$SITE_ID" 2>/dev/null)" == 1 ]]; then
            log_info "Removed an older registration intent for '$SITE_ID' from {${_c}}"
        fi
    done < <(gnode_cli_constellations)
    _intent_json=$(printf '{"site":"%s","profile":"%s","shape":"%s","environment":"%s","on":"%s","declared_at":%s,"declared_by":"%s"}' \
        "$SITE_ID" "$PROFILE" "$SHAPE" "${PRIMARY_ENV:-production}" "$_on" "$(date +%s)" "onboard-service.sh@$(gnode_cli_node_id)")
    if [[ "$(valkey_daemon_cli HSET "{${TOPOLOGY_NS}}:gnode:registrations" "$SITE_ID" "$_intent_json" 2>/dev/null)" =~ ^[01]$ ]]; then
        log_success "Registration intent declared in {$TOPOLOGY_NS} (shape=$SHAPE env=${PRIMARY_ENV:-production})"
    else
        log_error "Could not record the registration intent in {$TOPOLOGY_NS}"
        exit 1
    fi
fi

# =============================================================================
# Step 4: Tenant/Owner Group
# =============================================================================

if [[ -n "$OWNER" ]]; then
    log_step "Step 4: Tenant Group Setup"

    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "FCALL GNODE_UPDATE_SERVICE 0 $SITE_ID '{\"owner\":\"$OWNER\"}'"
    else
        # Set owner in metadata (also updates tenant index via Lua)
        valkey_daemon_cli FCALL GNODE_UPDATE_SERVICE 0 "$SITE_ID" "{\"owner\":\"$OWNER\"}" >/dev/null 2>&1 || {
            log_warning "Could not set owner (site may not be provisioned yet)"
            log_info "Owner will be set on next GNODE_PROVISION_SERVICE call"
        }
        log_success "Tenant group: $OWNER (cross-site discovery enabled)"
    fi
else
    log_step "Step 4: Tenant Group (skipped — no --owner)"
fi

# =============================================================================
# Announce: the daemon and COMMS re-read their site discovery now, not at their
# next poll. Best effort; the poll catches a lost announcement.
# =============================================================================

BROADCAST_KEY="{${TOPOLOGY_NS}}:gnode:broadcast:global"
if [[ "$DRY_RUN" == "true" ]]; then
    log_dry "XADD $BROADCAST_KEY type site_registered"
else
    _announce=$(printf '{"site_id":"%s","environment":"%s","constellation":"%s","ts":%s}' \
        "$SITE_ID" "${PRIMARY_ENV:-production}" "$TOPOLOGY_NS" "$(date +%s)")
    _announced=$(valkey_daemon_cli XADD "$BROADCAST_KEY" MAXLEN '~' 1000 '*' \
        type site_registered data "$_announce" 2>&1) || true
    if [[ "$_announced" =~ ^[0-9]+-[0-9]+$ ]]; then
        log_success "Announced on $BROADCAST_KEY"
    else
        log_warning "Not announced (${_announced:-no reply}); the daemon and COMMS see '$SITE_ID' at their next poll, within a minute"
    fi
fi

# =============================================================================
# Step 5: COMMS Channel Setup
# =============================================================================

if [[ -n "$NOTIFY_EMAIL" ]]; then
    log_step "Step 5: COMMS Channel Setup"

    # Brace-literal hash-tag — the canonical key format the COMMS daemon
    # reads (Geodineum-COMMS settings/store.rs, fc062a5). Unbraced keys
    # are invisible to dispatch ("Site not found").
    COMMS_KEY="{${SITE_ID}}:comms:config"
    COMMS_JSON=$(build_comms_settings_json "$SITE_ID" "$NOTIFY_EMAIL")

    if [[ "$DRY_RUN" == "true" ]]; then
        log_dry "SET ${COMMS_KEY} <SiteSettings JSON>"
        log_dry "Email channel: ${NOTIFY_EMAIL} via localhost:25"
    else
        if valkey_daemon_cli SET "$COMMS_KEY" "$COMMS_JSON" >/dev/null 2>&1; then
            log_success "COMMS channel configured: email → ${NOTIFY_EMAIL}"
        else
            log_warning "Could not configure COMMS channel"
            log_info "Configure later via wp-admin → Geodineum → Notification Settings"
        fi
    fi
else
    # Report what IS, not just what this step declined to do. "skipped" alone
    # reads as "this site has no COMMS config", which is a different claim and
    # frequently false — the config is usually set separately (set-comms-
    # recipients.sh, or wp-admin) and this step has no opinion about it.
    log_step "Step 5: COMMS Channel Setup"
    _comms_key="{${SITE_ID}}:comms:config"
    if [[ "$DRY_RUN" != "true" ]] && valkey_daemon_cli EXISTS "$_comms_key" 2>/dev/null | grep -q '^1$'; then
        _rcpts=$(valkey_daemon_cli GET "$_comms_key" 2>/dev/null \
            | python3 -c 'import sys,json;
d=json.load(sys.stdin)
print(",".join(r.get("email","?") for r in d.get("channels",{}).get("email",{}).get("recipients",[])) or "none")' 2>/dev/null || echo "unreadable")
        log_success "Existing config found at ${_comms_key} — left untouched (recipients: ${_rcpts})"
        log_info "Change with: set-comms-recipients.sh ${SITE_ID} <email...> --apply"
    else
        log_info "No config at ${_comms_key} — this site cannot deliver notifications yet"
        log_info "Set one with: set-comms-recipients.sh ${SITE_ID} <email...> --apply"
        log_info "(--notify-email here would also do it, with defaults)"
    fi
fi

# =============================================================================
# Step 5.5: Mail dispatch verification
# =============================================================================
# A written config is a CLAIM; only a dispatched message is PROOF. Every mail
# defect so far reported success at write time and failed at dispatch (the
# smtp_user schema gap; the RFC-5322 from_name parentheses that silently ate
# weeks of example-tenant mail). When an email channel exists, push a real
# dispatchable message through the full pipeline and read the journal verdict.
# NOT type=test: the daemon drops those in production, ACKs them and logs
# nothing, so the probe built to catch silent dispatch failures was itself
# silently dropped and always timed out blaming the daemon.
# Non-production tiers dry-run at the gate, so only production proves the
# whole chain — the report says exactly which claim was proven.
verify_mail_dispatch() {
    local site_id="$1" env="$2"
    command -v journalctl >/dev/null 2>&1 || { log_info "journalctl unavailable — skipping mail verification"; return 0; }
    local probe_id ts stream line
    probe_id="onboard-verify-$(date +%s)-$$"
    ts=$(date -Iseconds)
    stream="{${site_id}}:gnode:comms:${env}"
    if ! valkey_daemon_cli XADD "$stream" '*'         id "$probe_id" type alert timestamp "$ts" site_id "$site_id" environment "$env" priority 3         sender '{"name":"onboard-verify","email":"noreply@localhost"}'         content "{\"subject\":\"Mail verification: ${site_id}\",\"body\":\"Onboarding probe ${probe_id}. If you read this, dispatch works end-to-end.\"}"         metadata "{\"form_type\":\"test\",\"environment\":\"${env}\"}"         dispatch '{"channels":["email"],"status":"pending","attempts":0,"last_attempt":null,"next_retry":null}' >/dev/null 2>&1; then
        log_warning "Mail probe: could not XADD to ${stream}"
        return 0
    fi
    local i
    for i in 1 2 3 4 5 6 7 8 9 10 11 12; do
        sleep 2
        line=$(journalctl -u geodineum-comms --since "2 min ago" --no-pager 2>/dev/null             | grep -F "$probe_id" | grep -E 'dispatched successfully|Failed to send|dispatch failed|dry' | tail -1 || true)
        [[ -n "$line" ]] && break
    done
    if [[ "$line" == *"dispatched successfully"* ]]; then
        log_success "MAIL VERIFIED: probe dispatched through the email channel (env=${env})"
        # COMMS names each mail <comms.<message id>@<sender domain>>: follow this probe's queue id to its status.
        local qid="" relay=""
        for i in 1 2 3 4 5 6 7 8 9 10; do
            qid=$(grep -F "message-id=<comms.${probe_id}@" "${MAIL_LOG:-/var/log/mail.log}" 2>/dev/null | tail -1 \
                | sed -nE 's/.*postfix\/cleanup\[[0-9]+\]: ([0-9A-Za-z]{6,}): message-id=.*/\1/p') || qid=""
            if [[ -n "$qid" ]]; then
                relay=$(grep -E "postfix/[a-z]+\[[0-9]+\]: ${qid}: .*status=" "${MAIL_LOG:-/var/log/mail.log}" 2>/dev/null | tail -1) || relay=""
                [[ -n "$relay" ]] && break
            fi
            sleep 2
        done
        if [[ "$relay" == *status=sent* ]]; then
            log_success "  postfix ${qid}: $(sed -E 's/.*(relay=[^,]*).*(status=sent.*)/\1, \2/' <<<"$relay")"
        elif [[ -n "$relay" ]]; then
            log_warning "  postfix ${qid}: $(sed -E 's/.*(relay=[^,]*).*(status=.*)/\1, \2/' <<<"$relay")"
        elif [[ -n "$qid" ]]; then
            log_info "  postfix queued it as ${qid}; no delivery status within 20 s (mail.log will show it)"
        else
            log_info "  not in "${MAIL_LOG:-/var/log/mail.log}" within 20 s (COMMS may relay to a remote SMTP server)"
        fi
    elif [[ "$line" == *"Failed to send"* || "$line" == *"dispatch failed"* ]]; then
        log_error "MAIL BROKEN — dispatch failed. The journal names the cause:"
        log_error "  ${line#*geodineum-comms*: }"
        log_error "Fix the settings ({${site_id}}:comms:config), then re-run or use set-comms-recipients.sh"
    elif [[ "$line" == *dry* ]]; then
        log_info "Mail probe dry-ran (env=${env} is non-production) — settings consumed, no real send attempted"
    else
        log_warning "Mail probe: no dispatch trace after 24s — is geodineum-comms running? ($(systemctl is-active geodineum-comms 2>/dev/null || echo unknown))"
    fi
}
if [[ "$DRY_RUN" != "true" && "$MAIL_PROBE" == "true" ]] && valkey_daemon_cli EXISTS "{${SITE_ID}}:comms:config" 2>/dev/null | grep -q '^1$'; then
    log_step "Step 5.5: Mail Dispatch Verification"
    verify_mail_dispatch "$SITE_ID" "${PRIMARY_ENV:-production}"
fi

# =============================================================================
# Step 6: Schema Discovery + Publication
# =============================================================================

log_step "Step 6: Schema Discovery"

# Derive component root from --yaml path or component directory
SCHEMAS_DIR=""
if [[ -n "$YAML_PATH" ]]; then
    if [[ -d "$YAML_PATH" ]]; then
        SCHEMAS_DIR="$YAML_PATH/config/schemas"
    elif [[ -f "$YAML_PATH" ]]; then
        SCHEMAS_DIR="$(dirname "$YAML_PATH")/config/schemas"
        # If YAML is at root/gnode_services.yaml, schemas is at root/config/schemas
        if [[ ! -d "$SCHEMAS_DIR" ]]; then
            SCHEMAS_DIR="$(dirname "$(dirname "$YAML_PATH")")/config/schemas"
        fi
    fi
fi

if [[ -d "$SCHEMAS_DIR" ]]; then
    SCHEMA_COUNT=0
    SCHEMA_ERRORS=0

    for schema_file in "$SCHEMAS_DIR"/*.yaml "$SCHEMAS_DIR"/*.yml; do
        [[ -f "$schema_file" ]] || continue

        # Skip meta-files (starting with _)
        fname=$(basename "$schema_file")
        [[ "$fname" == _* ]] && continue

        # Extract contract fields from YAML
        contract_name=$(grep -m1 '^\s*name:' "$schema_file" | sed 's/.*name:\s*//' | tr -d '"' | tr -d "'")
        contract_component=$(grep -m1 '^\s*component:' "$schema_file" | sed 's/.*component:\s*//' | tr -d '"' | tr -d "'")

        if [[ -z "$contract_name" || -z "$contract_component" ]]; then
            log_warning "Skipping $fname — missing name or component field"
            SCHEMA_ERRORS=$((SCHEMA_ERRORS + 1))
            continue
        fi

        # Resolve first environment from ENVIRONMENTS JSON array
        FIRST_ENV=$(echo "$ENVIRONMENTS" | python3 -c "import sys,json; print(json.loads(sys.stdin.read())[0])" 2>/dev/null || echo "production")

        # Convert YAML contract to JSON with placeholder resolution
        schema_json=$(python3 -c "
import sys, json, yaml
with open(sys.argv[1]) as f:
    data = yaml.safe_load(f)
contract = data.get('contract', data)
s = json.dumps(contract)
s = s.replace('{site_id}', sys.argv[2])
s = s.replace('{env}', sys.argv[3])
print(s)
" "$schema_file" "$SITE_ID" "$FIRST_ENV" 2>/dev/null)

        if [[ -z "$schema_json" ]]; then
            log_warning "Failed to parse $fname as YAML"
            SCHEMA_ERRORS=$((SCHEMA_ERRORS + 1))
            continue
        fi

        schema_key="${SITE_ID}:gnode:schema:${contract_component}:${contract_name}"

        if [[ "$DRY_RUN" == "true" ]]; then
            log_dry "SET $schema_key <contract JSON>"
            log_dry "SADD ${SITE_ID}:gnode:schema:_index ${contract_component}:${contract_name}"
        else
            if valkey_daemon_cli SET "$schema_key" "$schema_json" >/dev/null 2>&1; then
                valkey_daemon_cli SADD "${SITE_ID}:gnode:schema:_index" "${contract_component}:${contract_name}" >/dev/null 2>&1
                log_success "Published schema: ${contract_component}:${contract_name}"
                SCHEMA_COUNT=$((SCHEMA_COUNT + 1))
            else
                log_warning "Failed to publish schema: $schema_key"
                SCHEMA_ERRORS=$((SCHEMA_ERRORS + 1))
            fi
        fi
    done

    if [[ $SCHEMA_COUNT -gt 0 ]]; then
        log_success "Published $SCHEMA_COUNT schema contract(s) to ValKey"
    fi
    if [[ $SCHEMA_ERRORS -gt 0 ]]; then
        log_warning "$SCHEMA_ERRORS schema(s) had errors"
    fi
    if [[ $SCHEMA_COUNT -eq 0 && $SCHEMA_ERRORS -eq 0 ]]; then
        log_info "No schema files found in $SCHEMAS_DIR (files starting with _ are skipped)"
    fi
else
    log_info "No config/schemas/ directory found (skipping schema publication)"
    log_info "Components can add config/schemas/*.yaml for auto-discovery"
fi

# =============================================================================
# Summary
# =============================================================================

echo ""
echo -e "${BOLD}Onboarding Complete${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

if [[ "$DRY_RUN" != "true" ]]; then
    echo ""
    echo -e "${BOLD}Check it:${NC}"
    echo "  sudo geodineum status $SITE_ID"
    echo ""
    if [[ -n "$OWNER" ]]; then
        echo "  # List tenant group sites"
        echo "  $VALKEY_CLI FCALL GNODE_TENANT_LIST_SITES 0 $OWNER"
        echo ""
    fi
    if [[ -n "$NOTIFY_EMAIL" ]]; then
        echo "  # Check COMMS configuration"
        echo "  $VALKEY_CLI GET '{${SITE_ID}}:comms:config'"
        echo ""
    fi
    echo "  # The service on the one topology"
    echo "  sudo geodineum status $SITE_ID"
fi
