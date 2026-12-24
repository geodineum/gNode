#!/bin/bash
# geodineum grants — the grant-request approval loop (v0 of the SB-8.92
# lifecycle; CONTRACTS/access-grants.scn.md tier-3).
#
#   geodineum grants request <service> <pattern...> [--reason "…"] [--ttl-hours N]
#   geodineum grants pending
#   geodineum grants approve <request_id> [--patterns "…"]     (master, admin cred)
#   geodineum grants deny    <request_id> [--reason "…"]        (master, admin cred)
#   geodineum grants revoke  <request_id> [--reason "…"]        (master, admin cred)
#   geodineum grants show    <service>
#   geodineum grants sweep                                       (timeout auto-deny)
#
# Requests are DATA on {ns}:gnode:grants:requests; every decision appends to
# the {ns}:gnode:grants:ledger BEFORE any ACL change (ledger-then-apply).
# Approval ADDS ~patterns to gnode_client_<service>. The ledger is the record of what
# a service holds beyond its manifest: every regrant replays the approvals in force
# (cli/grants-ledger.sh), and a revoke takes effect at the service's next regrant. A pattern written %R~<keys> is granted read-only
# (%W~ write-only); a bare pattern is read and write. Notification rides COMMS
# (a working transport): one email per request + per timeout-deny, carrying the approve/deny CLI
# one-liners. v0 ledger entries are unsigned; the provisioner (SB-8.83 3-4)
# takes over signing + auto-grant matching when it lands.

set -euo pipefail

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    cat <<'HLP'
Usage: geodineum grants <subcommand>

  request <service> <pattern...> [--reason "…"] [--ttl-hours N]
  pending
  approve <request_id> [--patterns "…"]     (master, admin cred)
  deny    <request_id> [--reason "…"]       (master, admin cred)
  revoke  <request_id> [--reason "…"]       (master, admin cred; applied at the next regrant)
  show    <service>
  sweep                                     (timeout auto-deny)

The grant-request approval loop: requests are data, every decision is
ledgered BEFORE any ACL change, undecided requests auto-deny after the TTL.
A pattern written %R~<keys> is granted read-only; a bare <keys> read and write.
HLP
    exit 0
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GNODE_SCRIPTS="$(dirname "$SCRIPT_DIR")"
VCLI="$GNODE_SCRIPTS/valkey-cli-secure.sh"

source "$(dirname "${BASH_SOURCE[0]}")/constellation.sh"
NS="$(gnode_cli_constellation)"
REQ_STREAM="{${NS}}:gnode:grants:requests"
LEDGER_STREAM="{${NS}}:gnode:grants:ledger"
DEFAULT_TTL_HOURS="${GEODINEUM_GRANTS_TTL_HOURS:-72}"
CRED_DIR="${GNODE_CREDENTIAL_DIR:-/etc/geodineum/credentials}"
COMMS_ENV="${COMMS_ENV:-/etc/geodineum/components/geodineum-comms/geodineum-comms.env}"
COMMS_SIGNING_KEY="${COMMS_SIGNING_KEY:-/var/lib/geodineum-comms/receipt_signing.key}"

log()  { echo "[grants] $*"; }
die()  { echo "[grants] ERROR: $*" >&2; exit 1; }

source "$(dirname "${BASH_SOURCE[0]}")/grants-ledger.sh"
acl_selector() { grants_acl_selector "$1"; }
access_of() {
    case "$1" in %R~*) echo "read";; %W~*) echo "write";; *) echo "read+write";; esac
}

# Read one variable out of the COMMS environment file. Unreadable (not root,
# not in the group) is not an error — every caller has a fallback.
comms_env() {
    [[ -r "$COMMS_ENV" ]] || return 0
    grep -E "^${1}=" "$COMMS_ENV" 2>/dev/null | tail -1 | cut -d= -f2- | tr -d '"'"'"''
}

# The site whose channels carry a grant notification.
#
# Prefer the OPERATOR channel — the site the bot is bound to — over a public
# website. Approval buttons need a telegram channel, telegram channels need a
# bot token in the site config (bot.rs:33-39, no env fallback), and a token
# sitting on a website's config is readable by that website's own ValKey
# credential. The operator channel is not a website and nothing public reads it.
#
# Falls back to geodineum_com when the operator channel has no config, so a
# fresh install that never set one still notifies somewhere real.
resolve_notify_site() {
    if [[ -n "${GEODINEUM_GRANTS_SITE:-}" ]]; then
        printf '%s' "$GEODINEUM_GRANTS_SITE"; return
    fi
    local ib
    ib="$(comms_env COMMS_INBOUND_SITE)"; ib="${ib:-geodineum}"
    if [[ "$(vk EXISTS "{${ib}}:comms:config" 2>/dev/null | tr -d '[:space:]')" == "1" ]]; then
        printf '%s' "$ib"; return
    fi
    printf '%s' geodineum_com
}

# Daemon-tier for reads/request-writes (every node); admin for ACL mutation.
# The wrapper resolves the daemon TIER from VALKEY_USER (env), loading that
# user's password. Passing `--user` as an ARG appends a second flag while the
# wrapper still loads the DEFAULT user's password → NOAUTH on every call.
vk()       { VALKEY_USER=gnode_daemon "$VCLI" "$@"; }
vk_admin() {
    [[ -f "$CRED_DIR/valkey.password" ]] || die "admin credential absent — approve/deny run on the constellation master only"
    REDISCLI_AUTH="$(cat "$CRED_DIR/valkey.password")" \
        valkey-cli -h "${VALKEY_HOST:-127.0.0.1}" -p "${VALKEY_PORT:-47445}" "$@"
}

# One email through COMMS (proven transport; site routing delivers to the
# site's configured recipients). Sentinel-safe: explicit email channel.
notify() {
    local subject="$1" body="$2"
    local NOTIFY_SITE; NOTIFY_SITE="$(resolve_notify_site)"
    # type=alert, NOT system. COMMS acks and DROPS system messages without
    # dispatching them (Geodineum-COMMS/src/main.rs:566-570), so every grant
    # request since this loop shipped was queued successfully and then silently
    # discarded — the CLI logged "notification queued via COMMS", which was
    # true and useless. An approval loop whose notification never arrives is an
    # approval loop that auto-denies everything after 72h.
    vk XADD "{${NOTIFY_SITE}}:gnode:comms:production" '*' \
        id "grants-$(date +%s)-$RANDOM" \
        type alert \
        timestamp "$(date -Iseconds)" \
        environment production \
        priority 2 \
        content "{\"subject\":$(printf '%s' "$subject" | python3 -c 'import json,sys;print(json.dumps(sys.stdin.read()))'),\"body\":$(printf '%s' "$body" | python3 -c 'import json,sys;print(json.dumps(sys.stdin.read()))')}" \
        dispatch "$(python3 -c '
import json, sys
# NO "channels" key on purpose. Naming channels OVERRIDES the site routing
# (Geodineum-COMMS/src/router/dispatcher.rs:181-185), so asking for telegram
# on a site that has not configured it turns every grant notification into a
# per-channel failure and retry churn. The dispatch block exists here only to
# carry the buttons; where the message goes stays the site operator|s call.
d = {"digest_group": "grants"}
m = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] else ""
if m:
    d["reply_markup"] = json.loads(m)
print(json.dumps(d))' "${NOTIFY_MARKUP:-}")" >/dev/null \
        && log "notification queued via COMMS ({${NOTIFY_SITE}})" \
        || log "WARN: COMMS notification failed (loop still functional via CLI)"
}

# Decision lookup: newest ledger action for a request id, empty if none.
decision_for() {
    local rid="$1"
    vk XRANGE "$LEDGER_STREAM" - + | awk -v want="$rid" '
        /^[0-9]+-[0-9]+$/ { flush() ; delete f; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["req"] == want) last = f["action"] }
        END { flush(); print last }'
}

cmd="${1:-}"; shift || true
case "$cmd" in

request)
    SERVICE="${1:-}"; shift || true
    [[ -n "$SERVICE" ]] || die "usage: grants request <service> <pattern...> [--reason ...] [--ttl-hours N]"
    PATTERNS=(); REASON=""; TTL="$DEFAULT_TTL_HOURS"
    while [[ $# -gt 0 ]]; do case "$1" in
        --reason) REASON="$2"; shift 2;;
        --ttl-hours) TTL="$2"; shift 2;;
        *) PATTERNS+=("$1"); shift;;
    esac; done
    [[ ${#PATTERNS[@]} -gt 0 ]] || die "at least one key pattern required"
    ACCESS=()
    for p in "${PATTERNS[@]}"; do
        acl_selector "$p" >/dev/null || die "not a key pattern: $p"
        ACCESS+=("$p ($(access_of "$p"))")
    done

    # Refuse an identical request that is already pending. Filing used to be
    # unconditional, so a provisioning script run three times left six requests
    # for two actual needs. Nothing broke — they all auto-deny — but an operator
    # facing six near-identical entries has to work out which are the same ask,
    # and that is how a security review becomes a formality.
    _dupe=$("$0" pending 2>/dev/null \
        | grep "^PENDING" \
        | grep -F "svc=${SERVICE}  patterns=[${PATTERNS[*]}]" \
        | head -1 || true)
    if [[ -n "$_dupe" ]]; then
        log "identical request already pending: $(awk '{print $2}' <<< "$_dupe") — not filing a duplicate"
        log "  (use 'grants deny <id>' first if you want to re-file with a different reason)"
        exit 0
    fi

    RID="gr-$(date +%s)-$RANDOM"
    vk XADD "$REQ_STREAM" '*' \
        req "$RID" svc "$SERVICE" patterns "${PATTERNS[*]}" \
        reason "${REASON:-none given}" ttl_hours "$TTL" \
        ts "$(date -Iseconds)" requester "${SUDO_USER:-$(whoami)}@$(hostname)" >/dev/null
    log "request $RID filed: $SERVICE → ${PATTERNS[*]} (auto-deny after ${TTL}h)"
    NOTIFY_MARKUP=$(python3 -c '
import json, sys
rid = sys.argv[1]
print(json.dumps({"inline_keyboard": [[
    {"text": "\u2713 Approve", "callback_data": "grant:approve:" + rid},
    {"text": "\u2717 Deny",    "callback_data": "grant:deny:" + rid},
]]}))' "$RID")
    notify "[geodineum] grant request $RID: $SERVICE" \
"Service '$SERVICE' requests ValKey access:

  patterns: ${ACCESS[*]}
  reason:   ${REASON:-none given}
  filed:    $(date -Iseconds) by ${SUDO_USER:-$(whoami)}@$(hostname)
  timeout:  auto-DENY after ${TTL}h

Decide on the constellation master:
  sudo geodineum grants approve $RID
  sudo geodineum grants deny $RID --reason \"...\"
Inspect first:
  sudo geodineum grants pending"
    ;;

pending)
    vk XRANGE "$REQ_STREAM" - + | awk '
        /^[0-9]+-[0-9]+$/ { flush(); delete f; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["req"] != "") printf "%s  svc=%s  patterns=[%s]  ttl=%sh  filed=%s  reason=%s\n", f["req"], f["svc"], f["patterns"], f["ttl_hours"], f["ts"], f["reason"] }
        END { flush() }' | while IFS= read -r line; do
        rid="${line%% *}"
        d=$("$0" __decision "$rid")
        [[ -z "$d" ]] && echo "PENDING  $line" || echo "$(echo "$d" | tr a-z A-Z)  $line"
    done
    ;;

watch)
    # Consume Telegram approve/deny callbacks and apply them.
    #
    #   geodineum grants watch [--once]
    #
    # MASTER ONLY, because applying a decision needs the ACL admin credential.
    #
    # WHY A BUTTON AND NOT A LINK. A token in a URL is a bearer capability in
    # a medium that forwards, indexes and archives itself — and mail and chat
    # clients FETCH urls to build previews, so a state-changing GET can fire
    # with nobody clicking. A callback carries no capability at all: Telegram
    # reports the pressing user's id and that id is checked here.
    #
    # THE ALLOWLIST IS CHECKED TWICE, DELIBERATELY. The receiver rejects
    # unauthorized users before writing to the inbound stream, but that stream
    # is a ValKey key — anything holding a grant on it could inject an entry
    # that never passed through Telegram at all. Trusting an upstream check
    # you cannot see from here is how a defence becomes decorative.
    ONCE=false
    [[ "${1:-}" == "--once" ]] && ONCE=true
    # Reuse COMMS_ADMIN_IDS — the allowlist that already gates who may talk to
    # the bot at all (Geodineum-COMMS/src/config.rs:285). A SECOND list would
    # drift from it, and two allowlists that disagree is worse than one:
    # whichever is looser becomes the real policy while the other reads as
    # protection.
    #
    # GEODINEUM_GRANT_ADMINS overrides it, for the case where deciding grants
    # should be NARROWER than chatting with the bot. It can only narrow in
    # practice: an id absent from COMMS_ADMIN_IDS never reaches the inbound
    # stream, so listing it here grants nothing.
    ADMINS="${GEODINEUM_GRANT_ADMINS:-${COMMS_ADMIN_IDS:-$(comms_env COMMS_ADMIN_IDS)}}"
    if [[ -z "$ADMINS" ]]; then
        die "No admin allowlist — refusing to apply callbacks.
  Looked at: GEODINEUM_GRANT_ADMINS, COMMS_ADMIN_IDS, and ${COMMS_ENV}
  Defaulting to permissive here would let anyone who can write the inbound
  stream approve their own ACL grant, so this refuses instead."
    fi

    # The inbound stream is NOT under the notifying site. Outbound notification
    # is per-site; inbound is ONE bot bound to ONE site by COMMS_INBOUND_SITE,
    # which defaults to "geodineum", the Geodineum bot's site —
    # so watching the notifying site would block forever on a stream nothing
    # ever writes, and every press would look like it did nothing.
    INBOUND_SITE="${COMMS_INBOUND_SITE:-$(comms_env COMMS_INBOUND_SITE)}"
    INBOUND_SITE="${INBOUND_SITE:-geodineum}"
    STREAM="{${INBOUND_SITE}}:gnode:comms:inbound:production"
    GROUP=grants-watch
    # From 0, not $: a press that lands before this loop starts must still be
    # honoured. Replay is safe — approve/deny refuses a request the ledger has
    # already decided, so a re-read decides nothing twice.
    vk XGROUP CREATE "$STREAM" "$GROUP" 0 MKSTREAM >/dev/null 2>&1 || true
    if [[ "$(vk EXISTS "$STREAM" 2>/dev/null | tr -d '[:space:]')" != "1" ]]; then
        log "WARN: ${STREAM} does not exist yet — no inbound message has ever"
        log "      been written to it. If presses do nothing, COMMS_INBOUND_SITE"
        log "      is not '${INBOUND_SITE}'; check ${COMMS_ENV}."
    fi
    # Clear the inline keyboard on the ORIGINAL message once its decision is
    # applied (or found already-decided). Cleared at APPLY time, not press
    # time: a press from a non-allowlisted id is refused and its buttons must
    # survive. Best-effort — a failed edit never blocks the decision.
    tg_clear_buttons() {
        local chat="$1" mid="$2" tok
        tok="$(comms_env TELEGRAM_BOT_TOKEN)"
        [[ -n "$tok" && -n "$chat" && -n "$mid" ]] || return 0
        curl -sS --max-time 8 "https://api.telegram.org/bot${tok}/editMessageReplyMarkup" \
            -d chat_id="$chat" -d message_id="$mid" \
            -d reply_markup='{"inline_keyboard":[]}' >/dev/null 2>&1 || true
    }

    # Verify an inbound HMAC key is available (fail closed).
    # Uses the exact same domain/key derivation as Geodineum/scripts/watch-decisions.py
    # (`geodineum-comms-inbound-v1`) so forged ValKey stream writes cannot approve grants.
    if ! python3 -I - "$COMMS_ENV" "$COMMS_SIGNING_KEY" <<'PYEOF'
import hashlib, os, sys
env_path, key_file = sys.argv[1], sys.argv[2]
env_map = {}
if env_path and os.path.isfile(env_path):
    try:
        for line in open(env_path, "r", encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, _, v = line.partition("=")
                env_map[k.strip()] = v.strip().strip("'\"")
    except OSError:
        pass
raw = (os.environ.get("COMMS_INBOUND_HMAC_KEY", "") or env_map.get("COMMS_INBOUND_HMAC_KEY", "")).strip().strip("'\"")
if raw:
    sys.exit(0)
if key_file and os.path.isfile(key_file):
    try:
        content = open(key_file, "r", encoding="utf-8").read().strip()
        alg, sep, priv_hex = content.partition(":")
        if sep and alg in ("hybrid-ed25519-mldsa65", "ed25519") and len(bytes.fromhex(priv_hex.strip())) >= 32:
            sys.exit(0)
    except (OSError, ValueError):
        pass
sys.exit(1)
PYEOF
    then
        die "No inbound HMAC key — refusing to apply callbacks without MAC verification.
  Looked at: COMMS_INBOUND_HMAC_KEY, ${COMMS_ENV}, and ${COMMS_SIGNING_KEY}"
    fi

    log "watching ${STREAM} (admins: ${ADMINS}, inbound MAC verified)"
    while :; do
        # One entry at a time: a decision that applies an ACL change should be
        # readable in the log as one line per decision. In --once mode this
        # loop still DRAINS non-grant entries (the bot's whole chat history
        # shares this stream, and the group reads from 0) and stops only after
        # handling one grant callback — "once" means one DECISION, not one
        # stream entry.
        RAW=$(vk XREADGROUP GROUP "$GROUP" "$(hostname)" COUNT 1 BLOCK 5000 STREAMS "$STREAM" '>' 2>/dev/null)
        if [[ -z "$RAW" ]]; then
            if [[ "$ONCE" == "true" ]]; then
                log "inbound stream drained — no grant press waiting"
                break
            fi
            continue
        fi
        # Parse stream entry and verify geodineum-comms-inbound-v1 HMAC (matching watch-decisions.py).
        PARSED=$(python3 -I -c '
import hashlib, hmac, os, re, sys

INBOUND_MAC_DOMAIN = b"geodineum-comms-inbound-v1\n"
INBOUND_MAC_VERSION = "1"
INBOUND_MAC_FIELDS = (
    "type",
    "chat_id",
    "operator_id",
    "operator_name",
    "text",
    "reply_to_msg_id",
    "channel_source",
    "ts",
    "chat_type",
    "is_callback",
    "callback_query_id",
    "callback_message_id",
)

def derive_key(secret_bytes):
    return hashlib.sha256(INBOUND_MAC_DOMAIN + secret_bytes).digest()

def load_key(env_path, key_file):
    env_map = {}
    if env_path and os.path.isfile(env_path):
        try:
            for line in open(env_path, "r", encoding="utf-8"):
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, _, v = line.partition("=")
                    env_map[k.strip()] = v.strip().strip("\x27\"")
        except OSError:
            pass
    raw = (os.environ.get("COMMS_INBOUND_HMAC_KEY", "") or env_map.get("COMMS_INBOUND_HMAC_KEY", "")).strip().strip("\x27\"")
    if raw:
        return derive_key(raw.encode("utf-8"))
    if key_file and os.path.isfile(key_file):
        try:
            content = open(key_file, "r", encoding="utf-8").read().strip()
            alg, sep, priv_hex = content.partition(":")
            if sep and alg in ("hybrid-ed25519-mldsa65", "ed25519"):
                seed = bytes.fromhex(priv_hex.strip())
                if len(seed) >= 32:
                    return derive_key(seed[:32])
        except (OSError, ValueError):
            pass
    return None

def verify_mac(key, stream, fields):
    if not key or fields.get("inbound_mac_v") != INBOUND_MAC_VERSION:
        return False
    provided = fields.get("inbound_mac", "")
    if len(provided) != 64:
        return False
    parts = [b"v=1\n"]
    s_bytes = stream.encode("utf-8")
    parts.append(f"stream={len(s_bytes)}:".encode("ascii") + s_bytes + b"\n")
    for k in INBOUND_MAC_FIELDS:
        v_bytes = fields.get(k, "").encode("utf-8")
        parts.append(f"{k}={len(v_bytes)}:".encode("ascii") + v_bytes + b"\n")
    expected = hmac.new(key, b"".join(parts), hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, provided)

stream, env_path, key_file = sys.argv[1], sys.argv[2], sys.argv[3]
lines = sys.stdin.read().splitlines()
eid = ""
idx = 0
for i, line in enumerate(lines):
    if re.fullmatch(r"[0-9]+-[0-9]+", line):
        eid = line
        idx = i + 1
        break
fields = {}
kv = lines[idx:]
for i in range(0, len(kv) - 1, 2):
    fields[kv[i]] = kv[i + 1]
key = load_key(env_path, key_file)
mac_ok = verify_mac(key, stream, fields)
out = [
    eid,
    "1" if mac_ok else "0",
    fields.get("is_callback", ""),
    fields.get("text", ""),
    fields.get("operator_id", ""),
    fields.get("chat_id", ""),
    fields.get("callback_message_id", ""),
]
print("\x1f".join(x.replace("\x1f", " ").replace("\n", " ") for x in out))
' "$STREAM" "$COMMS_ENV" "$COMMS_SIGNING_KEY" <<< "$RAW")
        IFS=$'\x1f' read -r EID mac_ok is_cb txt op chat cmid <<< "$PARSED"
        HANDLED=false
        if [[ "$is_cb" == "true" && "$txt" == grant:* ]]; then
            action="${txt#grant:}"; action="${action%%:*}"
            rid="${txt##*:}"
            if [[ "$mac_ok" != "1" ]]; then
                log "REFUSED ${action} ${rid}: invalid or missing inbound_mac (unauthenticated stream write)"
                HANDLED=true
            elif [[ ! "$rid" =~ ^[A-Za-z0-9._-]+$ ]]; then
                log "REFUSED ${action}: malformed request id"
                HANDLED=true
            elif [[ ",${ADMINS}," != *",${op},"* ]]; then
                log "REFUSED ${action} ${rid}: operator ${op} is not in the admin allowlist"
                HANDLED=true
            elif [[ "$action" != "approve" && "$action" != "deny" ]]; then
                log "ignored callback with unknown action: ${txt}"
            else
                log "operator ${op} pressed ${action} for ${rid} (MAC verified)"
                if [[ -n "$(decision_for "$rid")" ]]; then
                    log "already decided — clearing stale buttons"
                    tg_clear_buttons "$chat" "$cmid"
                elif "$0" "$action" "$rid" --reason "via Telegram by operator ${op}"; then
                    tg_clear_buttons "$chat" "$cmid"
                else
                    log "WARN: ${action} ${rid} failed"
                fi
                HANDLED=true
            fi
        fi
        [[ -n "$EID" ]] && vk XACK "$STREAM" "$GROUP" "$EID" >/dev/null 2>&1
        [[ "$ONCE" == "true" && "$HANDLED" == "true" ]] && break
    done
    ;;

__decision) decision_for "${1:?}";;

approve|deny)
    ACTION="$cmd"; RID="${1:-}"; shift || true
    [[ -n "$RID" ]] || die "usage: grants $ACTION <request_id>"
    OVERRIDE=""; REASON=""
    while [[ $# -gt 0 ]]; do case "$1" in
        --patterns) OVERRIDE="$2"; shift 2;;
        --reason) REASON="$2"; shift 2;;
        *) shift;;
    esac; done
    ENTRY=$(vk XRANGE "$REQ_STREAM" - + | awk -v want="$RID" '
        /^[0-9]+-[0-9]+$/ { flush(); delete f; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["req"] == want) printf "%s\t%s", f["svc"], f["patterns"] }
        END { flush() }')
    [[ -n "$ENTRY" ]] || die "request $RID not found on $REQ_STREAM"
    SVC="${ENTRY%%$'\t'*}"; REQ_PATTERNS="${ENTRY#*$'\t'}"
    [[ -z "$(decision_for "$RID")" ]] || die "request $RID already decided (ledger)"
    PATTERNS="${OVERRIDE:-$REQ_PATTERNS}"
    ACL_USER="gnode_client_${SVC}"

    GRANT_ARGS=()
    if [[ "$ACTION" == "approve" ]]; then
        read -ra PARR <<< "$PATTERNS"
        for p in "${PARR[@]}"; do
            sel="$(acl_selector "$p")" || die "not a key pattern: $p (nothing decided)"
            GRANT_ARGS+=("$sel")
        done
    fi

    # LEDGER-THEN-APPLY: the decision is recorded before any ACL mutation.
    vk_admin XADD "$LEDGER_STREAM" '*' \
        req "$RID" svc "$SVC" action "$ACTION" patterns "$PATTERNS" \
        decider "operator:${SUDO_USER:-$(whoami)}" reason "${REASON:-—}" \
        ts "$(date -Iseconds)" >/dev/null

    if [[ "$ACTION" == "approve" ]]; then
        vk_admin ACL SETUSER "$ACL_USER" "${GRANT_ARGS[@]}" >/dev/null \
            || die "ACL SETUSER failed (ledger already records the intent — investigate)"
        vk_admin ACL SAVE >/dev/null
        log "APPROVED $RID — added to $ACL_USER: ${GRANT_ARGS[*]}"
    else
        log "DENIED $RID (${REASON:-no reason given})"
    fi
    VERB=$([[ "$ACTION" == "approve" ]] && echo approved || echo denied)
    notify "[geodineum] grant $RID ${VERB}" \
"Request $RID for '$SVC' was ${VERB} by operator:${SUDO_USER:-$(whoami)}.
patterns: $PATTERNS
reason: ${REASON:-—}"
    ;;

show)
    SVC="${1:-}"; [[ -n "$SVC" ]] || die "usage: grants show <service>"
    echo "== ledger decisions for $SVC:"
    vk XRANGE "$LEDGER_STREAM" - + | awk -v want="$SVC" '
        /^[0-9]+-[0-9]+$/ { flush(); delete f; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["svc"] == want) printf "  %s  %s  [%s]  by %s  (%s)\n", f["ts"], f["action"], f["patterns"], f["decider"], f["reason"] }
        END { flush() }'
    echo "== effective ACL (gnode_client_${SVC}):"
    vk_admin ACL GETUSER "gnode_client_${SVC}" 2>/dev/null | sed 's/^/  /' || echo "  (admin credential required — run on the master)"
    ;;

sweep)
    NOW=$(date +%s)
    vk XRANGE "$REQ_STREAM" - + | awk '
        /^[0-9]+-[0-9]+$/ { flush(); delete f; id=$0; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["req"] != "") printf "%s|%s|%s|%s\n", f["req"], f["svc"], f["ttl_hours"], f["ts"] }
        END { flush() }' | while IFS='|' read -r rid svc ttl ts; do
        [[ -n "$(decision_for "$rid")" ]] && continue
        DEADLINE=$(( $(date -d "$ts" +%s 2>/dev/null || echo 0) + ${ttl:-72} * 3600 ))
        if [[ "$NOW" -gt "$DEADLINE" ]]; then
            vk_admin XADD "$LEDGER_STREAM" '*' \
                req "$rid" svc "$svc" action deny patterns "-" \
                decider "timeout" reason "auto-deny after ${ttl:-72}h" \
                ts "$(date -Iseconds)" >/dev/null
            log "auto-DENIED $rid ($svc) — ${ttl:-72}h timeout"
            notify "[geodineum] grant $rid auto-denied (timeout)" \
"Request $rid for '$svc' expired undecided after ${ttl:-72}h and was auto-denied.
Re-file with: geodineum grants request $svc <patterns> --reason ..."
        fi
    done
    log "sweep complete"
    ;;

revoke)
    RID="${1:-}"; shift || true
    [[ -n "$RID" ]] || die "usage: grants revoke <request_id> [--reason ...]"
    REASON=""
    while [[ $# -gt 0 ]]; do case "$1" in --reason) REASON="$2"; shift 2;; *) shift;; esac; done
    [[ "$(decision_for "$RID")" == "approve" ]] || die "request $RID is not an approval in force"
    SVC=$(vk XRANGE "$LEDGER_STREAM" - + | awk -v want="$RID" '
        /^[0-9]+-[0-9]+$/ { flush(); delete f; next }
        { if (prev != "") { f[prev] = $0; prev = "" } else { prev = $0 } }
        function flush() { if (f["req"] == want && f["action"] == "approve") s = f["svc"] }
        END { flush(); print s }')
    [[ -n "$SVC" ]] || die "no approval for $RID in the ledger"
    vk_admin XADD "$LEDGER_STREAM" '*' \
        req "$RID" svc "$SVC" action revoke patterns "-" \
        decider "operator:${SUDO_USER:-$(whoami)}" reason "${REASON:-—}" \
        ts "$(date -Iseconds)" >/dev/null
    log "REVOKED $RID for $SVC in the ledger; the ACL drops it at the next regrant:"
    log "  sudo bash /opt/geodineum/gNode/scripts/onboard-service.sh $SVC --regrant --environment <env> --no-mail-probe"
    ;;

*)
    sed -n '3,13p' "$0" | sed 's/^# \?//'
    exit 1
    ;;
esac
