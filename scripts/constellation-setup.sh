#!/bin/bash
#
# Geodineum Constellation — WireGuard VPN Setup (Chapter 1 Infrastructure)
# ========================================================================
# Sets up a private WireGuard VPN between constellation nodes.
# ValKey binds to the WireGuard IP — never exposed to the public internet.
#
# Architecture:
#   - WireGuard creates a private network (10.66.0.0/24)
#   - Master gets 10.66.0.1, workers get 10.66.0.2+
#   - ValKey binds to 127.0.0.1 + 10.66.0.1 (VPN only)
#   - Only peers with the correct public key can join
#   - Port 47445 never touches the public interface
#   - Fail2ban watches ValKey logs as defense-in-depth
#
# The primitive under `geodineum node add|remove` (the mesh is set up by the first
# node add) and `geodineum constellation status|close`.
#
# Direct invocation:
#   ./constellation-setup.sh --init-master
#   ./constellation-setup.sh --add-peer <name> <public_key> <endpoint>
#   ./constellation-setup.sh --show-config
#   ./constellation-setup.sh --disable
#   ./constellation-setup.sh --status
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GNODE_ROOT="$(dirname "$SCRIPT_DIR")"

# common.sh derives LOG_FILE/STATE_FILE from GNODE_DIR; export it so they
# resolve to THIS install's real path instead of the legacy /opt/gNode
# fallback (which doesn't exist — its failed log write killed init under
# set -e, producing silent no-ops).
export GNODE_DIR="${GNODE_DIR:-$GNODE_ROOT}"

# Source common logging if available, otherwise define inline
if [[ -f "${GNODE_ROOT}/scripts/setup/lib/common.sh" ]]; then
    source "${GNODE_ROOT}/scripts/setup/lib/common.sh"
fi
# Ensure logging functions exist (standalone or fallback)
type log_info    &>/dev/null 2>&1 || log_info()    { echo "[INFO] $1"; }
type log_success &>/dev/null 2>&1 || log_success() { echo "[OK]   $1"; }
type log_warning &>/dev/null 2>&1 || log_warning() { echo "[WARN] $1"; }
type log_error   &>/dev/null 2>&1 || log_error()   { echo "[ERR]  $1" >&2; }
type log_step    &>/dev/null 2>&1 || log_step()    { echo ""; echo "==> $1"; }

BOLD="\033[1m"
NC="\033[0m"

# =============================================================================
# Configuration
# =============================================================================

VALKEY_CONF="${VALKEY_CONF:-/etc/valkey/valkey-gnode.conf}"
VALKEY_SERVICE="${VALKEY_SERVICE:-valkey-gnode}"
VALKEY_PORT="${VALKEY_PORT:-47445}"
VALKEY_LOG="${VALKEY_LOG:-}"

WG_INTERFACE="wg-geodineum"
WG_DIR="/etc/wireguard"
WG_CONF="${WG_DIR}/${WG_INTERFACE}.conf"
WG_PORT="${GEODINEUM_WG_PORT:-51820}"
WG_NETWORK="10.66.0"
WG_MASTER_IP="${WG_NETWORK}.1"

# Resolve the ValKey conf + unit ACTUALLY present. The installer's canonical
# layout is /etc/valkey/valkey.conf under valkey-gnode.service; legacy hosts
# carry valkey-gnode.conf or valkey-server.service. Hard-assuming one layout
# made init's bind step (and its boot-ordering drop-in) silently no-op on
# the others.
if [[ ! -f "$VALKEY_CONF" ]]; then
    for _cand in /etc/valkey/valkey-gnode.conf /etc/valkey/valkey.conf /usr/local/etc/valkey/valkey.conf; do
        if [[ -f "$_cand" ]]; then
            VALKEY_CONF="$_cand"
            break
        fi
    done
fi
# systemctl cat (exit code only) — NOT `list-unit-files | grep -q`: grep -q
# exits at first match, systemctl catches SIGPIPE, and pipefail turns the
# successful match into a failed pipeline (intermittent, match-only flake).
if ! systemctl cat "${VALKEY_SERVICE}.service" &>/dev/null; then
    for _cand in valkey-gnode valkey-server valkey; do
        if systemctl cat "${_cand}.service" &>/dev/null; then
            VALKEY_SERVICE="$_cand"
            break
        fi
    done
fi

VALKEY_DROPIN_DIR="/etc/systemd/system/${VALKEY_SERVICE}.service.d"
VALKEY_DROPIN="${VALKEY_DROPIN_DIR}/wg-ordering.conf"

FAIL2BAN_FILTER_DIR="/etc/fail2ban/filter.d"
FAIL2BAN_JAIL_DIR="/etc/fail2ban/jail.d"

STATE_DIR="/etc/geodineum/components/gnode"
STATE_FILE="${STATE_DIR}/constellation.state"
PEERS_DIR="${STATE_DIR}/peers"

# =============================================================================
# Usage
# =============================================================================

usage() {
    cat << 'EOF'
Usage: constellation-setup.sh <action> [options]

Manages a private WireGuard VPN for secure multi-node ValKey access.
ValKey never binds to the public interface — only localhost + VPN IP.

Typically invoked via: geodineum constellation <action>

Actions:
  --init-master             Initialize this server as constellation master
  --add-peer <name> <pubkey> <endpoint>   endpoint "-" = roaming (admin laptop)
                            Add a worker node to the VPN
  --remove-peer <name>      Remove a worker node
  --show-config             Show WireGuard config for a new worker to use
  --disable                 Tear down VPN, revert ValKey to localhost
  --status                  Show current protection and VPN status

Options:
  --wg-port <port>          WireGuard UDP port (default: 51820)
  --dry-run                 Preview without changes

Setup flow:
  Operators use: sudo geodineum node add <name> <ip:port> [--tier ...]
                 sudo geodineum node remove <name>
  1. Master:  --init-master
  2. Master:  --show-config
  3. Worker:  install WireGuard, use the shown config
  4. Master:  --add-peer worker1 <pubkey> <ip>:<port>

Examples:
  sudo geodineum node add worker1 203.0.113.50:51820 --tier compute
  sudo geodineum node add laptop roaming --pubkey "aB3d...="
  sudo geodineum node remove worker1
  geodineum constellation status
EOF
}

# =============================================================================
# Helpers
# =============================================================================

ensure_wireguard() {
    if ! command -v wg &>/dev/null; then
        log_info "Installing WireGuard tools..."
        apt-get update -qq && apt-get install -y -qq wireguard-tools >/dev/null 2>&1 || {
            log_error "Failed to install wireguard-tools"
            log_error "Install manually: sudo apt install wireguard-tools"
            exit 1
        }
        log_success "WireGuard tools installed"
    fi
}

save_state() {
    mkdir -p "$STATE_DIR" "$PEERS_DIR"
    local key="$1" value="$2"
    if [[ -f "$STATE_FILE" ]]; then
        grep -v "^${key}=" "$STATE_FILE" > "${STATE_FILE}.tmp" 2>/dev/null || true
        mv "${STATE_FILE}.tmp" "$STATE_FILE"
    fi
    echo "${key}=${value}" >> "$STATE_FILE"
    chmod 640 "$STATE_FILE" 2>/dev/null || true
}

read_state() {
    local key="$1"
    [[ -f "$STATE_FILE" ]] && grep "^${key}=" "$STATE_FILE" 2>/dev/null | cut -d= -f2- || echo ""
}

# The lowest free address. Counting peer files reused a live address once a
# peer in the middle had been removed.
next_peer_ip() {
    local used=" " f ip n
    for f in "$PEERS_DIR"/*.conf; do
        [[ -f "$f" ]] || continue
        ip="$(grep -m1 '^vpn_ip=' "$f" | cut -d= -f2)" || true
        used+="${ip##*.} "
    done
    if [[ -f "$STATE_FILE" ]]; then
        while IFS='=' read -r _ ip; do used+="${ip##*.} "; done < <(grep '^peer_' "$STATE_FILE" || true)
    fi
    for n in $(seq 2 254); do
        [[ "$used" == *" $n "* ]] || { echo "${WG_NETWORK}.${n}"; return 0; }
    done
    log_error "No free address left in ${WG_NETWORK}.0/24"
    return 1
}

drop_state() {
    [[ -f "$STATE_FILE" ]] || return 0
    grep -v "^$1=" "$STATE_FILE" > "${STATE_FILE}.tmp" 2>/dev/null || true
    mv "${STATE_FILE}.tmp" "$STATE_FILE"
    chmod 640 "$STATE_FILE" 2>/dev/null || true
}

detect_public_endpoint() {
    if [[ -n "${GEODINEUM_MASTER_ENDPOINT:-}" ]]; then
        echo "${GEODINEUM_MASTER_ENDPOINT}"
        return 0
    fi
    local ip=""
    ip=$(curl -fsS -4 --max-time 5 https://api.ipify.org 2>/dev/null || true)
    if ! [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        ip=$(curl -fsS -4 --max-time 5 https://ifconfig.me 2>/dev/null || true)
    fi
    if ! [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        ip=$(hostname -I 2>/dev/null | awk '{print $1}' || true)
    fi
    if ! [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        log_error "Could not determine a valid IPv4 public endpoint (set GEODINEUM_MASTER_ENDPOINT=<ip:port>)"
        return 1
    fi
    echo "${ip}:${WG_PORT}"
}

# =============================================================================
# ValKey boot ordering — a VPN-bound ValKey must start AFTER WireGuard
# =============================================================================
# valkey.conf hard-binds the VPN IP; at boot the base unit (After=network.target
# only) races wg-quick@. Losing the race fails the bind, and StartLimitBurst=3
# then gives up for good — the whole constellation stays down until a manual
# start. The drop-in turns the race into an ordering. disable_protection
# removes it together with the VPN bind.

ensure_valkey_wg_ordering() {
    if [[ -f "$VALKEY_DROPIN" ]]; then
        log_info "ValKey boot-ordering drop-in already present"
        return 0
    fi
    mkdir -p "$VALKEY_DROPIN_DIR"
    cat > "$VALKEY_DROPIN" << DROPEOF
# Geodineum constellation: ValKey binds the WireGuard VPN IP, so it must
# start after the tunnel interface exists. Managed by constellation-setup.sh.
[Unit]
After=wg-quick@${WG_INTERFACE}.service
Wants=wg-quick@${WG_INTERFACE}.service
StartLimitBurst=5

[Service]
RestartSec=5s
DROPEOF
    chmod 640 "$VALKEY_DROPIN"
    systemctl daemon-reload
    log_success "ValKey ordered after wg-quick@${WG_INTERFACE} (boot drop-in)"
}

remove_valkey_wg_ordering() {
    if [[ -f "$VALKEY_DROPIN" ]]; then
        rm -f "$VALKEY_DROPIN"
        rmdir "$VALKEY_DROPIN_DIR" 2>/dev/null || true
        systemctl daemon-reload
        log_success "ValKey boot-ordering drop-in removed"
    fi
}

# =============================================================================
# Init Master
# =============================================================================

init_master() {
    echo ""
    echo -e "${BOLD}Initializing Constellation Master${NC}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    if [[ -f "$WG_CONF" ]]; then
        log_warning "WireGuard config already exists: ${WG_CONF}"
        log_info "To start fresh: sudo geodineum constellation close"
        return 0
    fi

    ensure_wireguard

    # ── Generate keypair ──
    log_step "Step 1: Generate WireGuard keypair"
    mkdir -p "$WG_DIR"
    chmod 700 "$WG_DIR"

    local privkey pubkey
    privkey=$(wg genkey)
    pubkey=$(echo "$privkey" | wg pubkey)

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would generate keypair"
        echo "  [DRY] Public key: ${pubkey}"
    else
        save_state "master_pubkey" "$pubkey"
        save_state "master_privkey_file" "${WG_DIR}/${WG_INTERFACE}.key"
        echo "$privkey" > "${WG_DIR}/${WG_INTERFACE}.key"
        chmod 600 "${WG_DIR}/${WG_INTERFACE}.key"
        log_success "Keypair generated"
        log_info "Master public key: ${pubkey}"
    fi

    # ── Write WireGuard config ──
    log_step "Step 2: Configure WireGuard interface"

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would create ${WG_CONF}"
        echo "  [DRY] Interface: ${WG_INTERFACE}, IP: ${WG_MASTER_IP}/24, Port: ${WG_PORT}"
    else
        cat > "$WG_CONF" << WGEOF
# Geodineum Constellation — Master Node
# Generated by: the first geodineum node add
# Interface: ${WG_INTERFACE}

[Interface]
Address = ${WG_MASTER_IP}/24
ListenPort = ${WG_PORT}
PrivateKey = ${privkey}

# Save/restore iptables rules for VPN routing
PostUp = iptables -A INPUT -p udp --dport ${WG_PORT} -j ACCEPT
PostDown = iptables -D INPUT -p udp --dport ${WG_PORT} -j ACCEPT

# Peers are added below by: geodineum node add
WGEOF
        chmod 600 "$WG_CONF"
        log_success "Config written: ${WG_CONF}"
    fi

    # ── Start WireGuard ──
    log_step "Step 3: Start WireGuard"

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would enable and start wg-quick@${WG_INTERFACE}"
    else
        systemctl enable "wg-quick@${WG_INTERFACE}" 2>/dev/null || true
        systemctl start "wg-quick@${WG_INTERFACE}" 2>/dev/null && \
            log_success "WireGuard interface ${WG_INTERFACE} is up" || {
                log_error "Failed to start WireGuard"
                log_info "Check: journalctl -u wg-quick@${WG_INTERFACE}"
                return 1
            }
    fi

    # ── Bind ValKey to VPN IP ──
    log_step "Step 4: Bind ValKey to VPN interface"

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would add ${WG_MASTER_IP} to ValKey bind"
        echo "  [DRY] Would order ${VALKEY_SERVICE} after wg-quick@${WG_INTERFACE} (boot drop-in)"
    else
        if [[ -f "$VALKEY_CONF" ]]; then
            local current_bind
            current_bind=$(grep -m1 "^bind " "$VALKEY_CONF" || true)
            save_state "original_bind" "${current_bind:-bind 127.0.0.1 ::1}"

            if echo "$current_bind" | grep -q "$WG_MASTER_IP"; then
                log_info "ValKey already binds to ${WG_MASTER_IP}"
            else
                if [[ -n "$current_bind" ]]; then
                    sed -i "s/^bind .*/bind 127.0.0.1 ${WG_MASTER_IP}/" "$VALKEY_CONF"
                else
                    printf '\nbind 127.0.0.1 %s\n' "$WG_MASTER_IP" >> "$VALKEY_CONF"
                fi
                if ! grep -q "^bind .*${WG_MASTER_IP}" "$VALKEY_CONF"; then
                    log_error "Failed to update bind directive in ${VALKEY_CONF}"
                    return 1
                fi
                systemctl restart "$VALKEY_SERVICE" 2>/dev/null
                log_success "ValKey now binds to: 127.0.0.1 ${WG_MASTER_IP} (VPN only)"
            fi

            # VPN-bound ValKey must wait for the tunnel at boot (nightly
            # restarts roll this race every night without it)
            ensure_valkey_wg_ordering
        else
            log_warning "No ValKey conf found (tried valkey-gnode.conf, valkey.conf) — bind + boot-ordering skipped"
            log_info "Bind 127.0.0.1 ${WG_MASTER_IP} manually and re-run init, or set VALKEY_CONF="
        fi
    fi

    # ── Deploy fail2ban (defense-in-depth) ──
    log_step "Step 5: Fail2ban defense-in-depth"
    deploy_fail2ban

    # ── Firewall: WireGuard handshake on the public iface + ValKey ONLY on
    #    the VPN iface. Without the second rule, ufw's default-deny drops a
    #    peer's TCP connection to ValKey over the tunnel (ICMP still passes,
    #    so the link looks up) — the daemon then FATALs "ValKey unreachable
    #    ... connection timed out". ValKey stays closed on the public iface.
    log_step "Step 6: Firewall"

    if command -v ufw &>/dev/null; then
        if [[ "$DRY_RUN" != "true" ]]; then
            ufw allow "${WG_PORT}/udp" comment "Geodineum: WireGuard constellation" 2>/dev/null
            log_success "Allowed UDP ${WG_PORT} (WireGuard handshake)"
            ufw allow in on "${WG_INTERFACE}" to any port "${VALKEY_PORT}" proto tcp \
                comment "Geodineum: ValKey over VPN only" 2>/dev/null
            log_success "Allowed TCP ${VALKEY_PORT} on ${WG_INTERFACE} (VPN peers reach ValKey)"
            log_info "Port ${VALKEY_PORT} remains closed on the public interface"
        fi
    else
        log_info "No ufw — ensure UDP ${WG_PORT} is open and TCP ${VALKEY_PORT} is allowed on ${WG_INTERFACE}"
    fi

    save_state "enabled" "true"
    save_state "role" "master"
    save_state "wg_port" "$WG_PORT"
    save_state "wg_ip" "$WG_MASTER_IP"

    # ── Summary ──
    local endpoint
    endpoint=$(detect_public_endpoint)

    echo ""
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo -e "${BOLD}Constellation Master Ready${NC}"
    echo ""
    echo "  VPN interface:   ${WG_INTERFACE}"
    echo "  VPN IP:          ${WG_MASTER_IP}/24"
    echo "  Public endpoint: ${endpoint}"
    echo "  Public key:      ${pubkey}"
    echo "  ValKey:          127.0.0.1 + ${WG_MASTER_IP} (port ${VALKEY_PORT})"
    echo "  Internet:        port ${VALKEY_PORT} NOT exposed"
    echo ""
    echo -e "${BOLD}Next:${NC} Add a worker node:"
    echo "  1. On the worker: install WireGuard and generate a keypair"
    echo "     sudo apt install wireguard-tools"
    echo "     wg genkey | tee /tmp/wg-private.key | wg pubkey > /tmp/wg-public.key"
    echo ""
    echo "  2. On this master: add the peer"
    echo "     sudo geodineum node add worker1 <worker_ip>:${WG_PORT} --tier compute"
    echo ""
    echo "  3. Show the config the worker needs:"
    echo "     (it writes the bundle the worker joins with: install.sh --join <bundle>)"
    echo ""
}

# =============================================================================
# Add Peer
# =============================================================================

add_peer() {
    local name="$1"
    local pubkey="$2"
    local endpoint="$3"

    # A roaming peer (an admin laptop) has no stable endpoint: WireGuard learns
    # its address from the first authenticated packet it sends. PersistentKeepalive
    # stays on the line either way — the re-enrollment sed below ends its range on
    # it, so a peer block without it would swallow the next peer's.
    local roaming=false
    case "$endpoint" in
        ""|-|roaming) roaming=true; endpoint="roaming" ;;
    esac

    # Idempotent re-enrollment (SB-8.84): a re-added peer KEEPS its IP, its
    # old [Peer] block is stripped instead of accumulating, and a rotated key
    # evicts the stale runtime peer. Without this, every re-run burned a new
    # VPN IP and left dead blocks with conflicting AllowedIPs in the conf.
    local peer_ip existing_ip="" old_pubkey=""
    if [[ -f "${PEERS_DIR}/${name}.conf" ]]; then
        existing_ip=$(grep '^vpn_ip=' "${PEERS_DIR}/${name}.conf" | cut -d= -f2)
        old_pubkey=$(grep '^pubkey=' "${PEERS_DIR}/${name}.conf" | cut -d= -f2-)
    fi
    [[ -z "$existing_ip" ]] && existing_ip=$(read_state "peer_${name}" 2>/dev/null || true)
    if [[ -n "$existing_ip" ]]; then
        peer_ip="$existing_ip"
        if [[ "$DRY_RUN" != "true" ]]; then
            sed -i "/^# Peer: ${name} (/,/^PersistentKeepalive/d" "$WG_CONF"
            if [[ -n "$old_pubkey" && "$old_pubkey" != "$pubkey" ]]; then
                wg set "$WG_INTERFACE" peer "$old_pubkey" remove 2>/dev/null || true
            fi
        fi
        log_info "Re-enrolling '${name}' — keeping VPN IP ${peer_ip}"
    else
        peer_ip=$(next_peer_ip)
    fi

    echo ""
    echo -e "${BOLD}Adding Peer: ${name}${NC}"
    echo "  Public key: ${pubkey}"
    if [[ "$roaming" == "true" ]]; then
        echo "  Endpoint:   roaming — learned from this peer's first packet"
    else
        echo "  Endpoint:   ${endpoint}"
    fi
    echo "  VPN IP:     ${peer_ip}/32"
    echo ""

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would add peer to ${WG_CONF}"
        return
    fi

    {
        printf '\n# Peer: %s (added %s)\n[Peer]\n' "$name" "$(date -Iseconds)"
        printf 'PublicKey = %s\nAllowedIPs = %s/32\n' "$pubkey" "$peer_ip"
        [[ "$roaming" == "true" ]] || printf 'Endpoint = %s\n' "$endpoint"
        printf 'PersistentKeepalive = 25\n'
    } >> "$WG_CONF"

    cat > "${PEERS_DIR}/${name}.conf" << INFOEOF
name=${name}
pubkey=${pubkey}
endpoint=${endpoint}
vpn_ip=${peer_ip}
added=$(date -Iseconds)
INFOEOF

    # Hot-reload WireGuard (no restart needed)
    local wg_args=(set "$WG_INTERFACE" peer "$pubkey" allowed-ips "${peer_ip}/32")
    [[ "$roaming" == "true" ]] || wg_args+=(endpoint "$endpoint")
    wg_args+=(persistent-keepalive 25)
    wg "${wg_args[@]}" 2>/dev/null \
        && log_success "Peer added and activated (hot-reload)" \
        || { systemctl restart "wg-quick@${WG_INTERFACE}" 2>/dev/null; log_success "Peer added (restarted interface)"; }

    save_state "peer_${name}" "${peer_ip}"

    echo ""
    echo "  Worker '${name}' can now reach ValKey at ${WG_MASTER_IP}:${VALKEY_PORT}"
    echo "  Their bootstrap.env: VALKEY_HOST=\"${WG_MASTER_IP}\""
    echo ""
}

# =============================================================================
# Remove Peer
# =============================================================================

remove_peer() {
    local name="$1"
    local peer_file="${PEERS_DIR}/${name}.conf"
    local safe_name
    safe_name="$(printf '%s' "$name" | tr -c 'a-zA-Z0-9_' '_')"
    local node_user="gnode_node_${safe_name}"
    local op_user="gnode_operator_${safe_name}"
    local gm_user="geomesh_worker_${safe_name}"
    local cred_dir="/etc/geodineum/credentials" admin_pwfile found=false
    admin_pwfile="${cred_dir}/valkey.password"
    [[ -r "$admin_pwfile" ]] || admin_pwfile="${cred_dir}/valkey_admin.password"
    vk_admin() { REDISCLI_AUTH="$(cat "$admin_pwfile")" valkey-cli --no-auth-warning --raw -p "${VALKEY_PORT:-47445}" "$@"; }

    if [[ -f "$peer_file" ]]; then
        found=true
        local pubkey
        pubkey=$(grep "^pubkey=" "$peer_file" | cut -d= -f2-)
        if [[ "$DRY_RUN" == "true" ]]; then
            echo "  [DRY] Would remove WireGuard peer: ${name} (${pubkey})"
        else
            wg set "$WG_INTERFACE" peer "$pubkey" remove 2>/dev/null || true
            sed -i "/^# Peer: ${name} (/,/^PersistentKeepalive/d" "$WG_CONF"
            rm -f "$peer_file"
            log_success "WireGuard peer removed: ${name}"
        fi
    fi
    if [[ -n "$(read_state "peer_${name}")" ]]; then
        found=true
        [[ "$DRY_RUN" == "true" ]] && echo "  [DRY] Would drop peer_${name} from ${STATE_FILE}" || drop_state "peer_${name}"
    fi
    local _u
    for _u in "$node_user" "$op_user" "$gm_user"; do
        if [[ -r "$admin_pwfile" && -n "$(vk_admin ACL GETUSER "$_u" 2>/dev/null)" ]]; then
            found=true
            if [[ "$DRY_RUN" == "true" ]]; then
                echo "  [DRY] Would remove ValKey identity ${_u}"
            elif [[ "$(vk_admin ACL DELUSER "$_u")" == 1 ]]; then
                vk_admin ACL SAVE >/dev/null 2>&1 || log_warning "ACL SAVE failed — the removal holds until ValKey restarts"
                log_success "ValKey identity removed: ${_u}"
            else
                log_error "Could not remove ValKey identity ${_u}"; return 1
            fi
        fi
    done
    if [[ "$found" != true ]]; then
        log_info "No peer, state or identity for '${name}' on this master"
    fi
    return 0
}

# =============================================================================
# Show Config (for worker to use)
# =============================================================================

show_config() {
    local master_pubkey
    master_pubkey=$(read_state "master_pubkey")
    local master_endpoint
    master_endpoint=$(detect_public_endpoint)

    if [[ -z "$master_pubkey" ]]; then
        log_error "The mesh is not set up on this master: sudo geodineum node add sets it up"
        exit 1
    fi

    local peer_ip
    peer_ip=$(next_peer_ip)

    cat << CFGEOF

# ═══════════════════════════════════════════════════════════════
# Geodineum Constellation — Worker Node Config
# ═══════════════════════════════════════════════════════════════
# Save this as /etc/wireguard/wg-geodineum.conf on the worker.
# Replace WORKER_PRIVATE_KEY with the worker's generated private key.
#
# Setup on worker:
#   sudo apt install wireguard-tools
#   wg genkey | sudo tee /etc/wireguard/wg-geodineum.key | wg pubkey
#   # Edit the config below, paste private key
#   sudo systemctl enable --now wg-quick@wg-geodineum
#
# Then on the master:
#   sudo geodineum node add <name> <worker_ip>:${WG_PORT} --pubkey <pubkey>
# ═══════════════════════════════════════════════════════════════

[Interface]
Address = ${peer_ip}/24
ListenPort = ${WG_PORT}
PrivateKey = WORKER_PRIVATE_KEY

[Peer]
# Constellation master
PublicKey = ${master_pubkey}
Endpoint = ${master_endpoint}
AllowedIPs = ${WG_NETWORK}.0/24
PersistentKeepalive = 25

# ═══════════════════════════════════════════════════════════════
# After WireGuard is up, configure gNode on this worker:
#
#   bootstrap.env:
#     VALKEY_HOST="${WG_MASTER_IP}"
#     VALKEY_PORT="${VALKEY_PORT}"
#
#   daemon.env (or systemd override):
#     --node-id worker1
#     --node-type general
#     --redis-host ${WG_MASTER_IP}
# ═══════════════════════════════════════════════════════════════
CFGEOF
}

# =============================================================================
# Deploy fail2ban (defense-in-depth on VPN)
# =============================================================================

deploy_fail2ban() {
    if ! command -v fail2ban-client &>/dev/null; then
        log_warning "fail2ban not installed — skipping (defense-in-depth layer)"
        log_info "Install with: sudo apt install fail2ban"
        return
    fi

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would deploy fail2ban filter + jail"
        return
    fi

    # Resolve actual ValKey logfile from $VALKEY_CONF; use systemd journal backend if absent.
    local resolved_log="${VALKEY_LOG:-}"
    if [[ -z "$resolved_log" && -f "$VALKEY_CONF" ]]; then
        resolved_log="$(awk '/^logfile[[:space:]]+/{gsub(/"/, "", $2); print $2; exit}' "$VALKEY_CONF" 2>/dev/null || true)"
    fi
    [[ -z "$resolved_log" && -f /var/log/valkey/valkey-server.log ]] && resolved_log="/var/log/valkey/valkey-server.log"

    # Deploy filter (inline — no external template dependency)
    cat > "${FAIL2BAN_FILTER_DIR}/valkey-auth.conf" << FILTEREOF
# Fail2ban filter for ValKey authentication failures
# Deployed when the mesh is set up (the first geodineum node add)

[Definition]

failregex = ^\d+:\w\s+\d+\s+\w+\s+\d+\s+\d+:\d+:\d+\.\d+\s+\*\s+User\s+\S+\s+failed\s+authentication.*from\s+<HOST>
            ^\d+:\w\s+\d+\s+\w+\s+\d+\s+\d+:\d+:\d+\.\d+\s+#\s+Client\s+closed\s+connection.*<HOST>

ignoreregex =

datepattern = {^LN-BEG}

journalmatch = _SYSTEMD_UNIT=${VALKEY_SERVICE}.service
FILTEREOF

    # Deploy jail (file logpath when logfile exists, else systemd backend)
    local backend_block
    if [[ -n "$resolved_log" && -f "$resolved_log" ]]; then
        backend_block="logpath  = ${resolved_log}"
    else
        backend_block="backend  = systemd"
    fi
    cat > "${FAIL2BAN_JAIL_DIR}/valkey-auth.conf" << JAILEOF
# Fail2ban jail for ValKey authentication brute-force protection
#
# 3 failed auth attempts → permanent ban (must be manually removed).
# Defense-in-depth: ValKey is only reachable via WireGuard VPN,
# so any auth failure on the VPN is highly suspicious.
#
# Unban: sudo fail2ban-client set valkey-auth unbanip <ip>
# Deployed when the mesh is set up (the first geodineum node add)

[valkey-auth]
enabled  = true
port     = ${VALKEY_PORT}
filter   = valkey-auth
${backend_block}
maxretry = 3
findtime = 600
bantime  = -1
action   = iptables-allports[name=valkey-auth, protocol=tcp]
JAILEOF

    if fail2ban-client reload 2>/dev/null && fail2ban-client status valkey-auth >/dev/null 2>&1; then
        log_success "Fail2ban: ValKey auth jail active (${backend_block})"
    else
        log_warning "Fail2ban: valkey-auth jail failed to activate — check 'sudo fail2ban-client status valkey-auth'"
    fi
}

# =============================================================================
# Disable
# =============================================================================

disable_protection() {
    echo ""
    echo -e "${BOLD}Disabling Constellation Network${NC}"
    echo ""

    if [[ "$DRY_RUN" == "true" ]]; then
        echo "  [DRY] Would stop WireGuard, revert ValKey, remove fail2ban"
        return
    fi

    systemctl stop "wg-quick@${WG_INTERFACE}" 2>/dev/null || true
    systemctl disable "wg-quick@${WG_INTERFACE}" 2>/dev/null || true
    log_success "WireGuard stopped"

    if [[ -f "$VALKEY_CONF" ]]; then
        local orig_bind
        orig_bind="$(read_state original_bind)"
        [[ -z "$orig_bind" ]] && orig_bind="bind 127.0.0.1 ::1"
        sed -i "s|^bind .*|${orig_bind}|" "$VALKEY_CONF"
        systemctl restart "$VALKEY_SERVICE" 2>/dev/null
        log_success "ValKey reverted to localhost-only (${orig_bind})"
    fi

    remove_valkey_wg_ordering

    rm -f "${FAIL2BAN_JAIL_DIR}/valkey-auth.conf" "${FAIL2BAN_FILTER_DIR}/valkey-auth.conf"
    fail2ban-client reload 2>/dev/null || true
    log_success "Fail2ban jail removed"

    if command -v ufw &>/dev/null; then
        ufw delete allow "${WG_PORT}/udp" 2>/dev/null || true
        ufw delete allow in on "${WG_INTERFACE}" to any port "${VALKEY_PORT}" proto tcp 2>/dev/null || true
        log_success "Firewall rules removed"
    fi

    rm -f "$STATE_FILE"
    log_success "Protection disabled"
    echo ""
    log_info "WireGuard config preserved at ${WG_CONF} (delete manually if permanent)"
}

# =============================================================================
# Status
# =============================================================================

show_status() {
    echo ""
    echo -e "${BOLD}Constellation Network Status${NC}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

    if ip link show "$WG_INTERFACE" &>/dev/null; then
        echo "  WireGuard:    UP (${WG_INTERFACE})"
        local wg_ip
        wg_ip=$(ip addr show "$WG_INTERFACE" 2>/dev/null | grep "inet " | awk '{print $2}' || true)
        echo "  VPN IP:       ${wg_ip:-unknown}"

        local peer_count
        peer_count=$(wg show "$WG_INTERFACE" peers 2>/dev/null | wc -l || true)
        echo "  Peers:        ${peer_count}"
        if [[ $peer_count -gt 0 ]]; then
            wg show "$WG_INTERFACE" 2>/dev/null | grep -A3 "^peer:" | while IFS= read -r line; do
                echo "    ${line}"
            done || true
        fi
    else
        echo "  WireGuard:    DOWN"
    fi

    local current_bind
    current_bind=$(grep -m1 "^bind " "$VALKEY_CONF" 2>/dev/null || echo "(unreadable without sudo)")
    echo "  ValKey bind:  ${current_bind:-unknown}"
    local listening_lines listening
    listening_lines=$(ss -tlnp 2>/dev/null | grep ":${VALKEY_PORT} " | awk '{print $4}' || true)
    listening=$(printf '%s\n' "$listening_lines" | tr '\n' ' ' | sed 's/[[:space:]]*$//')
    echo "  Listening:    ${listening:-not running}"

    if [[ -z "$listening_lines" ]]; then
        echo "  Public:       N/A (ValKey not listening locally)"
    else
        local exposed=() addr
        while IFS= read -r addr; do
            [[ -z "$addr" ]] && continue
            if ! [[ "$addr" =~ ^(127\.0\.0\.1|\[::1\]|::1|${WG_NETWORK}\.[0-9]+):${VALKEY_PORT}$ ]]; then
                exposed+=("$addr")
            fi
        done <<< "$listening_lines"
        if [[ ${#exposed[@]} -gt 0 ]]; then
            echo -e "  \033[31mWARNING: ValKey is exposed on non-private listener(s): ${exposed[*]}\033[0m"
        else
            echo "  Public:       NOT EXPOSED (private VPN/loopback only)"
        fi
    fi

    if command -v fail2ban-client &>/dev/null; then
        local jail_status
        jail_status=$(fail2ban-client status valkey-auth 2>/dev/null | grep "Currently banned" || echo "not active")
        echo "  Fail2ban:     ${jail_status}"
    else
        echo "  Fail2ban:     not installed"
    fi

    if [[ -d "$PEERS_DIR" ]]; then
        local peers
        peers=$(find "$PEERS_DIR" -name "*.conf" 2>/dev/null)
        if [[ -n "$peers" ]]; then
            echo ""
            echo "  Peers:"
            while IFS= read -r pf; do
                local pname pvpn
                pname=$(grep "^name=" "$pf" | cut -d= -f2)
                pvpn=$(grep "^vpn_ip=" "$pf" | cut -d= -f2)
                echo "    ${pname}: ${pvpn}"
            done <<< "$peers"
        fi
    fi

    echo ""
}

# =============================================================================
# Expand — one-shot worker enrollment
# =============================================================================
# Mints a worker keypair, registers the peer (reusing add_peer), and emits a
# single base64 bundle containing the worker's WireGuard config + the master's
# ValKey credentials. Collapses add-peer + show-config + credential copy into
# one master command; the worker pastes the bundle into its installer.
expand_node() {
    local name="$1"
    local endpoint="$2"
    if [[ -z "$name" || -z "$endpoint" ]]; then
        log_error "Usage: --expand <name> <worker_ip:port>"
        exit 1
    fi
    if [[ -z "$(read_state master_pubkey)" ]]; then
        log_error "The mesh is not set up on this master: sudo geodineum node add sets it up"
        exit 1
    fi

    local master_pub master_ep
    master_pub="$(read_state master_pubkey)"
    master_ep="$(detect_public_endpoint)" || return 1

    local cred_dir="/etc/geodineum/credentials"
    # Never distribute the master's shared valkey_daemon.password to joined nodes:
    # gnode_daemon holds FUNCTION LOAD rights on the master's ValKey.
    # Only include valkey_replica.password when explicitly enrolling a replica node
    # (gnode_replica holds +psync/+replconf which can pull a full RDB snapshot).
    local daemon_pw="" replica_pw=""
    if [[ "$NODE_TIER" == "replica" && -r "${cred_dir}/valkey_replica.password" ]]; then
        replica_pw="$(cat "${cred_dir}/valkey_replica.password")"
    fi

    # Per-node ValKey identity (mandatory). Validate & mint BEFORE adding the WireGuard
    # peer so an ACL failure never leaves an orphaned live WG peer or IP allocation.
    local safe_name
    safe_name="$(printf '%s' "$name" | tr -c 'a-zA-Z0-9_' '_')"
    local node_user="gnode_node_${safe_name}"
    local node_pw="" acl_rule_file="/etc/geodineum/components/gnode-daemon/acl-daemon-tier.rule"
    local admin_pwfile="${cred_dir}/valkey.password"
    [[ -r "$admin_pwfile" ]] || admin_pwfile="${cred_dir}/valkey_admin.password"

    local node_tier=""
    # shellcheck source=acl-tiers.sh
    source "${SCRIPT_DIR}/acl-tiers.sh"
    if [[ "$NODE_TIER" == "admin" ]]; then
        node_user="gnode_operator_${safe_name}"
        node_tier="$(acl_operator_tier)"
    else
        [[ -r "$acl_rule_file" ]] && node_tier="$(acl_node_tier "$acl_rule_file")"
    fi
    if [[ -z "$node_tier" || ! -r "$admin_pwfile" ]]; then
        log_error "Cannot enroll '${name}': ACL tier rule or admin credential unreadable."
        log_error "  rule: ${acl_rule_file}"
        log_error "  Refusing to emit a bundle with the shared gnode_daemon password."
        return 1
    fi

    node_pw="$(head -c 32 /dev/urandom | base64 | tr -d '/+=' | head -c 32)"
    # Unquoted on purpose: the tier is whitespace-separated ACL tokens
    # that must arrive as separate arguments.
    # valkey-cli exits 0 on server errors, so match the reply, not $?.
    # '#<sha256>' rather than '>plaintext': the plaintext would sit in valkey-cli's
    # argv, readable by any local user in /proc/<pid>/cmdline. printf is a builtin,
    # so the password reaches sha256sum on stdin only.
    set -f
    # shellcheck disable=SC2086
    _acl_out="$(REDISCLI_AUTH="$(cat "$admin_pwfile")" valkey-cli -p "${VALKEY_PORT:-47445}" \
        ACL SETUSER "$node_user" resetpass "#$(printf '%s' "$node_pw" | sha256sum | cut -d' ' -f1)" $node_tier 2>&1)"
    set +f
    if [[ "$_acl_out" == "OK" ]]; then
        REDISCLI_AUTH="$(cat "$admin_pwfile")" valkey-cli -p "${VALKEY_PORT:-47445}" ACL SAVE >/dev/null 2>&1 || true
        log_success "Minted per-node ValKey identity: ${node_user}"
    else
        log_error "Cannot enroll '${name}': failed to mint ${node_user} (server said: ${_acl_out})."
        log_error "  Refusing to fall back to the shared gnode_daemon credential."
        return 1
    fi

    # Mint the worker keypair on the master; the private key travels in the bundle.
    local worker_priv worker_pub
    worker_priv="$(wg genkey)"
    worker_pub="$(printf '%s' "$worker_priv" | wg pubkey)"

    # Register the peer (assigns VPN IP, appends to wg conf, hot-reloads).
    add_peer "$name" "$worker_pub" "$endpoint"
    local peer_ip; peer_ip="$(read_state "peer_${name}")"
    [[ -z "$peer_ip" ]] && peer_ip="$(next_peer_ip)"

    # What the node needs to know to serve the same constellations as this master.
    local constellations
    constellations="$(source "${SCRIPT_DIR}/cli/constellation.sh"; gnode_cli_constellations | paste -sd, -)"

    local bundle
    bundle="$(cat <<BUNDLE
===GEODINEUM-CONSTELLATION-BUNDLE-V2===
name=${name}
vpn_ip=${peer_ip}
master_ip=${WG_MASTER_IP}
constellations=${constellations}
tier=${NODE_TIER}
---WIREGUARD---
[Interface]
Address = ${peer_ip}/24
PrivateKey = ${worker_priv}

[Peer]
PublicKey = ${master_pub}
Endpoint = ${master_ep}
AllowedIPs = ${WG_NETWORK}.0/24
PersistentKeepalive = 25
---VALKEY_DAEMON_PASSWORD---
${daemon_pw}
---VALKEY_REPLICA_PASSWORD---
${replica_pw}
---VALKEY_NODE_USER---
${node_user}
---VALKEY_NODE_PASSWORD---
${node_pw}
===END===
BUNDLE
)"
    local b64; b64="$(printf '%s' "$bundle" | base64 -w0)"

    if [[ "$PRINT_BUNDLE" == "true" ]]; then
        echo "$b64"
        return 0
    fi
    # The bundle holds the node's private key and credentials: a file only its
    # operator can read, never the terminal.
    local owner="${SUDO_USER:-root}" home
    home="$(getent passwd "$owner" | cut -d: -f6)"
    local out="${home:-/root}/${name}.geodineum-bundle"
    ( umask 077; printf '%s\n' "$b64" > "$out" )
    chown "$owner" "$out" 2>/dev/null || true
    chmod 600 "$out"

    echo ""
    echo -e "${BOLD}Node '${name}' enrolled: VPN ${peer_ip}, constellations ${constellations}${NODE_TIER:+, tier ${NODE_TIER}}${NC}"
    echo "  Bundle: ${out} (0600 — the node's private key and credentials; delete it once the node has joined)"
    echo ""
    if [[ "$endpoint" == "roaming" || "$endpoint" == "-" ]]; then
        echo "  on ${name} (pull from master over NAT):  scp ${owner}@${master_ep%:*}:${out} ~/${name}.geodineum-bundle"
    else
        echo "  on $(hostname -s):  scp ${out} <user>@${endpoint%:*}:"
    fi
    local branch
    branch="$(git -C "${GEODINEUM_ROOT:-/opt/geodineum}/Geodineum" rev-parse --abbrev-ref HEAD 2>/dev/null || echo main)"
    echo "  on ${name}:  git clone -b ${branch} https://github.com/geodineum/Geodineum.git && cd Geodineum"
    echo "  on ${name}:  sudo ./install.sh --join ~/${name}.geodineum-bundle${NODE_TIER:+ --yes}"
    echo ""
}

# =============================================================================
# Main
# =============================================================================

ACTION=""
NODE_TIER=""
PRINT_BUNDLE=false
PEER_NAME=""
PEER_PUBKEY=""
PEER_ENDPOINT=""
DRY_RUN=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --init-master)  ACTION="init"; shift ;;
        --add-peer)     ACTION="add-peer"; PEER_NAME="$2"; PEER_PUBKEY="$3"; PEER_ENDPOINT="$4"; shift 4 ;;
        --expand)       ACTION="expand"; PEER_NAME="${2:-}"; PEER_ENDPOINT="${3:-}"; shift $(( $# > 3 ? 3 : $# )) ;;
        --tier)         NODE_TIER="$2"; shift 2 ;;
        --print)        PRINT_BUNDLE=true; shift ;;
        --remove-peer)  ACTION="remove-peer"; PEER_NAME="$2"; shift 2 ;;
        --show-config)  ACTION="show-config"; shift ;;
        --disable)      ACTION="disable"; shift ;;
        --status)       ACTION="status"; shift ;;
        --wg-port)      WG_PORT="$2"; shift 2 ;;
        --dry-run)      DRY_RUN=true; shift ;;
        --help|-h)      usage; exit 0 ;;
        *)              log_error "Unknown option: $1"; usage; exit 1 ;;
    esac
done

case "$ACTION" in
    init)
        [[ $EUID -ne 0 ]] && { log_error "Requires root"; exit 1; }
        init_master
        ;;
    add-peer)
        [[ $EUID -ne 0 ]] && { log_error "Requires root"; exit 1; }
        [[ -z "$PEER_NAME" || -z "$PEER_PUBKEY" || -z "$PEER_ENDPOINT" ]] && {
            log_error "Usage: --add-peer <name> <public_key> <endpoint_ip:port>"
            exit 1
        }
        add_peer "$PEER_NAME" "$PEER_PUBKEY" "$PEER_ENDPOINT"
        ;;
    expand)
        [[ $EUID -ne 0 ]] && { log_error "Requires root"; exit 1; }
        expand_node "$PEER_NAME" "$PEER_ENDPOINT"
        ;;
    remove-peer)
        [[ $EUID -ne 0 ]] && { log_error "Requires root"; exit 1; }
        remove_peer "$PEER_NAME"
        ;;
    show-config)
        show_config
        ;;
    disable)
        [[ $EUID -ne 0 ]] && { log_error "Requires root"; exit 1; }
        disable_protection
        ;;
    status)
        show_status
        ;;
    "")
        usage
        exit 0
        ;;
esac
