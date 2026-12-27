#!/usr/bin/env bash
# Tests hyperflux/scripts/packet-firewall.sh with real rules, in a network of its
# own: sudo unshare --net --mount bash scripts/tests/packet-firewall.test.sh
# firewalld is not covered; it would change the host.
set -euo pipefail

[[ "$(id -u)" == 0 && "$(readlink /proc/self/ns/net)" != "$(readlink /proc/1/ns/net)" ]] ||
  { echo "run me with: sudo unshare --net --mount bash $0" >&2; exit 1; }
# Named namespaces live in /run/netns; keep ours off the host.
mount -t tmpfs tmpfs /run

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
note() { echo "note: $*"; }
die() { echo "die: $*"; exit 1; }
run_root() { "$@"; }
firewall-cmd() { return 1; }
# shellcheck source=hyperflux/scripts/packet-firewall.sh
source "${here}/../../hyperflux/scripts/packet-firewall.sh"

failed=0
check() { # DESCRIPTION COMMAND...
  if "${@:2}"; then echo "ok   $1"; else echo "FAIL $1"; failed=1; fi
}
probe() { (hf_packet_require_open_firewall guest0 10.77.0.254/24 10.77.0.1 34100); }
blocked() { local out; out="$(probe)" && return 1; [[ "${out}" == *"blocks connections from guests"* ]]; }
rules() { nft list chain ip filter INPUT | grep -c "hyperflux-packet" || true; }
no_rules() { [[ "$(rules)" == 0 ]]; }
one_rule() { [[ "$(rules)" == 1 ]]; }
guest_is_back() { ip link show guest0 >/dev/null && [[ "$(ip netns list)" != *hf-pkt* ]]; }

ip link set lo up
ip link add host0 type veth peer name guest0
ip addr add 10.77.0.1/24 dev host0
ip link set host0 up

check "without a firewall, guests get through" probe
check "the guest interface is back" guest_is_back
nft add table ip filter
nft add chain ip filter INPUT '{ type filter hook input priority 0; policy drop; }'
check "a firewall that drops is noticed" blocked
check "the guest interface is back after that" guest_is_back
hf_packet_open_firewall host0 10.77.0.0/24 10.77.0.1 34100
check "there is one rule" one_rule
check "with it, guests get through" probe
hf_packet_close_firewall
check "the rule is gone" no_rules
check "and guests are blocked again" blocked
HF_PACKET_SKIP_FIREWALL=1 hf_packet_open_firewall host0 10.77.0.0/24 10.77.0.1 34100
check "HF_PACKET_SKIP_FIREWALL adds no rule" no_rules
# firewalld judges a packet again in a table of its own, after `ip filter`.
nft add table inet other
nft add chain inet other input '{ type filter hook input priority 10; }'
nft add rule inet other input tcp dport 34100 reject with icmpx admin-prohibited
hf_packet_open_firewall host0 10.77.0.0/24 10.77.0.1 34100
check "a second firewall that rejects is noticed" blocked
hf_packet_close_firewall
exit "${failed}"
