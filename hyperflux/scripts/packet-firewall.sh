#!/usr/bin/env bash

# Lets guests reach a TCP port of this host while a networking script runs.
# The caller must provide note(), die(), and run_root().
#
# There are two places to open, because Linux asks each firewall separately:
# - firewalld has a table of its own. An accept rule elsewhere does not help.
# - ufw, Docker and plain iptables use the `ip filter INPUT` chain.

FIREWALLD_ZONE=""
FIREWALLD_RULE=""
NFT_RULE_COMMENT=""

# hf_packet_open_firewall INTERFACE GUEST_NETWORK HOST_IP PORT
hf_packet_open_firewall() {
  local iface="$1" guests="$2" host_ip="$3" port="$4"
  if [[ "${HF_PACKET_SKIP_FIREWALL:-0}" == "1" ]]; then
    note "leaving the firewall alone (HF_PACKET_SKIP_FIREWALL=1)"
    return 0
  fi

  if command -v firewall-cmd >/dev/null && run_root firewall-cmd --state >/dev/null 2>&1; then
    FIREWALLD_ZONE="$(run_root firewall-cmd --get-zone-of-interface="${iface}" 2>/dev/null)" ||
      FIREWALLD_ZONE="$(run_root firewall-cmd --get-default-zone)"
    FIREWALLD_RULE="rule family=ipv4 source address=${guests} destination address=${host_ip} port port=${port} protocol=tcp accept"
    if run_root firewall-cmd --zone="${FIREWALLD_ZONE}" --query-rich-rule="${FIREWALLD_RULE}" >/dev/null 2>&1; then
      FIREWALLD_RULE="" # not ours to remove
    elif run_root firewall-cmd --zone="${FIREWALLD_ZONE}" --add-rich-rule="${FIREWALLD_RULE}" >/dev/null 2>&1; then
      note "firewalld: ${guests} may connect to ${host_ip}:${port} until this script ends"
    else
      FIREWALLD_RULE=""
      note "firewalld did not accept a temporary rule; it may block the guests"
    fi
  fi

  if command -v nft >/dev/null && run_root nft list chain ip filter INPUT >/dev/null 2>&1; then
    NFT_RULE_COMMENT="hyperflux-packet-$$"
    if run_root nft insert rule ip filter INPUT iifname "${iface}" ip saddr "${guests}" \
      ip daddr "${host_ip}" tcp dport "${port}" counter accept \
      comment "${NFT_RULE_COMMENT}" >/dev/null 2>&1; then
      note "nftables: ${guests} may connect to ${host_ip}:${port} until this script ends"
    else
      NFT_RULE_COMMENT=""
      note "nftables did not accept a temporary rule; it may block the guests"
    fi
  fi
}

hf_packet_close_firewall() {
  if [[ -n "${FIREWALLD_RULE}" ]]; then
    run_root firewall-cmd --zone="${FIREWALLD_ZONE}" --remove-rich-rule="${FIREWALLD_RULE}" >/dev/null 2>&1 || true
    FIREWALLD_RULE=""
  fi
  if [[ -n "${NFT_RULE_COMMENT}" ]]; then
    local handle
    while read -r handle; do
      run_root nft delete rule ip filter INPUT handle "${handle}" >/dev/null 2>&1 || true
    done < <(
      run_root nft -a list chain ip filter INPUT 2>/dev/null |
        awk -v comment="${NFT_RULE_COMMENT}" 'index($0, comment) { print $NF }'
    )
    NFT_RULE_COMMENT=""
  fi
}

# hf_packet_require_open_firewall GUEST_INTERFACE GUEST_ADDRESS/BITS HOST_IP PORT
#
# Connects as a guest would, from the guest's end of a veth pair. Without this, a
# blocked connection only shows as a timeout minutes later. Nothing listens on
# the port yet, so "connection refused" is the good answer.
hf_packet_require_open_firewall() {
  local iface="$1" guest_cidr="$2" host_ip="$3" port="$4" netns="hf-pkt-probe" answer
  run_root ip netns del "${netns}" 2>/dev/null || true
  run_root ip netns add "${netns}"
  run_root ip link set "${iface}" netns "${netns}"
  run_root ip -n "${netns}" addr add "${guest_cidr}" dev "${iface}"
  run_root ip -n "${netns}" link set "${iface}" up
  answer="$(run_root ip netns exec "${netns}" env LC_ALL=C timeout 5 \
    bash -c "exec 3<>/dev/tcp/${host_ip}/${port}" 2>&1)" && answer="Connection accepted"
  # Deleting the namespace would delete the interface with it.
  run_root ip -n "${netns}" addr flush dev "${iface}"
  run_root ip -n "${netns}" link set "${iface}" netns $$
  run_root ip netns del "${netns}"
  case "${answer}" in
    *"Connection refused"* | "Connection accepted") ;;
    *)
      die "a firewall on this host blocks connections from guests such as ${guest_cidr%/*} to ${host_ip}:${port}. \
Allow them in it and run this again. \`sudo nft list ruleset\` shows the rules."
      ;;
  esac
}
