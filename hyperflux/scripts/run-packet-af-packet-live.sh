#!/usr/bin/env bash
set -euo pipefail

# Runs the ignored Packet live test against DPDK's AF_PACKET PMD.
#
# Topology:
#   Linux TCP stack:  hf-pkt-host 10.77.0.1/24
#   DPDK AF_PACKET:   hf-pkt-dpdk no IP address
#
# Packets emitted by Linux on hf-pkt-host arrive on hf-pkt-dpdk, where Fluxion's
# AF_PACKET backend can receive them. Packets transmitted by Fluxion on
# hf-pkt-dpdk arrive back at Linux through hf-pkt-host.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DPDK_BUILD_SCRIPT="${ROOT_DIR}/scripts/build-dpdk.sh"
HOST_IFACE="${HF_PACKET_HOST_IFACE:-hf-pkt-host}"
DPDK_IFACE="${HF_PACKET_DPDK_IFACE:-hf-pkt-dpdk}"
HOST_CIDR="${HF_PACKET_HOST_CIDR:-10.77.0.1/24}"
HOST_IP="${HOST_CIDR%%/*}"
PACKET_NET_CIDR="${HF_PACKET_NET_CIDR:-10.77.0.0/24}"
DPDK_MTU="${HF_PACKET_DPDK_MTU:-1500}"
NFT_RULE_COMMENT=""

usage() {
  cat >&2 <<EOF
Usage: $(basename "$0")

Runs the ignored Packet live test against DPDK's AF_PACKET PMD.

Environment:
  HF_PACKET_HOST_IFACE       Linux-side veth name (default: hf-pkt-host)
  HF_PACKET_DPDK_IFACE       DPDK-side veth name (default: hf-pkt-dpdk)
  HF_PACKET_HOST_CIDR        Host CIDR; must be 10.77.0.1/<prefix> for current guest fixtures
  HF_PACKET_ALLOWED_CORES    Optional Fluxion --allowed-cores value
  HF_PACKET_CONTROL_CORE     Optional Fluxion --control-core value
  HF_PACKET_DATAPLANE_CORE   Optional Fluxion --dataplane-core value
  HF_PACKET_NET_CORE         Optional Fluxion --net-core value
  HF_PACKET_DPDK_MTU         Optional Fluxion --dpdk-mtu/veth MTU value (default: 1500)
  HF_PACKET_VM_MTU           Optional Packet VM requested MTU (default: 1500)
  HF_PACKET_VM_JUMBO_FRAME   Optional Packet VM jumbo policy: auto|enabled|disabled
  HF_PACKET_NET_CIDR         Guest subnet for temporary firewall allow rule (default: 10.77.0.0/24)
  HF_PACKET_SKIP_FIREWALL    Set to 1 to skip installing a temporary nftables input allow rule
EOF
}

note() {
  echo "[packet-live] $*" >&2
}

die() {
  echo "[packet-live] error: $*" >&2
  exit 1
}

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo "$@"
  fi
}

cleanup() {
  cleanup_firewall
  run_root ip link del "${HOST_IFACE}" >/dev/null 2>&1 || true
}

require_cmd() {
  command -v "$1" >/dev/null || die "$1 is required"
}

resolve_dpdk_pkg_config_path() {
  if ! "${DPDK_BUILD_SCRIPT}" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path
}

cleanup_firewall() {
  if [[ -z "${NFT_RULE_COMMENT}" ]] || ! command -v nft >/dev/null; then
    return
  fi

  while read -r handle; do
    [[ -n "${handle}" ]] || continue
    run_root nft delete rule ip filter INPUT handle "${handle}" >/dev/null 2>&1 || true
  done < <(
    run_root nft -a list chain ip filter INPUT 2>/dev/null \
      | awk -v comment="${NFT_RULE_COMMENT}" '
          index($0, comment) {
            for (i = 1; i <= NF; i++) {
              if ($i == "handle") {
                print $(i + 1)
              }
            }
          }
        '
  )
  NFT_RULE_COMMENT=""
}

install_firewall_allow() {
  if [[ "${HF_PACKET_SKIP_FIREWALL:-0}" == "1" ]]; then
    note "skipping temporary firewall allow rule"
    return
  fi
  if ! command -v nft >/dev/null; then
    note "nft not found; continuing without temporary firewall allow rule"
    return
  fi
  if ! run_root nft list chain ip filter INPUT >/dev/null 2>&1; then
    return
  fi

  NFT_RULE_COMMENT="hyperflux-packet-live-$$"
  if run_root nft insert rule ip filter INPUT \
    iifname "${HOST_IFACE}" \
    ip saddr "${PACKET_NET_CIDR}" \
    ip daddr "${HOST_IP}" \
    tcp dport 34001 \
    counter accept \
    comment "${NFT_RULE_COMMENT}" >/dev/null 2>&1; then
    note "installed temporary nftables allow rule for ${PACKET_NET_CIDR} -> ${HOST_IP}:34001/tcp on ${HOST_IFACE}"
  else
    NFT_RULE_COMMENT=""
    note "could not install temporary nftables allow rule; host firewall may block guest-to-host TCP"
  fi
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi
if [[ "$#" -ne 0 ]]; then
  usage
  exit 2
fi

require_cmd ip
require_cmd cargo
require_cmd find
require_cmd sort
require_cmd awk
require_cmd pkg-config

if [[ ! "${HOST_CIDR}" =~ ^10\.77\.0\.1/ ]]; then
  die "HF_PACKET_HOST_CIDR=${HOST_CIDR} is unsupported; guest fixtures currently target host IP 10.77.0.1"
fi

if [[ ! -e /dev/kvm ]]; then
  die "/dev/kvm is missing; Packet live validation needs KVM"
fi

if [[ "${EUID}" -ne 0 ]]; then
  require_cmd sudo
  if ! sudo -n ip link show >/dev/null 2>&1 || ! sudo -n env true >/dev/null 2>&1; then
    sudo -v || die "sudo is required for veth setup and AF_PACKET access"
  fi
elif [[ -n "${SUDO_USER:-}" ]]; then
  note "running the whole script as root; Cargo artifacts may become root-owned. Prefer running this script as a normal user."
fi

PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH

trap cleanup EXIT
cleanup
if run_root ip link show "${DPDK_IFACE}" >/dev/null 2>&1; then
  die "interface ${DPDK_IFACE} already exists after deleting ${HOST_IFACE}; choose another HF_PACKET_DPDK_IFACE"
fi

note "creating veth pair ${HOST_IFACE}<->${DPDK_IFACE} with ${HOST_CIDR}"
run_root ip link add "${HOST_IFACE}" type veth peer name "${DPDK_IFACE}"
run_root ip addr add "${HOST_CIDR}" dev "${HOST_IFACE}"
run_root ip link set "${HOST_IFACE}" mtu "${DPDK_MTU}" up
run_root ip link set "${DPDK_IFACE}" mtu "${DPDK_MTU}" up
install_firewall_allow

if command -v ethtool >/dev/null; then
  note "disabling software offloads on ${HOST_IFACE} and ${DPDK_IFACE}"
  run_root ethtool -K "${HOST_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  run_root ethtool -K "${DPDK_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
else
  note "ethtool not found; continuing without disabling offloads"
fi

export HF_PACKET_AF_PACKET_IFACE="${DPDK_IFACE}"
cd "${ROOT_DIR}"
note "building packet_live with dpdk-net/testing"
cargo test -p fluxion \
  --features "dpdk-net testing" \
  --test packet_live \
  --no-run

TEST_BIN="$(
  find target/debug/deps -maxdepth 1 -type f -perm /111 -name 'packet_live-*' \
    -printf '%T@ %p\n' \
    | sort -n \
    | tail -n 1 \
    | awk '{print $2}'
)"

if [[ -z "${TEST_BIN}" ]]; then
  die "failed to locate compiled packet_live test binary"
fi

note "running ${TEST_BIN} under sudo with HF_PACKET_AF_PACKET_IFACE=${DPDK_IFACE}"
run_root env \
  "HF_PACKET_AF_PACKET_IFACE=${HF_PACKET_AF_PACKET_IFACE}" \
  "HF_PACKET_DPDK_MTU=${HF_PACKET_DPDK_MTU:-}" \
  "HF_PACKET_VM_MTU=${HF_PACKET_VM_MTU:-}" \
  "HF_PACKET_VM_JUMBO_FRAME=${HF_PACKET_VM_JUMBO_FRAME:-}" \
  "HF_PACKET_ALLOWED_CORES=${HF_PACKET_ALLOWED_CORES:-}" \
  "HF_PACKET_CONTROL_CORE=${HF_PACKET_CONTROL_CORE:-}" \
  "HF_PACKET_DATAPLANE_CORE=${HF_PACKET_DATAPLANE_CORE:-}" \
  "HF_PACKET_NET_CORE=${HF_PACKET_NET_CORE:-}" \
  "${TEST_BIN}" --ignored --nocapture --test-threads=1
