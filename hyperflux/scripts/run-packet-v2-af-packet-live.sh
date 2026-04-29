#!/usr/bin/env bash
set -euo pipefail

# Runs the ignored PacketV2 live test against DPDK's AF_PACKET PMD.
#
# Topology:
#   Linux TCP stack:  hf-pkt-host 10.77.0.1/24
#   DPDK AF_PACKET:   hf-pkt-dpdk no IP address
#
# Packets emitted by Linux on hf-pkt-host arrive on hf-pkt-dpdk, where Fluxion's
# AF_PACKET backend can receive them. Packets transmitted by Fluxion on
# hf-pkt-dpdk arrive back at Linux through hf-pkt-host.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST_IFACE="${HF_PACKET_V2_HOST_IFACE:-hf-pkt-host}"
DPDK_IFACE="${HF_PACKET_V2_DPDK_IFACE:-hf-pkt-dpdk}"
HOST_CIDR="${HF_PACKET_V2_HOST_CIDR:-10.77.0.1/24}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH:-/opt/mellanox/dpdk/lib/x86_64-linux-gnu/pkgconfig}"

usage() {
  cat >&2 <<EOF
Usage: $(basename "$0")

Runs the ignored PacketV2 live test against DPDK's AF_PACKET PMD.

Environment:
  HF_PACKET_V2_HOST_IFACE       Linux-side veth name (default: hf-pkt-host)
  HF_PACKET_V2_DPDK_IFACE       DPDK-side veth name (default: hf-pkt-dpdk)
  HF_PACKET_V2_HOST_CIDR        Host CIDR; must be 10.77.0.1/<prefix> for current guest fixtures
  PKG_CONFIG_PATH               Directory containing libdpdk.pc
  HF_PACKET_V2_ALLOWED_CORES    Optional Fluxion --allowed-cores value
  HF_PACKET_V2_CONTROL_CORE     Optional Fluxion --control-core value
  HF_PACKET_V2_DATAPLANE_CORE   Optional Fluxion --dataplane-core value
  HF_PACKET_V2_NET_CORE         Optional Fluxion --net-core value
EOF
}

note() {
  echo "[packet-v2-live] $*" >&2
}

die() {
  echo "[packet-v2-live] error: $*" >&2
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
  run_root ip link del "${HOST_IFACE}" >/dev/null 2>&1 || true
}

require_cmd() {
  command -v "$1" >/dev/null || die "$1 is required"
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
  die "HF_PACKET_V2_HOST_CIDR=${HOST_CIDR} is unsupported; guest fixtures currently target host IP 10.77.0.1"
fi

if [[ ! -e /dev/kvm ]]; then
  die "/dev/kvm is missing; PacketV2 live validation needs KVM"
fi

if [[ "${EUID}" -ne 0 ]]; then
  require_cmd sudo
  if ! sudo -n ip link show >/dev/null 2>&1 || ! sudo -n env true >/dev/null 2>&1; then
    sudo -v || die "sudo is required for veth setup and AF_PACKET access"
  fi
elif [[ -n "${SUDO_USER:-}" ]]; then
  note "running the whole script as root; Cargo artifacts may become root-owned. Prefer running this script as a normal user."
fi

if ! PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk; then
  die "pkg-config cannot find libdpdk (PKG_CONFIG_PATH=${PKG_CONFIG_PATH})"
fi

trap cleanup EXIT
cleanup
if run_root ip link show "${DPDK_IFACE}" >/dev/null 2>&1; then
  die "interface ${DPDK_IFACE} already exists after deleting ${HOST_IFACE}; choose another HF_PACKET_V2_DPDK_IFACE"
fi

note "creating veth pair ${HOST_IFACE}<->${DPDK_IFACE} with ${HOST_CIDR}"
run_root ip link add "${HOST_IFACE}" type veth peer name "${DPDK_IFACE}"
run_root ip addr add "${HOST_CIDR}" dev "${HOST_IFACE}"
run_root ip link set "${HOST_IFACE}" mtu 1500 up
run_root ip link set "${DPDK_IFACE}" mtu 1500 up

if command -v ethtool >/dev/null; then
  note "disabling software offloads on ${HOST_IFACE} and ${DPDK_IFACE}"
  run_root ethtool -K "${HOST_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  run_root ethtool -K "${DPDK_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
else
  note "ethtool not found; continuing without disabling offloads"
fi

export HF_PACKET_V2_AF_PACKET_IFACE="${DPDK_IFACE}"
export PKG_CONFIG_PATH

cd "${ROOT_DIR}"
note "building packet_v2_live with dpdk-net/testing"
cargo test -p fluxion \
  --features "dpdk-net testing" \
  --test packet_v2_live \
  --no-run

TEST_BIN="$(
  find target/debug/deps -maxdepth 1 -type f -perm -111 -name 'packet_v2_live-*' \
    -printf '%T@ %p\n' \
    | sort -n \
    | tail -n 1 \
    | awk '{print $2}'
)"

if [[ -z "${TEST_BIN}" ]]; then
  die "failed to locate compiled packet_v2_live test binary"
fi

note "running ${TEST_BIN} under sudo with HF_PACKET_V2_AF_PACKET_IFACE=${DPDK_IFACE}"
run_root env \
  "HF_PACKET_V2_AF_PACKET_IFACE=${HF_PACKET_V2_AF_PACKET_IFACE}" \
  "HF_PACKET_V2_ALLOWED_CORES=${HF_PACKET_V2_ALLOWED_CORES:-}" \
  "HF_PACKET_V2_CONTROL_CORE=${HF_PACKET_V2_CONTROL_CORE:-}" \
  "HF_PACKET_V2_DATAPLANE_CORE=${HF_PACKET_V2_DATAPLANE_CORE:-}" \
  "HF_PACKET_V2_NET_CORE=${HF_PACKET_V2_NET_CORE:-}" \
  "PKG_CONFIG_PATH=${PKG_CONFIG_PATH}" \
  "${TEST_BIN}" --ignored --nocapture --test-threads=1
