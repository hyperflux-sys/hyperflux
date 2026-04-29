#!/usr/bin/env bash
set -euo pipefail

# Runs the Packet networking benchmark harness against DPDK's AF_PACKET PMD.
#
# Topology:
#   Linux TCP stack:  hf-pkt-host 10.77.0.1/24
#   DPDK AF_PACKET:   hf-pkt-dpdk no IP address

WORKSPACE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"
HOST_IFACE="${HF_PACKET_HOST_IFACE:-hf-pkt-host}"
DPDK_IFACE="${HF_PACKET_DPDK_IFACE:-hf-pkt-dpdk}"
HOST_CIDR="${HF_PACKET_HOST_CIDR:-10.77.0.1/24}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH:-/opt/mellanox/dpdk/lib/x86_64-linux-gnu/pkgconfig}"

note() {
  echo "[packet-net-live] $*" >&2
}

die() {
  echo "[packet-net-live] error: $*" >&2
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

require_cmd ip
require_cmd cargo
require_cmd pkg-config

if [[ ! "${HOST_CIDR}" =~ ^10\.77\.0\.1/ ]]; then
  die "HF_PACKET_HOST_CIDR=${HOST_CIDR} is unsupported; guest fixtures target 10.77.0.1"
fi

if [[ ! -e /dev/kvm ]]; then
  die "/dev/kvm is missing; Packet live benchmark needs KVM"
fi

if [[ "${EUID}" -ne 0 ]]; then
  require_cmd sudo
  if ! sudo -n ip link show >/dev/null 2>&1 || ! sudo -n env true >/dev/null 2>&1; then
    sudo -v || die "sudo is required for veth setup and AF_PACKET access"
  fi
fi

if ! PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk; then
  die "pkg-config cannot find libdpdk (PKG_CONFIG_PATH=${PKG_CONFIG_PATH})"
fi

trap cleanup EXIT
cleanup
if run_root ip link show "${DPDK_IFACE}" >/dev/null 2>&1; then
  die "interface ${DPDK_IFACE} already exists after deleting ${HOST_IFACE}; choose another HF_PACKET_DPDK_IFACE"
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
fi

note "building fluxion with dpdk-net"
cd "${WORKSPACE_DIR}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build -p fluxion --features dpdk-net

note "building packet-net benchmark driver"
cd "${REPO_ROOT}"
cargo build --manifest-path eval/packet-net/Cargo.toml

BENCH_BIN="${REPO_ROOT}/eval/packet-net/target/debug/packet-net-bench"
FLUXION_BIN="${WORKSPACE_DIR}/target/debug/fluxion"

note "running Packet AF_PACKET benchmark on ${DPDK_IFACE}"
run_root env \
  "HF_PACKET_AF_PACKET_IFACE=${DPDK_IFACE}" \
  "HF_PACKET_ALLOWED_CORES=${HF_PACKET_ALLOWED_CORES:-}" \
  "HF_PACKET_CONTROL_CORE=${HF_PACKET_CONTROL_CORE:-}" \
  "HF_PACKET_DATAPLANE_CORE=${HF_PACKET_DATAPLANE_CORE:-}" \
  "HF_PACKET_NET_CORE=${HF_PACKET_NET_CORE:-}" \
  "PKG_CONFIG_PATH=${PKG_CONFIG_PATH}" \
  "EVAL_RUN_DIR=${EVAL_RUN_DIR:-}" \
  "${BENCH_BIN}" --mode packet-af-packet --smoke \
    --af-packet-iface "${DPDK_IFACE}" \
    --fluxion-bin "${FLUXION_BIN}" \
    "$@"
