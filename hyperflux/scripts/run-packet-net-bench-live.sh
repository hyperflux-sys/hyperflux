#!/usr/bin/env bash
set -euo pipefail

# Runs the Packet networking benchmark harness against DPDK's AF_PACKET PMD.
#
# Topology:
#   Linux TCP stack:  hf-pkt-host 10.77.0.1/24
#   DPDK AF_PACKET:   hf-pkt-dpdk no IP address

WORKSPACE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"
DPDK_BUILD_SCRIPT="${WORKSPACE_DIR}/scripts/build-dpdk.sh"
HOST_IFACE="${HF_PACKET_HOST_IFACE:-hf-pkt-host}"
DPDK_IFACE="${HF_PACKET_DPDK_IFACE:-hf-pkt-dpdk}"
HOST_CIDR="${HF_PACKET_HOST_CIDR:-10.77.0.1/24}"
BUILD_PROFILE="${HF_PACKET_BENCH_PROFILE:-release}"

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

resolve_dpdk_pkg_config_path() {
  if [[ -n "${HF_DPDK_PKG_CONFIG_PATH:-}" ]]; then
    if ! PKG_CONFIG_PATH="${HF_DPDK_PKG_CONFIG_PATH}" pkg-config --exists libdpdk; then
      die "pkg-config cannot find libdpdk (HF_DPDK_PKG_CONFIG_PATH=${HF_DPDK_PKG_CONFIG_PATH})"
    fi
    printf '%s\n' "${HF_DPDK_PKG_CONFIG_PATH}"
    return
  fi

  if [[ -n "${PKG_CONFIG_PATH:-}" ]]; then
    if ! PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk; then
      die "pkg-config cannot find libdpdk (PKG_CONFIG_PATH=${PKG_CONFIG_PATH})"
    fi
    printf '%s\n' "${PKG_CONFIG_PATH}"
    return
  fi

  if ! "${DPDK_BUILD_SCRIPT}" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path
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

PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH
DPDK_LIB_DIR="$(PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --variable=libdir libdpdk || true)"
if [[ -n "${DPDK_LIB_DIR}" ]]; then
  export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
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

if [[ "${BUILD_PROFILE}" != "release" && "${BUILD_PROFILE}" != "debug" ]]; then
  die "HF_PACKET_BENCH_PROFILE must be 'release' or 'debug'"
fi

PROFILE_ARGS=()
PROFILE_DIR="debug"
if [[ "${BUILD_PROFILE}" == "release" ]]; then
  PROFILE_ARGS+=(--release)
  PROFILE_DIR="release"
fi

note "building fluxion with dpdk-net (${BUILD_PROFILE})"
cd "${WORKSPACE_DIR}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build -p fluxion --features dpdk-net "${PROFILE_ARGS[@]}"

note "building packet-net benchmark driver (${BUILD_PROFILE})"
cd "${REPO_ROOT}"
cargo build --manifest-path eval/packet-net/Cargo.toml "${PROFILE_ARGS[@]}"

BENCH_BIN="${REPO_ROOT}/eval/packet-net/target/${PROFILE_DIR}/packet-net-bench"
FLUXION_BIN="${WORKSPACE_DIR}/target/${PROFILE_DIR}/fluxion"
BENCH_SMOKE_ARGS=()
if [[ "${HF_PACKET_BENCH_SMOKE:-1}" != "0" ]]; then
  BENCH_SMOKE_ARGS+=(--smoke)
fi

note "running Packet AF_PACKET benchmark on ${DPDK_IFACE}"
run_root env \
  "HF_PACKET_AF_PACKET_IFACE=${DPDK_IFACE}" \
  "HF_PACKET_ALLOWED_CORES=${HF_PACKET_ALLOWED_CORES:-}" \
  "HF_PACKET_CONTROL_CORE=${HF_PACKET_CONTROL_CORE:-}" \
  "HF_PACKET_DATAPLANE_CORE=${HF_PACKET_DATAPLANE_CORE:-}" \
  "HF_PACKET_NET_CORE=${HF_PACKET_NET_CORE:-}" \
  "PKG_CONFIG_PATH=${PKG_CONFIG_PATH}" \
  "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
  "EVAL_RUN_DIR=${EVAL_RUN_DIR:-}" \
  "${BENCH_BIN}" --mode packet-af-packet "${BENCH_SMOKE_ARGS[@]}" \
    --af-packet-iface "${DPDK_IFACE}" \
    --fluxion-bin "${FLUXION_BIN}" \
    "$@"
