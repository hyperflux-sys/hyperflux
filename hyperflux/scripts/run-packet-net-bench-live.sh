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
HOST_IP="${HOST_CIDR%%/*}"
PACKET_NET_CIDR="${HF_PACKET_NET_CIDR:-10.77.0.0/24}"
BUILD_PROFILE="${HF_PACKET_BENCH_PROFILE:-release}"
DPDK_MTU="${HF_PACKET_DPDK_MTU:-1500}"
NFT_RULE_COMMENT=""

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
  cleanup_firewall
  run_root ip link del "${HOST_IFACE}" >/dev/null 2>&1 || true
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

  NFT_RULE_COMMENT="hyperflux-packet-net-live-$$"
  if run_root nft insert rule ip filter INPUT \
    iifname "${HOST_IFACE}" \
    ip saddr "${PACKET_NET_CIDR}" \
    ip daddr "${HOST_IP}" \
    tcp dport 34100 \
    counter accept \
    comment "${NFT_RULE_COMMENT}" >/dev/null 2>&1; then
    note "installed temporary nftables allow rule for ${PACKET_NET_CIDR} -> ${HOST_IP}:34100/tcp on ${HOST_IFACE}"
  else
    NFT_RULE_COMMENT=""
    note "could not install temporary nftables allow rule; host firewall may block guest-to-host TCP"
  fi
}

require_cmd() {
  command -v "$1" >/dev/null || die "$1 is required"
}

expand_cpu_list() {
  local list="$1"
  local part start end cpu
  IFS=',' read -ra parts <<<"${list}"
  for part in "${parts[@]}"; do
    if [[ "${part}" == *-* ]]; then
      start="${part%-*}"
      end="${part#*-}"
      for ((cpu = start; cpu <= end; cpu++)); do
        printf '%s\n' "${cpu}"
      done
    elif [[ -n "${part}" ]]; then
      printf '%s\n' "${part}"
    fi
  done
}

cpu_siblings() {
  local cpu="$1"
  local path="/sys/devices/system/cpu/cpu${cpu}/topology/thread_siblings_list"
  if [[ -r "${path}" ]]; then
    expand_cpu_list "$(cat "${path}")"
  else
    printf '%s\n' "${cpu}"
  fi
}

choose_host_core() {
  local online="$1"
  local selected=""
  local cpu
  while read -r cpu; do
    [[ -z "${cpu}" ]] && continue
    case "${cpu}" in
      0|1|32) continue ;;
    esac
    selected="${cpu}"
  done < <(expand_cpu_list "${online}")
  printf '%s\n' "${selected}"
}

reserve_host_peer_core() {
  local online
  online="$(cat /sys/devices/system/cpu/online 2>/dev/null || echo "0")"

  if [[ -z "${HF_PACKET_HOST_CORE:-}" ]]; then
    HF_PACKET_HOST_CORE="$(choose_host_core "${online}")"
    export HF_PACKET_HOST_CORE
  fi
  if [[ -z "${HF_PACKET_HOST_CORE}" ]]; then
    return
  fi

  if [[ -z "${HF_PACKET_ALLOWED_CORES:-}" ]]; then
    local reserve
    reserve="$(cpu_siblings "${HF_PACKET_HOST_CORE}" | tr '\n' ',' | sed 's/,$//')"
    local allowed=()
    local cpu skip sibling
    while read -r cpu; do
      [[ -z "${cpu}" ]] && continue
      skip=0
      IFS=',' read -ra siblings <<<"${reserve}"
      for sibling in "${siblings[@]}"; do
        if [[ "${cpu}" == "${sibling}" ]]; then
          skip=1
          break
        fi
      done
      if [[ "${skip}" -eq 0 ]]; then
        allowed+=("${cpu}")
      fi
    done < <(expand_cpu_list "${online}")
    HF_PACKET_ALLOWED_CORES="$(IFS=','; echo "${allowed[*]}")"
    export HF_PACKET_ALLOWED_CORES
    note "reserving host benchmark core ${HF_PACKET_HOST_CORE} (siblings ${reserve}); Fluxion allowed cores=${HF_PACKET_ALLOWED_CORES}"
  else
    note "pinning host benchmark peers to core ${HF_PACKET_HOST_CORE}; using caller-provided Fluxion allowed cores=${HF_PACKET_ALLOWED_CORES}"
  fi
}

resolve_dpdk_pkg_config_path() {
  if ! "${DPDK_BUILD_SCRIPT}" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path
}

require_cmd ip
require_cmd cargo
require_cmd pkg-config
reserve_host_peer_core

if [[ ! "${HOST_CIDR}" =~ ^10\.77\.0\.1/ ]]; then
  die "HF_PACKET_HOST_CIDR=${HOST_CIDR} is unsupported; guest fixtures target 10.77.0.1"
fi
if [[ ! "${PACKET_NET_CIDR}" =~ ^10\.77\.0\.0/ ]]; then
  die "HF_PACKET_NET_CIDR=${PACKET_NET_CIDR} is unsupported; benchmark fixtures target 10.77.0.0/24"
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

BENCH_ENV=(
  "HF_PACKET_AF_PACKET_IFACE=${DPDK_IFACE}"
  "HF_PACKET_DPDK_MTU=${HF_PACKET_DPDK_MTU:-}"
  "HF_PACKET_VM_MTU=${HF_PACKET_VM_MTU:-}"
  "HF_PACKET_VM_JUMBO_FRAME=${HF_PACKET_VM_JUMBO_FRAME:-}"
  "HF_PACKET_ALLOWED_CORES=${HF_PACKET_ALLOWED_CORES:-}"
  "HF_PACKET_CONTROL_CORE=${HF_PACKET_CONTROL_CORE:-}"
  "HF_PACKET_DATAPLANE_CORE=${HF_PACKET_DATAPLANE_CORE:-}"
  "HF_PACKET_NET_CORE=${HF_PACKET_NET_CORE:-}"
  "HF_PACKET_HOST_CORE=${HF_PACKET_HOST_CORE:-}"
  "EVAL_RUN_DIR=${EVAL_RUN_DIR:-}"
)
if [[ -v RUST_LOG ]]; then
  BENCH_ENV+=("RUST_LOG=${RUST_LOG}")
fi

note "running Packet AF_PACKET benchmark on ${DPDK_IFACE}"
run_root env "${BENCH_ENV[@]}" \
  "${BENCH_BIN}" --mode packet-af-packet "${BENCH_SMOKE_ARGS[@]}" \
    --af-packet-iface "${DPDK_IFACE}" \
    --fluxion-bin "${FLUXION_BIN}" \
    "$@"
