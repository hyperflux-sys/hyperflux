#!/usr/bin/env bash
set -euo pipefail

# Runs a workload-facing Packet networking gate against an external Fluxion
# daemon with the DPDK AF_PACKET backend. The scenario runner boots LC/TPC-H
# workload VMs with guest-owned Packet IPs and records Packet/DPDK counters in
# the scenario snapshot. By default, the gate uses a bounded Fluxion
# core pool so burst pressure exercises real donor-core transfers; set
# HF_PACKET_WORKLOAD_CORE_POLICY=host-wide for exploratory host-wide runs.

WORKSPACE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"
DPDK_BUILD_SCRIPT="${WORKSPACE_DIR}/scripts/build-dpdk.sh"

HOST_IFACE="${HF_PACKET_HOST_IFACE:-hf-pkt-host}"
DPDK_IFACE="${HF_PACKET_DPDK_IFACE:-hf-pkt-dpdk}"
HOST_CIDR="${HF_PACKET_HOST_CIDR:-10.77.0.1/24}"
SCENARIO_CONFIG="${HF_PACKET_WORKLOAD_SCENARIO:-eval/scenarios/colocation-canonical-short-query_large_phase.json}"
SCENARIO_NAME="${HF_PACKET_WORKLOAD_SCENARIO_NAME:-colocation-canonical-short-query}"
PACKET_BASE_OCTET="${HF_PACKET_WORKLOAD_BASE_OCTET:-40}"
BUILD_PROFILE="${HF_PACKET_WORKLOAD_PROFILE:-release}"
WORKLOAD_ACTUATION="${HF_PACKET_WORKLOAD_ACTUATION:-affinity}"
WORKLOAD_LC_PATTERN="${HF_PACKET_WORKLOAD_LC_PATTERN:-a}"
WORKLOAD_CORE_POLICY="${HF_PACKET_WORKLOAD_CORE_POLICY:-bounded}"
WORKLOAD_BOUNDED_CORES="${HF_PACKET_WORKLOAD_BOUNDED_CORES:-14}"

note() {
  echo "[packet-workload-gate] $*" >&2
}

die() {
  echo "[packet-workload-gate] error: $*" >&2
  exit 1
}

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

cleanup() {
  if [[ -n "${FLUXION_PID:-}" ]]; then
    if kill -0 "${FLUXION_PID}" >/dev/null 2>&1; then
      kill "${FLUXION_PID}" >/dev/null 2>&1 || true
      wait "${FLUXION_PID}" >/dev/null 2>&1 || true
    fi
  fi
  if [[ -n "${SOCKET_PATH:-}" ]]; then
    run_root pkill -f "${SOCKET_PATH}" >/dev/null 2>&1 || true
  fi
  run_root ip link del "${HOST_IFACE}" >/dev/null 2>&1 || true
  [[ -n "${SOCKET_DIR:-}" ]] && rm -rf "${SOCKET_DIR}" || true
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

csv_contains_cpu() {
  local list="$1"
  local needle="$2"
  local cpu
  while read -r cpu; do
    if [[ "${cpu}" == "${needle}" ]]; then
      return 0
    fi
  done < <(expand_cpu_list "${list}")
  return 1
}

first_n_online_cores() {
  local online="$1"
  local count="$2"
  local -a selected=()
  local cpu
  while read -r cpu; do
    [[ -z "${cpu}" ]] && continue
    selected+=("${cpu}")
    if [[ "${#selected[@]}" -ge "${count}" ]]; then
      break
    fi
  done < <(expand_cpu_list "${online}")
  (IFS=','; echo "${selected[*]}")
}

choose_host_core() {
  local online="$1"
  local excluded="${2:-}"
  local selected=""
  local cpu
  while read -r cpu; do
    [[ -z "${cpu}" ]] && continue
    case "${cpu}" in
      0|1|32) continue ;;
    esac
    if [[ -n "${excluded}" ]] && csv_contains_cpu "${excluded}" "${cpu}"; then
      continue
    fi
    selected="${cpu}"
  done < <(expand_cpu_list "${online}")
  printf '%s\n' "${selected}"
}

reserve_host_peer_core() {
  local online
  online="$(cat /sys/devices/system/cpu/online 2>/dev/null || echo "0")"

  case "${WORKLOAD_CORE_POLICY}" in
    bounded|host-wide|host_wide) ;;
    *)
      die "HF_PACKET_WORKLOAD_CORE_POLICY must be 'bounded' or 'host-wide'"
      ;;
  esac
  if [[ "${WORKLOAD_CORE_POLICY}" == "host_wide" ]]; then
    WORKLOAD_CORE_POLICY="host-wide"
  fi
  if [[ ! "${WORKLOAD_BOUNDED_CORES}" =~ ^[1-9][0-9]*$ ]]; then
    die "HF_PACKET_WORKLOAD_BOUNDED_CORES must be a positive integer"
  fi

  if [[ -z "${HF_PACKET_ALLOWED_CORES:-}" && "${WORKLOAD_CORE_POLICY}" == "bounded" ]]; then
    HF_PACKET_ALLOWED_CORES="$(first_n_online_cores "${online}" "${WORKLOAD_BOUNDED_CORES}")"
    export HF_PACKET_ALLOWED_CORES
    note "using bounded Fluxion allowed cores=${HF_PACKET_ALLOWED_CORES}"
  fi

  if [[ -z "${HF_PACKET_HOST_CORE:-}" ]]; then
    HF_PACKET_HOST_CORE="$(choose_host_core "${online}" "${HF_PACKET_ALLOWED_CORES:-}")"
    if [[ -z "${HF_PACKET_HOST_CORE}" ]]; then
      HF_PACKET_HOST_CORE="$(choose_host_core "${online}")"
    fi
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
    note "reserving host workload core ${HF_PACKET_HOST_CORE}; Fluxion allowed cores=${HF_PACKET_ALLOWED_CORES}"
  else
    note "host workload core ${HF_PACKET_HOST_CORE}; Fluxion allowed cores=${HF_PACKET_ALLOWED_CORES}"
  fi
}

resolve_dpdk_pkg_config_path() {
  if [[ -n "${HF_DPDK_PKG_CONFIG_PATH:-}" ]]; then
    PKG_CONFIG_PATH="${HF_DPDK_PKG_CONFIG_PATH}" pkg-config --exists libdpdk \
      || die "pkg-config cannot find libdpdk via HF_DPDK_PKG_CONFIG_PATH=${HF_DPDK_PKG_CONFIG_PATH}"
    printf '%s\n' "${HF_DPDK_PKG_CONFIG_PATH}"
    return
  fi

  if [[ -n "${PKG_CONFIG_PATH:-}" ]]; then
    PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk \
      || die "pkg-config cannot find libdpdk via PKG_CONFIG_PATH=${PKG_CONFIG_PATH}"
    printf '%s\n' "${PKG_CONFIG_PATH}"
    return
  fi

  if ! "${DPDK_BUILD_SCRIPT}" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path
}

wait_for_socket() {
  local socket="$1"
  for _ in {1..100}; do
    [[ -S "${socket}" ]] && return 0
    sleep 0.1
  done
  return 1
}

find_latest_snapshot() {
  local root="$1"
  local newest=""
  while IFS= read -r candidate; do
    [[ "${candidate}" =~ /[0-9]{8}T[0-9]{6}Z$ ]] || continue
    if [[ -z "${newest}" || "${candidate}" -nt "${newest}" ]]; then
      newest="${candidate}"
    fi
  done < <(find "${root}/${SCENARIO_NAME}" -mindepth 1 -maxdepth 1 -type d 2>/dev/null)
  [[ -n "${newest}" ]] || return 1
  printf '%s\n' "${newest}"
}

write_gate_summary() {
  local out_root="$1"
  local snapshot="$2"
  python3 - "$out_root" "$snapshot" <<'PY'
import json
import pathlib
import sys

out_root = pathlib.Path(sys.argv[1])
snapshot = pathlib.Path(sys.argv[2])
packet_path = snapshot / "derived" / "packet-net-workload-verdict.json"
colocation_path = snapshot / "derived" / "colocation_result.json"
telemetry_summary_path = snapshot / "raw" / "telemetry_summary.txt"
packet = json.loads(packet_path.read_text()) if packet_path.exists() else {"classification": "missing"}
colocation = json.loads(colocation_path.read_text()) if colocation_path.exists() else {"verdict": "missing"}
workload_counts = {}
if telemetry_summary_path.exists():
    for line in telemetry_summary_path.read_text().splitlines():
        if line.startswith("#") or " count=" not in line:
            continue
        key, raw_count = line.split(" count=", 1)
        workload_counts[key.strip()] = int(raw_count.strip())

summary = {
    "snapshot": str(snapshot),
    "packet_verdict": packet,
    "colocation_result": colocation,
    "workload_counts": workload_counts,
}
out_root.mkdir(parents=True, exist_ok=True)
(out_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
workload_lines = "\n".join(
    f"- {key}: `{count}`" for key, count in sorted(workload_counts.items())
) or "- none"
(out_root / "summary.md").write_text(
    "# Packet Workload Gate Summary\n\n"
    f"- snapshot: `{snapshot}`\n"
    f"- packet classification: `{packet.get('classification', 'unknown')}`\n"
    f"- colocation verdict: `{colocation.get('colocation_verdict', colocation.get('verdict', colocation.get('classification', 'unknown')))}`\n"
    "\n## Workload Counts\n\n"
    f"{workload_lines}\n"
)
PY
}

require_cmd cargo
require_cmd ip
require_cmd pkg-config
require_cmd python3
reserve_host_peer_core

if [[ "${HOST_CIDR}" != 10.77.0.1/* ]]; then
  die "HF_PACKET_HOST_CIDR=${HOST_CIDR} is unsupported; workload fixtures expect host 10.77.0.1"
fi

if [[ "${BUILD_PROFILE}" != "release" && "${BUILD_PROFILE}" != "debug" ]]; then
  die "HF_PACKET_WORKLOAD_PROFILE must be 'release' or 'debug'"
fi

if [[ ! -e /dev/kvm ]]; then
  die "/dev/kvm is missing"
fi

if [[ "${EUID}" -ne 0 ]]; then
  require_cmd sudo
  sudo -n ip link show >/dev/null 2>&1 || die "passwordless sudo is required for veth setup"
fi

PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${EVAL_RUN_DIR:-${REPO_ROOT}/results/packet-net-workload/manual/${timestamp}}"
mkdir -p "${OUT_ROOT}"
cat >"${OUT_ROOT}/metadata.env" <<EOF
scenario_config=${SCENARIO_CONFIG}
scenario_name=${SCENARIO_NAME}
actuation=${WORKLOAD_ACTUATION}
lc_pattern=${WORKLOAD_LC_PATTERN}
host_iface=${HOST_IFACE}
dpdk_iface=${DPDK_IFACE}
host_cidr=${HOST_CIDR}
packet_base_octet=${PACKET_BASE_OCTET}
workload_core_policy=${WORKLOAD_CORE_POLICY}
workload_bounded_cores=${WORKLOAD_BOUNDED_CORES}
fluxion_allowed_cores=${HF_PACKET_ALLOWED_CORES:-}
build_profile=${BUILD_PROFILE}
EOF

trap cleanup EXIT
cleanup
if run_root ip link show "${DPDK_IFACE}" >/dev/null 2>&1; then
  die "interface ${DPDK_IFACE} already exists after deleting ${HOST_IFACE}"
fi

note "creating veth pair ${HOST_IFACE}<->${DPDK_IFACE} with ${HOST_CIDR}"
run_root ip link add "${HOST_IFACE}" type veth peer name "${DPDK_IFACE}"
run_root ip addr add "${HOST_CIDR}" dev "${HOST_IFACE}"
run_root ip link set "${HOST_IFACE}" mtu 1500 up
run_root ip link set "${DPDK_IFACE}" mtu 1500 up

if command -v ethtool >/dev/null; then
  note "disabling software offloads"
  run_root ethtool -K "${HOST_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  run_root ethtool -K "${DPDK_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
fi

PROFILE_ARGS=()
PROFILE_DIR="debug"
if [[ "${BUILD_PROFILE}" == "release" ]]; then
  PROFILE_ARGS+=(--release)
  PROFILE_DIR="release"
fi

note "building Fluxion with dpdk-net (${BUILD_PROFILE})"
cd "${WORKSPACE_DIR}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build -p fluxion --features dpdk-net "${PROFILE_ARGS[@]}"
PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build -p hf-ctl "${PROFILE_ARGS[@]}"

note "building guest ELFs and scenario tools"
cargo test -p hyperflux-vmm --no-run --tests
cd "${WORKSPACE_DIR}/hyperflux-guest-apps/tpch_q1"
cargo build --bin tpch_q1_continuous --bin tpch_q1_continuous_query --target x86_64-unknown-none --release
cd "${REPO_ROOT}"
cargo build --manifest-path eval/scenarios/Cargo.toml --release

SOCKET_DIR="$(mktemp -d -t fluxion-packet-workload.XXXXXX)"
SOCKET_PATH="${SOCKET_DIR}/fluxion.sock"
FLUXION_LOG="${OUT_ROOT}/fluxion.log"
FLUXION_TELEMETRY="${OUT_ROOT}/fluxion-telemetry.jsonl"
FLUXION_BIN="${WORKSPACE_DIR}/target/${PROFILE_DIR}/fluxion"
HF_CTL_BIN="${WORKSPACE_DIR}/target/${PROFILE_DIR}/hf-ctl"
RUNNER_BIN="${REPO_ROOT}/eval/scenarios/target/release/colocation-runner"
DERIVE_BIN="${REPO_ROOT}/eval/scenarios/target/release/snapshot-derive"
EVAL_BIN="${REPO_ROOT}/eval/scenarios/target/release/colocation-evaluate"

FLUXION_ARGS=(
  --socket "${SOCKET_PATH}"
  --actuation-backend "${WORKLOAD_ACTUATION}"
  --dpdk-af-packet-iface "${DPDK_IFACE}"
  --telemetry-output "${FLUXION_TELEMETRY}"
)
if [[ -n "${HF_PACKET_ALLOWED_CORES:-}" ]]; then
  FLUXION_ARGS+=(--allowed-cores "${HF_PACKET_ALLOWED_CORES}")
fi
if [[ -n "${HF_PACKET_CONTROL_CORE:-}" ]]; then
  FLUXION_ARGS+=(--control-core "${HF_PACKET_CONTROL_CORE}")
fi
if [[ -n "${HF_PACKET_DATAPLANE_CORE:-}" ]]; then
  FLUXION_ARGS+=(--dataplane-core "${HF_PACKET_DATAPLANE_CORE}")
fi
if [[ -n "${HF_PACKET_NET_CORE:-}" ]]; then
  FLUXION_ARGS+=(--net-core "${HF_PACKET_NET_CORE}")
fi

note "starting Fluxion AF_PACKET daemon"
run_root "${FLUXION_BIN}" "${FLUXION_ARGS[@]}" >"${FLUXION_LOG}" 2>&1 &
FLUXION_PID=$!

if ! wait_for_socket "${SOCKET_PATH}"; then
  note "Fluxion log:"
  tail -120 "${FLUXION_LOG}" >&2 || true
  die "Fluxion did not open ${SOCKET_PATH}"
fi

if COLOCATION_TSC_FREQ_HZ="$("${HF_CTL_BIN}" --socket "${SOCKET_PATH}" tsc-freq 2>/dev/null)"; then
  export COLOCATION_TSC_FREQ_HZ
  note "using COLOCATION_TSC_FREQ_HZ=${COLOCATION_TSC_FREQ_HZ}"
fi

note "running ${SCENARIO_CONFIG} with Packet workload networking"
TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
timeout "${HF_PACKET_WORKLOAD_TIMEOUT:-150}" \
  "${RUNNER_BIN}" \
    --config "${SCENARIO_CONFIG}" \
    --actuation "${WORKLOAD_ACTUATION}" \
    --lc-pattern "${WORKLOAD_LC_PATTERN}" \
    --snapshot-root "${OUT_ROOT}" \
    --fluxion-socket "${SOCKET_PATH}" \
    --packet-net-profile \
    --packet-net-base-octet "${PACKET_BASE_OCTET}"

SNAPSHOT="$(find_latest_snapshot "${OUT_ROOT}")" || die "no snapshot found under ${OUT_ROOT}/${SCENARIO_NAME}"
note "snapshot: ${SNAPSHOT}"

if [[ -s "${FLUXION_TELEMETRY}" ]]; then
  note "merging Fluxion telemetry into snapshot"
  cat "${FLUXION_TELEMETRY}" >>"${SNAPSHOT}/raw/telemetry.jsonl"
fi

"${DERIVE_BIN}" "${SNAPSHOT}"
"${EVAL_BIN}" "${SNAPSHOT}"
write_gate_summary "${OUT_ROOT}" "${SNAPSHOT}"

note "Packet workload gate artifacts: ${OUT_ROOT}"
