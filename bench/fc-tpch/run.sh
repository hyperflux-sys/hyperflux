#!/usr/bin/env bash
# Firecracker TPC-H Q1 baseline driven by the eval/tpch open-loop driver.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[fc-tpch]"
FIRECRACKER_PID=""
TAP_CREATED=0

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

cleanup() {
  local rc=$?
  if [[ -n "${FIRECRACKER_PID}" ]]; then
    kill "${FIRECRACKER_PID}" >/dev/null 2>&1 || true
    wait "${FIRECRACKER_PID}" >/dev/null 2>&1 || true
  fi
  if [[ "${TAP_CREATED}" -eq 1 ]]; then
    sudo ip link del "${TAP_NAME}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-tpch/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
ROOTFS="${ROOTFS:-${SCRIPT_DIR}/target/rootfs.ext4}"
CONFIG="${OUT_ROOT}/firecracker.json"
SCENARIO="${OUT_ROOT}/scenario.json"
SERIAL_LOG="${OUT_ROOT}/serial.log"
FIRECRACKER_STDERR="${OUT_ROOT}/firecracker.stderr.log"
FIRECRACKER_LOG="${OUT_ROOT}/firecracker.log"
FIRECRACKER_METRICS="${OUT_ROOT}/firecracker-metrics.json"
FIRECRACKER_BIN="${FIRECRACKER_BIN:-${REPO_ROOT}/bench/firecracker-assets/bin/firecracker}"
FIRECRACKER_KERNEL="${FIRECRACKER_KERNEL:-${REPO_ROOT}/bench/firecracker-assets/vmlinux}"
DATASET="${TPCH_DATASET_DIR:-${REPO_ROOT}/eval/tpch/dataset/sf-0.01}"

TAP_NAME="${TAP_NAME:-fctpch$(id -u)}"
HOST_IP="${HOST_IP:-172.31.252.1}"
GUEST_IP="${GUEST_IP:-172.31.252.2}"
NET_PREFIX="${NET_PREFIX:-30}"
GUEST_MAC="${GUEST_MAC:-06:00:ac:1f:fc:02}"

FC_VCPUS="${FC_VCPUS:-8}"
FC_MEMORY_MB="${FC_MEMORY_MB:-1024}"
FC_CORES="${FC_CORES:-0-7}"
FC_VCPU_CORES="${FC_VCPU_CORES:-}"
FC_SERVICE_CORES="${FC_SERVICE_CORES:-}"
FC_BOOT_TIMEOUT_SECONDS="${FC_BOOT_TIMEOUT_SECONDS:-90}"
FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-1}"
GUEST_SERVER_CPUS="${GUEST_SERVER_CPUS:-0-7}"

PORT="${PORT:-9091}"
WORKERS="${WORKERS:-${FC_VCPUS}}"
RATE_RPS="${RATE_RPS:-100}"
DURATION="${DURATION:-10}"
CONNECTIONS="${CONNECTIONS:-4}"
SEED="${SEED:-1}"
DRIVER_AFFINITY_CORES="$(bench_resolve_driver_cores DRIVER_AFFINITY_CORES "${FC_VCPU_CORES:-${FC_CORES}}")"
# Where the load driver runs (scripts/testbed.sh, eval/common/testbeds/).
# shellcheck source=../../scripts/testbed.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/scripts/testbed.sh"
testbed_load
testbed_map_server_cpus FC_CORES FC_VCPU_CORES FC_SERVICE_CORES
DRIVER_AFFINITY_CORES="$(testbed_driver_cores "${DRIVER_AFFINITY_CORES}")"

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}"
testbed_preflight_kernel_net "${HOST_IP}" "${NET_PREFIX}" "${OUT_ROOT}"

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 required ($2)"
}

tcp_open() {
  local host="$1"
  local port="$2"
  testbed_tcp_open "${host}" "${port}"
}

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local deadline=$((SECONDS + FC_BOOT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if tcp_open "${host}" "${port}"; then
      return 0
    fi
    if [[ -n "${FIRECRACKER_PID}" ]] && ! kill -0 "${FIRECRACKER_PID}" >/dev/null 2>&1; then
      sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
      die "Firecracker exited before TPC-H Q1 accepted TCP connections"
    fi
    sleep 0.05
  done
  return 1
}

expand_cpu_list() {
  python3 - "$1" <<'PY'
import sys

out = []
for part in sys.argv[1].split(","):
    part = part.strip()
    if not part:
        continue
    if "-" in part:
        lo, hi = part.split("-", 1)
        out.extend(range(int(lo), int(hi) + 1))
    else:
        out.append(int(part))
for cpu in out:
    print(cpu)
PY
}

pin_firecracker_threads() {
  if [[ -z "${FC_VCPU_CORES}" && -z "${FC_SERVICE_CORES}" ]]; then
    return 0
  fi

  local deadline=$((SECONDS + 5))
  local affinity_log="${OUT_ROOT}/firecracker-affinity.log"
  local -a vcpu_cores=()
  if [[ -n "${FC_VCPU_CORES}" ]]; then
    mapfile -t vcpu_cores < <(expand_cpu_list "${FC_VCPU_CORES}")
    [[ "${#vcpu_cores[@]}" -gt 0 ]] || die "FC_VCPU_CORES did not expand to any CPUs"
  fi

  : >"${affinity_log}"
  while (( SECONDS < deadline )); do
    local found_vcpus=0
    while read -r tid comm rest; do
      [[ -n "${tid}" ]] || continue
      local name="${comm}${rest:+ ${rest}}"
      if [[ "${name}" =~ ^fc_vcpu[[:space:]]+([0-9]+)$ ]]; then
        found_vcpus=$((found_vcpus + 1))
        if [[ "${#vcpu_cores[@]}" -gt 0 ]]; then
          local vcpu_id="${BASH_REMATCH[1]}"
          local cpu="${vcpu_cores[$((vcpu_id % ${#vcpu_cores[@]}))]}"
          taskset -pc "${cpu}" "${tid}" >>"${affinity_log}" 2>&1 || true
        fi
      elif [[ -n "${FC_SERVICE_CORES}" ]]; then
        taskset -pc "${FC_SERVICE_CORES}" "${tid}" >>"${affinity_log}" 2>&1 || true
      fi
    done < <(ps -T -p "${FIRECRACKER_PID}" -o tid=,comm= 2>/dev/null || true)

    if (( found_vcpus >= FC_VCPUS )); then
      note "applied Firecracker affinity vcpu_cores=${FC_VCPU_CORES:-disabled} service_cores=${FC_SERVICE_CORES:-disabled}"
      return 0
    fi
    sleep 0.02
  done

  note "warning: timed out before all Firecracker vCPU threads were visible for affinity"
}

setup_tap() {
  if ip link show "${TAP_NAME}" >/dev/null 2>&1; then
    die "TAP ${TAP_NAME} already exists; remove it or set TAP_NAME to a free interface"
  fi
  note "creating TAP ${TAP_NAME} host=${HOST_IP}/${NET_PREFIX}"
  sudo ip tuntap add dev "${TAP_NAME}" mode tap user "$(id -un)"
  TAP_CREATED=1
  testbed_attach_tap "${TAP_NAME}" "${HOST_IP}" "${NET_PREFIX}"
  sudo ip link set "${TAP_NAME}" up
  ip -details link show "${TAP_NAME}" >"${OUT_ROOT}/tap-link.txt" 2>&1 || true
}

write_run_env() {
  {
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'dataset=%s\n' "${DATASET}"
    printf 'guest_ip=%s\n' "${GUEST_IP}"
    printf 'port=%s\n' "${PORT}"
    printf 'rate_rps=%s\n' "${RATE_RPS}"
    printf 'duration=%s\n' "${DURATION}"
    printf 'connections=%s\n' "${CONNECTIONS}"
    printf 'seed=%s\n' "${SEED}"
    printf 'workers=%s\n' "${WORKERS}"
    printf 'firecracker_vcpus=%s\n' "${FC_VCPUS}"
    printf 'firecracker_memory_mb=%s\n' "${FC_MEMORY_MB}"
    printf 'firecracker_cores=%s\n' "${FC_CORES}"
    printf 'firecracker_vcpu_cores=%s\n' "${FC_VCPU_CORES:-disabled}"
    printf 'firecracker_service_cores=%s\n' "${FC_SERVICE_CORES:-disabled}"
    printf 'guest_server_cpus=%s\n' "${GUEST_SERVER_CPUS}"
    printf 'driver_affinity_cores=%s\n' "${DRIVER_AFFINITY_CORES:-disabled}"
    printf 'tap_name=%s\n' "${TAP_NAME}"
    testbed_metadata
  } >"${OUT_ROOT}/run.env"
}

write_firecracker_config() {
  local boot_args
  boot_args="root=/dev/vda rw console=ttyS0 panic=1 reboot=k quiet pci=off init=/init"
  boot_args+=" fc_tpch_guest_ip=${GUEST_IP}"
  boot_args+=" fc_tpch_prefix=${NET_PREFIX}"
  boot_args+=" fc_tpch_port=${PORT}"
  boot_args+=" fc_tpch_workers=${WORKERS}"
  boot_args+=" fc_tpch_server_cpus=${GUEST_SERVER_CPUS}"

  cat >"${CONFIG}" <<EOF
{
  "boot-source": {
    "kernel_image_path": "${FIRECRACKER_KERNEL}",
    "boot_args": "${boot_args}"
  },
  "drives": [
    {
      "drive_id": "rootfs",
      "path_on_host": "${ROOTFS}",
      "is_root_device": true,
      "is_read_only": false
    }
  ],
  "network-interfaces": [
    {
      "iface_id": "net0",
      "guest_mac": "${GUEST_MAC}",
      "host_dev_name": "${TAP_NAME}"
    }
  ],
  "machine-config": {
    "vcpu_count": ${FC_VCPUS},
    "mem_size_mib": ${FC_MEMORY_MB},
    "smt": false
  },
  "logger": {
    "log_path": "${FIRECRACKER_LOG}",
    "level": "Info",
    "show_level": true,
    "show_log_origin": true
  },
  "metrics": {
    "metrics_path": "${FIRECRACKER_METRICS}"
  }
}
EOF
}

write_scenario() {
  cat >"${SCENARIO}" <<EOF
{
  "host": "${GUEST_IP}",
  "rate_rps": ${RATE_RPS},
  "duration_s": ${DURATION},
  "connections": ${CONNECTIONS},
  "seed": ${SEED},
  "targets": [
    { "name": "q1", "port": ${PORT}, "query_type": "Q1" }
  ]
}
EOF
}

require_cmd cargo "build TPC-H binaries"
require_cmd ip "create and configure TAP device"
require_cmd sudo "create TAP device"
require_cmd taskset "pin Firecracker and optional driver"
require_cmd timeout "bound TCP readiness probes"
require_cmd python3 "print result summaries"
[[ -x "${FIRECRACKER_BIN}" ]] || die "Firecracker binary is not executable: ${FIRECRACKER_BIN}"
[[ -r "${FIRECRACKER_KERNEL}" ]] || die "Firecracker kernel is not readable: ${FIRECRACKER_KERNEL}"
[[ -r /dev/kvm ]] || die "/dev/kvm is required"
[[ -d "${DATASET}" ]] || die "dataset directory not found: ${DATASET}"

note "building TPC-H driver and Firecracker Q1 server"
cargo build --manifest-path "${REPO_ROOT}/eval/tpch/Cargo.toml" --release --bin tpch-driver --bin tpch-q1-firecracker >/dev/null
DRIVER_BIN="${REPO_ROOT}/eval/tpch/target/release/tpch-driver"
SERVER_BIN="${REPO_ROOT}/eval/tpch/target/release/tpch-q1-firecracker"
[[ -x "${DRIVER_BIN}" ]] || die "driver build did not produce ${DRIVER_BIN}"
[[ -x "${SERVER_BIN}" ]] || die "server build did not produce ${SERVER_BIN}"

if [[ ! -r "${ROOTFS}" || "${FC_REBUILD_ROOTFS}" == "1" ]]; then
  note "building Firecracker rootfs at ${ROOTFS}"
  env TPCH_Q1_FIRECRACKER_BIN="${SERVER_BIN}" TPCH_DATASET_DIR="${DATASET}" \
    "${SCRIPT_DIR}/scripts/build-rootfs.sh" "${ROOTFS}" >"${OUT_ROOT}/rootfs.path"
fi
[[ -r "${ROOTFS}" ]] || die "rootfs is not readable: ${ROOTFS}"

if tcp_open "${GUEST_IP}" "${PORT}"; then
  die "TCP ${GUEST_IP}:${PORT} is already listening before Firecracker boot"
fi

write_run_env
write_scenario
setup_tap
write_firecracker_config

note "starting Firecracker TPC-H Q1 VM on cores ${FC_CORES}"
set +e
taskset -c "${FC_CORES}" \
  "${FIRECRACKER_BIN}" --no-api --config-file "${CONFIG}" \
  >"${SERIAL_LOG}" 2>"${FIRECRACKER_STDERR}" &
FIRECRACKER_PID=$!
set -e

pin_firecracker_threads

wait_for_tcp "${GUEST_IP}" "${PORT}" || {
  sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
  sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
  die "timed out waiting for TPC-H Q1 at ${GUEST_IP}:${PORT}"
}

note "running open-loop driver rate=${RATE_RPS} duration=${DURATION}s connections=${CONNECTIONS}"
driver_cmd=(
  "${DRIVER_BIN}"
  --scenario "${SCENARIO}"
  --rate-rps "${RATE_RPS}"
  --duration-sec "${DURATION}"
  --connections "${CONNECTIONS}"
  --seed "${SEED}"
  --telemetry-log "${DRIVER_OUT}/telemetry.jsonl"
  --summary-json "${DRIVER_OUT}/summary.json"
)

testbed_spawn_driver "${driver_cmd[@]}" >"${DRIVER_OUT}/stdout.log" 2>"${DRIVER_OUT}/stderr.log"
wait "${TESTBED_DRIVER_PID}"

python3 - "${DRIVER_OUT}/summary.json" <<'PY'
import json
import sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as f:
    data = json.load(f)
target = data["targets"][0]
if target["successful_queries"] <= 0:
    raise SystemExit("driver reported zero successful queries")
print(
    "backend=firecracker "
    f"queries={target['successful_queries']} "
    f"p50_ms={target['p50_ms']:.3f} "
    f"p95_ms={target['p95_ms']:.3f} "
    f"p99_ms={target['p99_ms']:.3f} "
    f"max_ms={target['max_ms']:.3f}"
)
PY

note "result directory: ${OUT_ROOT}"
