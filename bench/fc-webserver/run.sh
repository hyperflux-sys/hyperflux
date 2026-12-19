#!/usr/bin/env bash
# Firecracker baseline for the shared minimal HTTP LC workload, driven by wrk2.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[fc-webserver]"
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

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-webserver/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
ROOTFS="${ROOTFS:-${SCRIPT_DIR}/target/rootfs.ext4}"
CONFIG="${OUT_ROOT}/firecracker.json"
SERIAL_LOG="${OUT_ROOT}/serial.log"
FIRECRACKER_STDERR="${OUT_ROOT}/firecracker.stderr.log"
FIRECRACKER_LOG="${OUT_ROOT}/firecracker.log"
FIRECRACKER_METRICS="${OUT_ROOT}/firecracker-metrics.json"
FIRECRACKER_BIN="${FIRECRACKER_BIN:-${REPO_ROOT}/bench/firecracker-assets/bin/firecracker}"
FIRECRACKER_KERNEL="${FIRECRACKER_KERNEL:-${REPO_ROOT}/bench/firecracker-assets/vmlinux}"

TAP_NAME="${TAP_NAME:-fcweb$(id -u)}"
HOST_IP="${HOST_IP:-172.31.251.1}"
GUEST_IP="${GUEST_IP:-172.31.251.2}"
NET_PREFIX="${NET_PREFIX:-30}"
GUEST_MAC="${GUEST_MAC:-06:00:ac:1f:fb:02}"
TAP_TUNING_PRESET="${TAP_TUNING_PRESET:-frozen}"
case "${TAP_TUNING_PRESET}" in
  frozen)
    TAP_TXQUEUELEN="${TAP_TXQUEUELEN:-default}"
    TAP_QDISC="${TAP_QDISC:-fq_codel}"
    TAP_ETHTOOL_FEATURES="${TAP_ETHTOOL_FEATURES:-gro off gso off tso off rx off tx off}"
    ;;
  stock)
    TAP_TXQUEUELEN="${TAP_TXQUEUELEN:-default}"
    TAP_QDISC="${TAP_QDISC:-default}"
    TAP_ETHTOOL_FEATURES="${TAP_ETHTOOL_FEATURES:-}"
    ;;
  custom)
    TAP_TXQUEUELEN="${TAP_TXQUEUELEN:-default}"
    TAP_QDISC="${TAP_QDISC:-default}"
    TAP_ETHTOOL_FEATURES="${TAP_ETHTOOL_FEATURES:-}"
    ;;
  *)
    die "unsupported TAP_TUNING_PRESET=${TAP_TUNING_PRESET}; expected frozen, stock, or custom"
    ;;
esac
TAP_ETHTOOL_STRICT="${TAP_ETHTOOL_STRICT:-0}"

FC_VCPUS="${FC_VCPUS:-8}"
FC_MEMORY_MB="${FC_MEMORY_MB:-512}"
FC_CORES="${FC_CORES:-0-7}"
FC_VCPU_CORES="${FC_VCPU_CORES:-}"
FC_SERVICE_CORES="${FC_SERVICE_CORES:-}"
FC_BOOT_TIMEOUT_SECONDS="${FC_BOOT_TIMEOUT_SECONDS:-60}"
FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-1}"
GUEST_SERVER_CPUS="${GUEST_SERVER_CPUS:-0-7}"

PORT="${PORT:-8080}"
DRIVER_ADDR="${DRIVER_ADDR:-${GUEST_IP}:${PORT}}"
ENDPOINT="${ENDPOINT:-compute:32000}"
THREADS="${THREADS:-4}"
CONNECTIONS="${CONNECTIONS:-64}"
RATE_RPS="${RATE_RPS:-10000}"
RATE_PHASES="${RATE_PHASES:-}"
DURATION="${DURATION:-10}"
WARMUP_SECONDS="${WARMUP_SECONDS:-3}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-4096}"
DEFAULT_COMPUTE_ITERS="${DEFAULT_COMPUTE_ITERS:-32000}"
MAX_HEADER_BYTES="${MAX_HEADER_BYTES:-8192}"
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
      die "Firecracker exited before webserver accepted TCP connections"
    fi
    sleep 0.05
  done
  return 1
}

rate_phase_args=()
if [[ -n "${RATE_PHASES}" ]]; then
  IFS=',' read -ra phase_specs <<<"${RATE_PHASES}"
  for phase_spec in "${phase_specs[@]}"; do
    phase_spec="${phase_spec#"${phase_spec%%[![:space:]]*}"}"
    phase_spec="${phase_spec%"${phase_spec##*[![:space:]]}"}"
    [[ -n "${phase_spec}" ]] || continue
    rate_phase_args+=(--rate-phase "${phase_spec}")
  done
fi

write_run_env() {
  {
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'driver_addr=%s\n' "${DRIVER_ADDR}"
    printf 'endpoint=%s\n' "${ENDPOINT}"
    printf 'threads=%s\n' "${THREADS}"
    printf 'connections=%s\n' "${CONNECTIONS}"
    printf 'rate_rps=%s\n' "${RATE_RPS}"
    printf 'rate_phases=%s\n' "${RATE_PHASES}"
    printf 'duration=%s\n' "${DURATION}"
    printf 'warmup_seconds=%s\n' "${WARMUP_SECONDS}"
    printf 'firecracker_bin=%s\n' "${FIRECRACKER_BIN}"
    printf 'firecracker_kernel=%s\n' "${FIRECRACKER_KERNEL}"
    printf 'firecracker_vcpus=%s\n' "${FC_VCPUS}"
    printf 'firecracker_memory_mb=%s\n' "${FC_MEMORY_MB}"
    printf 'firecracker_cores=%s\n' "${FC_CORES}"
    printf 'firecracker_vcpu_cores=%s\n' "${FC_VCPU_CORES:-disabled}"
    printf 'firecracker_service_cores=%s\n' "${FC_SERVICE_CORES:-disabled}"
    printf 'guest_server_cpus=%s\n' "${GUEST_SERVER_CPUS}"
    printf 'driver_affinity_cores=%s\n' "${DRIVER_AFFINITY_CORES:-disabled}"
    printf 'tap_name=%s\n' "${TAP_NAME}"
    printf 'tap_tuning_preset=%s\n' "${TAP_TUNING_PRESET}"
    printf 'tap_txqueuelen=%s\n' "${TAP_TXQUEUELEN}"
    printf 'tap_qdisc=%s\n' "${TAP_QDISC}"
    printf 'tap_ethtool_features=%s\n' "${TAP_ETHTOOL_FEATURES:-disabled}"
    printf 'tap_ethtool_strict=%s\n' "${TAP_ETHTOOL_STRICT}"
    printf 'host_ip=%s\n' "${HOST_IP}"
    printf 'guest_ip=%s\n' "${GUEST_IP}"
    printf 'net_prefix=%s\n' "${NET_PREFIX}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
    printf 'default_compute_iters=%s\n' "${DEFAULT_COMPUTE_ITERS}"
    printf 'max_header_bytes=%s\n' "${MAX_HEADER_BYTES}"
    testbed_metadata
  } >"${OUT_ROOT}/run.env"
}

write_firecracker_config() {
  local boot_args
  boot_args="root=/dev/vda rw console=ttyS0 panic=1 reboot=k quiet pci=off init=/init"
  boot_args+=" fc_webserver_guest_ip=${GUEST_IP}"
  boot_args+=" fc_webserver_prefix=${NET_PREFIX}"
  boot_args+=" fc_webserver_port=${PORT}"
  boot_args+=" fc_webserver_max_connections=${MAX_CONNECTIONS}"
  boot_args+=" fc_webserver_default_compute_iters=${DEFAULT_COMPUTE_ITERS}"
  boot_args+=" fc_webserver_max_header_bytes=${MAX_HEADER_BYTES}"
  boot_args+=" fc_webserver_server_cpus=${GUEST_SERVER_CPUS}"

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
      note "applied Firecracker thread affinity vcpu_cores=${FC_VCPU_CORES:-disabled} service_cores=${FC_SERVICE_CORES:-disabled}"
      return 0
    fi
    sleep 0.02
  done

  note "warning: timed out before all Firecracker vCPU threads were visible for per-thread affinity"
}

setup_tap() {
  if ip link show "${TAP_NAME}" >/dev/null 2>&1; then
    die "TAP ${TAP_NAME} already exists; remove it or set TAP_NAME to a free interface"
  fi
  note "creating TAP ${TAP_NAME} host=${HOST_IP}/${NET_PREFIX}"
  sudo ip tuntap add dev "${TAP_NAME}" mode tap user "$(id -un)"
  TAP_CREATED=1
  testbed_attach_tap "${TAP_NAME}" "${HOST_IP}" "${NET_PREFIX}"
  ip -details link show "${TAP_NAME}" >"${OUT_ROOT}/tap-link-before.txt" 2>&1 || true
  tc qdisc show dev "${TAP_NAME}" >"${OUT_ROOT}/tap-qdisc-before.txt" 2>&1 || true
  ethtool -k "${TAP_NAME}" >"${OUT_ROOT}/tap-ethtool-before.txt" 2>&1 || true

  if [[ "${TAP_TXQUEUELEN}" != "default" ]]; then
    note "setting TAP txqueuelen=${TAP_TXQUEUELEN}"
    sudo ip link set dev "${TAP_NAME}" txqueuelen "${TAP_TXQUEUELEN}"
  fi
  sudo ip link set "${TAP_NAME}" up

  if [[ "${TAP_QDISC}" != "default" ]]; then
    note "setting TAP qdisc=${TAP_QDISC}"
    sudo tc qdisc replace dev "${TAP_NAME}" root "${TAP_QDISC}"
  fi

  if [[ -n "${TAP_ETHTOOL_FEATURES}" ]]; then
    note "setting TAP ethtool features: ${TAP_ETHTOOL_FEATURES}"
    local -a ethtool_features=()
    # shellcheck disable=SC2206
    ethtool_features=(${TAP_ETHTOOL_FEATURES})
    if ! { sudo ethtool -K "${TAP_NAME}" "${ethtool_features[@]}"; } \
      >"${OUT_ROOT}/tap-ethtool-set.log" 2>&1; then
      cat "${OUT_ROOT}/tap-ethtool-set.log" >&2 || true
      if [[ "${TAP_ETHTOOL_STRICT}" == "1" ]]; then
        die "failed to apply TAP ethtool features"
      fi
      note "warning: failed to apply some TAP ethtool features; continuing because TAP_ETHTOOL_STRICT=0"
    fi
  fi

  ip -details link show "${TAP_NAME}" >"${OUT_ROOT}/tap-link-after.txt" 2>&1 || true
  tc qdisc show dev "${TAP_NAME}" >"${OUT_ROOT}/tap-qdisc-after.txt" 2>&1 || true
  ethtool -k "${TAP_NAME}" >"${OUT_ROOT}/tap-ethtool-after.txt" 2>&1 || true
}

note "checking dependencies"
"${SCRIPT_DIR}/install-deps.sh" --check

if [[ ! -x "${FIRECRACKER_BIN}" && "${FIRECRACKER_BIN}" == "${REPO_ROOT}/bench/firecracker-assets/bin/firecracker" ]]; then
  note "default Firecracker binary missing; building"
  "${REPO_ROOT}/bench/firecracker-assets/build-firecracker.sh"
fi
[[ -x "${FIRECRACKER_BIN}" ]] || die "Firecracker binary is not executable: ${FIRECRACKER_BIN}"

if [[ ! -r "${FIRECRACKER_KERNEL}" && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux" ]]; then
  note "default Firecracker kernel missing; downloading"
  FIRECRACKER_KERNEL_OUT="${FIRECRACKER_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/download-kernel.sh"
fi
[[ -r "${FIRECRACKER_KERNEL}" ]] || die "Firecracker kernel is not readable: ${FIRECRACKER_KERNEL}"
[[ -r /dev/kvm ]] || die "/dev/kvm is required"

note "building shared webserver and wrk2 driver"
( cd "${REPO_ROOT}/hyperflux/apps/webserver" && \
  cargo build -p webserver-linux --release --target x86_64-unknown-linux-gnu ) >/dev/null
WEBSERVER_BIN="${REPO_ROOT}/hyperflux/apps/webserver/target/x86_64-unknown-linux-gnu/release/webserver-linux"
[[ -x "${WEBSERVER_BIN}" ]] || die "webserver-linux build did not produce ${WEBSERVER_BIN}"
cargo build --manifest-path "${REPO_ROOT}/eval/webserver/Cargo.toml" --release >/dev/null
DRIVER_BIN="${REPO_ROOT}/eval/webserver/target/release/webserver-wrk2-driver"
[[ -x "${DRIVER_BIN}" ]] || die "driver build did not produce ${DRIVER_BIN}"
WRK2_BIN="$("${REPO_ROOT}/eval/webserver/scripts/build-wrk2.sh" --build)"

if [[ ! -r "${ROOTFS}" || "${FC_REBUILD_ROOTFS}" == "1" ]]; then
  note "building Firecracker rootfs at ${ROOTFS}"
  env WEBSERVER_LINUX_BIN="${WEBSERVER_BIN}" "${SCRIPT_DIR}/scripts/build-rootfs.sh" "${ROOTFS}" >"${OUT_ROOT}/rootfs.path"
fi
[[ -r "${ROOTFS}" ]] || die "rootfs is not readable: ${ROOTFS}"

DRIVER_HOST="${DRIVER_ADDR%:*}"
DRIVER_PORT="${DRIVER_ADDR##*:}"
if tcp_open "${GUEST_IP}" "${PORT}"; then
  die "TCP ${DRIVER_ADDR} is already listening before Firecracker boot"
fi

write_run_env
setup_tap
write_firecracker_config

note "starting Firecracker webserver VM on cores ${FC_CORES}"
set +e
taskset -c "${FC_CORES}" \
  "${FIRECRACKER_BIN}" --no-api --config-file "${CONFIG}" \
  >"${SERIAL_LOG}" 2>"${FIRECRACKER_STDERR}" &
FIRECRACKER_PID=$!
set -e

pin_firecracker_threads

wait_for_tcp "${DRIVER_HOST}" "${DRIVER_PORT}" || {
  sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
  sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
  die "timed out waiting for webserver at ${DRIVER_ADDR}"
}

note "running wrk2 driver against Firecracker webserver at ${DRIVER_ADDR}"
driver_cmd=(
  "${DRIVER_BIN}"
  --addr "${DRIVER_ADDR}"
  --endpoint "${ENDPOINT}"
  --threads "${THREADS}"
  --connections "${CONNECTIONS}"
  --rate-rps "${RATE_RPS}"
  "${rate_phase_args[@]}"
  --duration "${DURATION}"
  --warmup-seconds "${WARMUP_SECONDS}"
  --backend-label firecracker
  --wrk2 "${WRK2_BIN}"
  --out "${DRIVER_OUT}"
)

testbed_spawn_driver "${driver_cmd[@]}"
wait "${TESTBED_DRIVER_PID}"

if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
  die "driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
fi

note "result directory: ${OUT_ROOT}"
