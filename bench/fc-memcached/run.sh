#!/usr/bin/env bash
# Firecracker memcached baseline driven by the shared workload driver.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"
# shellcheck source=../lib/memcached-server.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-server.sh"
# shellcheck source=../lib/memcached-driver.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-driver.sh"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[fc-memcached]"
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

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-memcached/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
ROOTFS="${ROOTFS:-$(memcached_server_rootfs "${SCRIPT_DIR}/target")}"
CONFIG="${OUT_ROOT}/firecracker.json"
SERIAL_LOG="${OUT_ROOT}/serial.log"
FIRECRACKER_STDERR="${OUT_ROOT}/firecracker.stderr.log"
FIRECRACKER_LOG="${OUT_ROOT}/firecracker.log"
FIRECRACKER_METRICS="${OUT_ROOT}/firecracker-metrics.json"
FIRECRACKER_BIN="${FIRECRACKER_BIN:-${REPO_ROOT}/bench/firecracker-assets/bin/firecracker}"
FIRECRACKER_KERNEL="${FIRECRACKER_KERNEL:-${REPO_ROOT}/bench/firecracker-assets/vmlinux}"

TAP_NAME="${TAP_NAME:-fcmc$(id -u)}"
HOST_IP="${HOST_IP:-172.31.250.1}"
GUEST_IP="${GUEST_IP:-172.31.250.2}"
NET_PREFIX="${NET_PREFIX:-30}"
GUEST_MAC="${GUEST_MAC:-06:00:ac:1f:fa:02}"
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
FC_READY_FILE="${FC_READY_FILE:-}"
FC_START_FILE="${FC_START_FILE:-}"
FC_STARTED_FILE="${FC_STARTED_FILE:-}"
FC_START_TIMEOUT_SECONDS="${FC_START_TIMEOUT_SECONDS:-120}"
FC_START_POLL_SEC="${FC_START_POLL_SEC:-0.05}"
FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-1}"
FC_GUEST_LOOPBACK="${FC_GUEST_LOOPBACK:-0}"
FC_GUEST_LOOPBACK_TIMEOUT_SECONDS="${FC_GUEST_LOOPBACK_TIMEOUT_SECONDS:-240}"
GUEST_MEMCACHED_CPUS="${GUEST_MEMCACHED_CPUS:-0-7}"
GUEST_DRIVER_CPUS="${GUEST_DRIVER_CPUS:-8}"

PORT="${PORT:-11211}"
DRIVER_ADDR="${DRIVER_ADDR:-${GUEST_IP}:${PORT}}"
PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-8}"
LOCAL_PORT_BASE="${LOCAL_PORT_BASE:-}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
RATE_RPS="${RATE_RPS:-10000}"
RATE_PHASES="${RATE_PHASES:-}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-1024}"
THREADS="${THREADS:-${FC_VCPUS}}"
if [[ -n "${SERVER_KIND:-}" && "${SERVER_KIND}" != "memcached" ]]; then
  die "SERVER_KIND=${SERVER_KIND} is deprecated; Firecracker memcached timing now supports only the real memcached server with RX-ready timing"
fi
SERVER_TIMING="${SERVER_TIMING:-${FC_MEMCACHED_SERVER_TIMING:-1}}"
SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE:-${FC_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
SERVER_TIMING_TSC_KHZ="${SERVER_TIMING_TSC_KHZ:-1000000}"
case "${SERVER_TIMING_RX_SOURCE}" in
  event|libevent|event-ready) SERVER_TIMING_RX_SOURCE="event" ;;
  socket|sockstamp|siocgstampns) SERVER_TIMING_RX_SOURCE="socket" ;;
  kernel|kernel-ready|read-ready|socket-ready) SERVER_TIMING_RX_SOURCE="kernel" ;;
  *) die "unsupported SERVER_TIMING_RX_SOURCE=${SERVER_TIMING_RX_SOURCE}; expected kernel, event, or socket" ;;
esac
if [[ "${SERVER_TIMING_RX_SOURCE}" == "kernel" && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux" ]]; then
  FIRECRACKER_KERNEL="${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing"
fi
if [[ -n "${BACKEND_LABEL:-}" ]]; then
  DRIVER_BACKEND_LABEL="${BACKEND_LABEL}"
else
  DRIVER_BACKEND_LABEL="firecracker"
  [[ "${FC_GUEST_LOOPBACK}" != "1" ]] || DRIVER_BACKEND_LABEL="firecracker-loopback"
fi
DRIVER_BACKEND_LABEL+="$(memcached_server_suffix)"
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
      die "Firecracker exited before memcached accepted TCP connections"
    fi
    sleep 0.05
  done
  return 1
}

signal_ready_and_wait_for_start() {
  if [[ -n "${FC_READY_FILE}" ]]; then
    mkdir -p "$(dirname "${FC_READY_FILE}")"
    {
      printf 'ready_at_epoch=%s\n' "$(date +%s)"
      printf 'firecracker_pid=%s\n' "${FIRECRACKER_PID}"
      printf 'driver_addr=%s\n' "${DRIVER_ADDR}"
    } >"${FC_READY_FILE}"
    note "wrote ready barrier ${FC_READY_FILE}"
  fi

  if [[ -z "${FC_START_FILE}" ]]; then
    return 0
  fi

  note "waiting for start barrier ${FC_START_FILE}"
  local deadline=$((SECONDS + FC_START_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if [[ -e "${FC_START_FILE}" ]]; then
      return 0
    fi
    if [[ -n "${FIRECRACKER_PID}" ]] && ! kill -0 "${FIRECRACKER_PID}" >/dev/null 2>&1; then
      sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
      die "Firecracker exited before start barrier"
    fi
    sleep "${FC_START_POLL_SEC}"
  done
  die "timed out waiting for start barrier ${FC_START_FILE}"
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
    printf 'profile=%s\n' "${PROFILE}"
    printf 'keyspace=%s\n' "${KEYSPACE}"
    printf 'value_bytes=%s\n' "${VALUE_BYTES}"
    printf 'cache_mb=%s\n' "${CACHE_MB}"
    printf 'connections=%s\n' "${CONNECTIONS}"
    printf 'local_port_base=%s\n' "${LOCAL_PORT_BASE:-disabled}"
    printf 'pipeline_window=%s\n' "${PIPELINE_WINDOW}"
    printf 'rate_rps=%s\n' "${RATE_RPS}"
    printf 'rate_phases=%s\n' "${RATE_PHASES}"
    printf 'duration=%s\n' "${DURATION}"
    printf 'warmup_ops=%s\n' "${WARMUP_OPS}"
    printf 'seed=%s\n' "${SEED}"
    printf 'firecracker_bin=%s\n' "${FIRECRACKER_BIN}"
    printf 'firecracker_kernel=%s\n' "${FIRECRACKER_KERNEL}"
    printf 'firecracker_vcpus=%s\n' "${FC_VCPUS}"
    printf 'firecracker_memory_mb=%s\n' "${FC_MEMORY_MB}"
    printf 'firecracker_cores=%s\n' "${FC_CORES}"
    printf 'firecracker_vcpu_cores=%s\n' "${FC_VCPU_CORES:-disabled}"
    printf 'firecracker_service_cores=%s\n' "${FC_SERVICE_CORES:-disabled}"
    printf 'firecracker_ready_file=%s\n' "${FC_READY_FILE:-disabled}"
    printf 'firecracker_start_file=%s\n' "${FC_START_FILE:-disabled}"
    printf 'firecracker_started_file=%s\n' "${FC_STARTED_FILE:-disabled}"
    printf 'firecracker_start_timeout_seconds=%s\n' "${FC_START_TIMEOUT_SECONDS}"
    printf 'firecracker_guest_loopback=%s\n' "${FC_GUEST_LOOPBACK}"
    printf 'guest_memcached_cpus=%s\n' "${GUEST_MEMCACHED_CPUS}"
    printf 'guest_driver_cpus=%s\n' "${GUEST_DRIVER_CPUS}"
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
    printf 'threads=%s\n' "${THREADS}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
    memcached_server_run_env
    printf 'server_timing=%s\n' "${SERVER_TIMING}"
    printf 'server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE}"
    printf 'server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ}"
    printf 'driver_backend_label=%s\n' "${DRIVER_BACKEND_LABEL}"
    testbed_metadata
  } >"${OUT_ROOT}/run.env"
}

write_firecracker_config() {
  local boot_args
  boot_args="root=/dev/vda rw console=ttyS0 panic=1 reboot=k quiet pci=off init=/init"
  boot_args+=" fc_memcached_guest_ip=${GUEST_IP}"
  boot_args+=" fc_memcached_prefix=${NET_PREFIX}"
  boot_args+=" fc_memcached_port=${PORT}"
  boot_args+=" fc_memcached_cache_mb=${CACHE_MB}"
  boot_args+=" fc_memcached_threads=${THREADS}"
  boot_args+=" fc_memcached_max_connections=${MAX_CONNECTIONS}"
  boot_args+=" fc_memcached_guest_loopback=${FC_GUEST_LOOPBACK}"
  boot_args+=" fc_memcached_guest_memcached_cpus=${GUEST_MEMCACHED_CPUS}"
  boot_args+=" fc_memcached_guest_driver_cpus=${GUEST_DRIVER_CPUS}"
  boot_args+=" fc_memcached_driver_rate_rps=${RATE_RPS}"
  boot_args+=" fc_memcached_driver_rate_phases=${RATE_PHASES}"
  boot_args+=" fc_memcached_driver_duration=${DURATION}"
  boot_args+=" fc_memcached_driver_connections=${CONNECTIONS}"
  boot_args+=" fc_memcached_driver_pipeline_window=${PIPELINE_WINDOW}"
  boot_args+=" fc_memcached_driver_profile=${PROFILE}"
  boot_args+=" fc_memcached_driver_keyspace=${KEYSPACE}"
  boot_args+=" fc_memcached_driver_value_bytes=${VALUE_BYTES}"
  boot_args+=" fc_memcached_driver_warmup_ops=${WARMUP_OPS}"
  boot_args+=" fc_memcached_driver_seed=${SEED}"
  boot_args+=" fc_memcached_backend_label=${DRIVER_BACKEND_LABEL}"
  boot_args+="$(memcached_server_boot_args)"
  boot_args+=" fc_memcached_server_timing=${SERVER_TIMING}"
  boot_args+=" fc_memcached_server_timing_rx_source=${SERVER_TIMING_RX_SOURCE}"
  if [[ "${SERVER_TIMING}" == "1" ]]; then
    boot_args+=" fc_memcached_driver_server_tsc_khz=${SERVER_TIMING_TSC_KHZ}"
  else
    boot_args+=" fc_memcached_driver_server_tsc_khz=0"
  fi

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

if [[ ! -r "${FIRECRACKER_KERNEL}" && "${SERVER_TIMING_RX_SOURCE}" == "kernel" \
    && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing" ]]; then
  note "kernel-internal timing kernel missing; building"
  FIRECRACKER_KERNEL_OUT="${FIRECRACKER_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/build-memcached-timing-kernel.sh"
fi
if [[ ! -r "${FIRECRACKER_KERNEL}" && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux" ]]; then
  note "default Firecracker kernel missing; downloading"
  FIRECRACKER_KERNEL_OUT="${FIRECRACKER_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/download-kernel.sh"
fi
[[ -r "${FIRECRACKER_KERNEL}" ]] || die "Firecracker kernel is not readable: ${FIRECRACKER_KERNEL}"
if [[ "${SERVER_TIMING_RX_SOURCE}" == "kernel" ]] \
    && ! grep -q '^FIRECRACKER_MEMCACHED_TIMING_KERNEL=1$' "${FIRECRACKER_KERNEL}.metadata.env" 2>/dev/null; then
  die "SERVER_TIMING_RX_SOURCE=kernel requires a kernel built by bench/firecracker-assets/build-memcached-timing-kernel.sh; set FIRECRACKER_KERNEL to that artifact or use SERVER_TIMING_RX_SOURCE=event/socket"
fi
[[ -r /dev/kvm ]] || die "/dev/kvm is required"

note "building ${MEMCACHED_SERVER} memcached"
SERVER_BIN="$(memcached_server_build "${OUT_ROOT}")"

note "building shared memcached driver"
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null
DRIVER_BIN="${REPO_ROOT}/eval/memcached/target/release/memcached-driver"
[[ -x "${DRIVER_BIN}" ]] || die "driver build did not produce ${DRIVER_BIN}"
if [[ "${FC_REBUILD_ROOTFS}" == "1" ]] || memcached_server_rootfs_is_old "${ROOTFS}" "${SERVER_BIN}"; then
  note "building Firecracker rootfs at ${ROOTFS}"
  rootfs_env=("$(memcached_server_rootfs_env "${SERVER_BIN}")")
  if [[ "${FC_GUEST_LOOPBACK}" == "1" ]]; then
    rootfs_env+=(MEMCACHED_DRIVER_BIN="${DRIVER_BIN}")
  fi
  env "${rootfs_env[@]}" "${SCRIPT_DIR}/scripts/build-rootfs.sh" "${ROOTFS}" >"${OUT_ROOT}/rootfs.path"
fi
[[ -r "${ROOTFS}" ]] || die "rootfs is not readable: ${ROOTFS}"

if tcp_open "${GUEST_IP}" "${PORT}"; then
  die "TCP ${DRIVER_ADDR} is already listening before Firecracker boot"
fi

write_run_env
setup_tap
write_firecracker_config

note "starting Firecracker memcached VM on cores ${FC_CORES}"
set +e
taskset -c "${FC_CORES}" \
  "${FIRECRACKER_BIN}" --no-api --config-file "${CONFIG}" \
  >"${SERIAL_LOG}" 2>"${FIRECRACKER_STDERR}" &
FIRECRACKER_PID=$!
set -e

pin_firecracker_threads

if [[ "${FC_GUEST_LOOPBACK}" == "1" ]]; then
  note "waiting for in-guest loopback driver to finish"
  loopback_deadline=$((SECONDS + FC_GUEST_LOOPBACK_TIMEOUT_SECONDS))
  while kill -0 "${FIRECRACKER_PID}" >/dev/null 2>&1; do
    fc_state="$(ps -p "${FIRECRACKER_PID}" -o stat= 2>/dev/null | tr -d '[:space:]' || true)"
    if [[ -z "${fc_state}" || "${fc_state}" == Z* ]]; then
      break
    fi
    if grep -q 'reboot: System halted' "${SERIAL_LOG}" 2>/dev/null; then
      break
    fi
    if (( SECONDS >= loopback_deadline )); then
      sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
      die "timed out waiting for in-guest loopback driver after ${FC_GUEST_LOOPBACK_TIMEOUT_SECONDS}s"
    fi
    sleep 1
  done
  if kill -0 "${FIRECRACKER_PID}" >/dev/null 2>&1; then
    kill "${FIRECRACKER_PID}" >/dev/null 2>&1 || true
  fi
  wait "${FIRECRACKER_PID}" >/dev/null 2>&1 || true
  FIRECRACKER_PID=""

  mkdir -p "${DRIVER_OUT}/raw"
  if ! command -v debugfs >/dev/null 2>&1; then
    die "debugfs required to extract guest-loopback results from ${ROOTFS}"
  fi
  debugfs -R "dump /results/driver/summary.json ${DRIVER_OUT}/summary.json" "${ROOTFS}" \
    >"${OUT_ROOT}/debugfs-summary.log" 2>&1 || {
      sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[debugfs] /' "${OUT_ROOT}/debugfs-summary.log" >&2 || true
      die "failed to extract guest-loopback summary from rootfs"
    }
  debugfs -R "dump /results/driver/raw/latency.csv ${DRIVER_OUT}/raw/latency.csv" "${ROOTFS}" \
    >"${OUT_ROOT}/debugfs-latency.log" 2>&1 || true

  if [[ ! -s "${DRIVER_OUT}/summary.json" ]]; then
    sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
    sed 's/^/[debugfs] /' "${OUT_ROOT}/debugfs-summary.log" >&2 || true
    die "guest-loopback driver did not produce summary.json"
  fi
  if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
    die "guest-loopback driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
  fi

  note "result directory: ${OUT_ROOT}"
  exit 0
fi

wait_for_tcp "${GUEST_IP}" "${PORT}" || {
  sed 's/^/[firecracker-serial] /' "${SERIAL_LOG}" >&2 || true
  sed 's/^/[firecracker-stderr] /' "${FIRECRACKER_STDERR}" >&2 || true
  die "timed out waiting for memcached server at ${DRIVER_ADDR}"
}

signal_ready_and_wait_for_start

note "running shared driver against Firecracker memcached server at ${DRIVER_ADDR}"
driver_cmd=(
  "${REPO_ROOT}/eval/memcached/target/release/memcached-driver"
  --addr "${DRIVER_ADDR}"
  --profile "${PROFILE}"
  --keyspace "${KEYSPACE}"
  --value-bytes "${VALUE_BYTES}"
  --cache-mb "${CACHE_MB}"
  --connections "${CONNECTIONS}"
  --pipeline-window "${PIPELINE_WINDOW}"
  --rate-rps "${RATE_RPS}"
  "${rate_phase_args[@]}"
  --duration "${DURATION}"
  --warmup-ops "${WARMUP_OPS}"
  --seed "${SEED}"
  --backend-label "${DRIVER_BACKEND_LABEL}"
  --out "${DRIVER_OUT}"
)
if [[ "${SERVER_TIMING}" == "1" ]]; then
  driver_cmd+=(--server-tsc-khz "${SERVER_TIMING_TSC_KHZ}")
fi
if [[ -n "${LOCAL_PORT_BASE}" ]]; then
  driver_cmd+=(--local-port-base "${LOCAL_PORT_BASE}")
fi

testbed_spawn_driver "${driver_cmd[@]}" \
  2> >(memcached_watch_workload_start "${FC_STARTED_FILE}" "${FC_START_FILE}")
driver_pid="${TESTBED_DRIVER_PID}"
driver_rc=0
wait "${driver_pid}" || driver_rc=$?
if [[ "${driver_rc}" -ne 0 ]]; then
  die "driver exited with status ${driver_rc}"
fi

if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
  die "driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
fi

note "result directory: ${OUT_ROOT}"
