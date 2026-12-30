#!/usr/bin/env bash
# Two-VM Firecracker memcached baseline.
#
# VM A runs memcached. VM B runs the shared memcached-driver against
# VM A over a private host bridge, so the load generator and server are isolated
# by the same kind of VM boundary required for the HyperFlux local-switch
# comparison.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"
# shellcheck source=../lib/memcached-server.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-server.sh"

LOG_PREFIX="[fc-memcached-two-vm]"
SERVER_PID=""
LOADGEN_PID=""
BRIDGE_CREATED=0
SERVER_TAP_CREATED=0
LOADGEN_TAP_CREATED=0
BRIDGE_FORWARD_RULE_INSTALLED=0
SERVER_TO_LOADGEN_RULE_INSTALLED=0
LOADGEN_TO_SERVER_RULE_INSTALLED=0

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

cleanup() {
  local rc=$?
  for pid in "${LOADGEN_PID}" "${SERVER_PID}"; do
    if [[ -n "${pid}" ]]; then
      kill "${pid}" >/dev/null 2>&1 || true
      wait "${pid}" >/dev/null 2>&1 || true
    fi
  done
  if [[ "${SERVER_TO_LOADGEN_RULE_INSTALLED}" -eq 1 ]]; then
    sudo iptables -D FORWARD -m physdev --physdev-is-bridged \
      --physdev-in "${SERVER_TAP}" --physdev-out "${LOADGEN_TAP}" -j ACCEPT \
      >/dev/null 2>&1 || true
  fi
  if [[ "${LOADGEN_TO_SERVER_RULE_INSTALLED}" -eq 1 ]]; then
    sudo iptables -D FORWARD -m physdev --physdev-is-bridged \
      --physdev-in "${LOADGEN_TAP}" --physdev-out "${SERVER_TAP}" -j ACCEPT \
      >/dev/null 2>&1 || true
  fi
  if [[ "${BRIDGE_FORWARD_RULE_INSTALLED}" -eq 1 ]]; then
    sudo iptables -D FORWARD -i "${BRIDGE_NAME}" -o "${BRIDGE_NAME}" -j ACCEPT \
      >/dev/null 2>&1 || true
  fi
  if [[ "${LOADGEN_TAP_CREATED}" -eq 1 ]]; then
    sudo ip link del "${LOADGEN_TAP}" >/dev/null 2>&1 || true
  fi
  if [[ "${SERVER_TAP_CREATED}" -eq 1 ]]; then
    sudo ip link del "${SERVER_TAP}" >/dev/null 2>&1 || true
  fi
  if [[ "${BRIDGE_CREATED}" -eq 1 ]]; then
    sudo ip link del "${BRIDGE_NAME}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-memcached-two-vm/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
BASE_ROOTFS="${OUT_ROOT}/rootfs-base.ext4"
SERVER_ROOTFS="${OUT_ROOT}/server-rootfs.ext4"
LOADGEN_ROOTFS="${OUT_ROOT}/loadgen-rootfs.ext4"
SERVER_CONFIG="${OUT_ROOT}/server-firecracker.json"
LOADGEN_CONFIG="${OUT_ROOT}/loadgen-firecracker.json"
SERVER_SERIAL_LOG="${OUT_ROOT}/server-serial.log"
LOADGEN_SERIAL_LOG="${OUT_ROOT}/loadgen-serial.log"
SERVER_STDERR="${OUT_ROOT}/server-firecracker.stderr.log"
LOADGEN_STDERR="${OUT_ROOT}/loadgen-firecracker.stderr.log"
SERVER_FC_LOG="${OUT_ROOT}/server-firecracker.log"
LOADGEN_FC_LOG="${OUT_ROOT}/loadgen-firecracker.log"
SERVER_METRICS="${OUT_ROOT}/server-firecracker-metrics.json"
LOADGEN_METRICS="${OUT_ROOT}/loadgen-firecracker-metrics.json"
FIRECRACKER_BIN="${FIRECRACKER_BIN:-${REPO_ROOT}/bench/firecracker-assets/bin/firecracker}"
FIRECRACKER_KERNEL="${FIRECRACKER_KERNEL:-${REPO_ROOT}/bench/firecracker-assets/vmlinux}"

BRIDGE_NAME="${BRIDGE_NAME:-fcbr$(id -u)}"
SERVER_TAP="${SERVER_TAP:-fcmcs$(id -u)}"
LOADGEN_TAP="${LOADGEN_TAP:-fcmcl$(id -u)}"
HOST_IP="${HOST_IP:-172.31.251.1}"
SERVER_IP="${SERVER_IP:-172.31.251.2}"
LOADGEN_IP="${LOADGEN_IP:-172.31.251.3}"
NET_PREFIX="${NET_PREFIX:-24}"
SERVER_MAC="${SERVER_MAC:-06:00:ac:1f:fb:02}"
LOADGEN_MAC="${LOADGEN_MAC:-06:00:ac:1f:fb:03}"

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

SERVER_FC_VCPUS="${SERVER_FC_VCPUS:-8}"
SERVER_FC_MEMORY_MB="${SERVER_FC_MEMORY_MB:-512}"
SERVER_FC_VCPU_CORES="${SERVER_FC_VCPU_CORES:-16-23}"
SERVER_FC_SERVICE_CORES="${SERVER_FC_SERVICE_CORES:-8-9}"
SERVER_FC_CORES="${SERVER_FC_CORES:-${SERVER_FC_VCPU_CORES},${SERVER_FC_SERVICE_CORES}}"
LOADGEN_FC_VCPUS="${LOADGEN_FC_VCPUS:-4}"
LOADGEN_FC_MEMORY_MB="${LOADGEN_FC_MEMORY_MB:-1024}"
LOADGEN_FC_VCPU_CORES="${LOADGEN_FC_VCPU_CORES:-24-27}"
LOADGEN_FC_SERVICE_CORES="${LOADGEN_FC_SERVICE_CORES:-10-11}"
LOADGEN_FC_CORES="${LOADGEN_FC_CORES:-${LOADGEN_FC_VCPU_CORES},${LOADGEN_FC_SERVICE_CORES}}"
FC_BOOT_TIMEOUT_SECONDS="${FC_BOOT_TIMEOUT_SECONDS:-60}"
FC_LOADGEN_TIMEOUT_SECONDS="${FC_LOADGEN_TIMEOUT_SECONDS:-300}"
FC_MEMCACHED_ROOTFS_MB="${FC_MEMCACHED_ROOTFS_MB:-1024}"

PORT="${PORT:-11211}"
PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-16}"
LOCAL_PORT_BASE="${LOCAL_PORT_BASE:-}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
RATE_RPS="${RATE_RPS:-100000}"
RATE_PHASES="${RATE_PHASES:-}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-1024}"
SERVER_THREADS="${SERVER_THREADS:-${SERVER_FC_VCPUS}}"
GUEST_DRIVER_CPUS="${GUEST_DRIVER_CPUS:-0-$((LOADGEN_FC_VCPUS - 1))}"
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

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}/raw"

tcp_open() {
  local host="$1"
  local port="$2"
  # shellcheck disable=SC2016
  timeout 0.2 bash -c 'exec 3<>"/dev/tcp/${1}/${2}"' _ "${host}" "${port}" >/dev/null 2>&1
}

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local pid="$3"
  local serial_log="$4"
  local stderr_log="$5"
  local deadline=$((SECONDS + FC_BOOT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if tcp_open "${host}" "${port}"; then
      return 0
    fi
    if ! kill -0 "${pid}" >/dev/null 2>&1; then
      sed 's/^/[firecracker-serial] /' "${serial_log}" >&2 || true
      sed 's/^/[firecracker-stderr] /' "${stderr_log}" >&2 || true
      die "Firecracker VM exited before ${host}:${port} accepted TCP connections"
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
  local pid="$1"
  local vcpus="$2"
  local vcpu_cores_csv="$3"
  local service_cores_csv="$4"
  local affinity_log="$5"
  if [[ -z "${vcpu_cores_csv}" && -z "${service_cores_csv}" ]]; then
    return 0
  fi

  local -a vcpu_cores=()
  if [[ -n "${vcpu_cores_csv}" ]]; then
    mapfile -t vcpu_cores < <(expand_cpu_list "${vcpu_cores_csv}")
    [[ "${#vcpu_cores[@]}" -gt 0 ]] || die "vcpu core list did not expand to any CPUs: ${vcpu_cores_csv}"
  fi

  : >"${affinity_log}"
  local deadline=$((SECONDS + 5))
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
      elif [[ -n "${service_cores_csv}" ]]; then
        taskset -pc "${service_cores_csv}" "${tid}" >>"${affinity_log}" 2>&1 || true
      fi
    done < <(ps -T -p "${pid}" -o tid=,comm= 2>/dev/null || true)

    if (( found_vcpus >= vcpus )); then
      return 0
    fi
    sleep 0.02
  done
  note "warning: timed out before all Firecracker vCPU threads were visible for pid=${pid}"
}

apply_tap_tuning() {
  local tap="$1"
  local prefix="$2"
  ip -details link show "${tap}" >"${OUT_ROOT}/${prefix}-tap-link-before.txt" 2>&1 || true
  tc qdisc show dev "${tap}" >"${OUT_ROOT}/${prefix}-tap-qdisc-before.txt" 2>&1 || true
  ethtool -k "${tap}" >"${OUT_ROOT}/${prefix}-tap-ethtool-before.txt" 2>&1 || true

  if [[ "${TAP_TXQUEUELEN}" != "default" ]]; then
    sudo ip link set dev "${tap}" txqueuelen "${TAP_TXQUEUELEN}"
  fi
  sudo ip link set "${tap}" up

  if [[ "${TAP_QDISC}" != "default" ]]; then
    sudo tc qdisc replace dev "${tap}" root "${TAP_QDISC}"
  fi

  if [[ -n "${TAP_ETHTOOL_FEATURES}" ]]; then
    local -a ethtool_features=()
    # shellcheck disable=SC2206
    ethtool_features=(${TAP_ETHTOOL_FEATURES})
    if ! { sudo ethtool -K "${tap}" "${ethtool_features[@]}"; } \
      >"${OUT_ROOT}/${prefix}-tap-ethtool-set.log" 2>&1; then
      cat "${OUT_ROOT}/${prefix}-tap-ethtool-set.log" >&2 || true
      if [[ "${TAP_ETHTOOL_STRICT}" == "1" ]]; then
        die "failed to apply TAP ethtool features to ${tap}"
      fi
      note "warning: failed to apply some TAP ethtool features to ${tap}; continuing"
    fi
  fi

  ip -details link show "${tap}" >"${OUT_ROOT}/${prefix}-tap-link-after.txt" 2>&1 || true
  tc qdisc show dev "${tap}" >"${OUT_ROOT}/${prefix}-tap-qdisc-after.txt" 2>&1 || true
  ethtool -k "${tap}" >"${OUT_ROOT}/${prefix}-tap-ethtool-after.txt" 2>&1 || true
}

ensure_bridge_forward_rule() {
  if sudo iptables -C FORWARD -i "${BRIDGE_NAME}" -o "${BRIDGE_NAME}" -j ACCEPT \
    >/dev/null 2>&1; then
    return 0
  fi
  sudo iptables -I FORWARD 1 -i "${BRIDGE_NAME}" -o "${BRIDGE_NAME}" -j ACCEPT
  BRIDGE_FORWARD_RULE_INSTALLED=1
}

ensure_physdev_forward_rule() {
  local in_tap="$1"
  local out_tap="$2"
  local flag_name="$3"
  if sudo iptables -m physdev -C FORWARD --physdev-is-bridged \
    --physdev-in "${in_tap}" --physdev-out "${out_tap}" -j ACCEPT \
    >/dev/null 2>&1; then
    return 0
  fi
  if sudo iptables -I FORWARD 1 -m physdev --physdev-is-bridged \
    --physdev-in "${in_tap}" --physdev-out "${out_tap}" -j ACCEPT \
    >/dev/null 2>&1; then
    printf -v "${flag_name}" '%s' 1
  else
    note "warning: unable to install physdev bridge forward rule ${in_tap}->${out_tap}; relying on bridge-interface FORWARD rule"
  fi
}

install_bridge_forward_rules() {
  if [[ "${FC_INSTALL_BRIDGE_FORWARD_RULES:-1}" == "0" ]]; then
    return 0
  fi
  ensure_bridge_forward_rule
  ensure_physdev_forward_rule "${SERVER_TAP}" "${LOADGEN_TAP}" SERVER_TO_LOADGEN_RULE_INSTALLED
  ensure_physdev_forward_rule "${LOADGEN_TAP}" "${SERVER_TAP}" LOADGEN_TO_SERVER_RULE_INSTALLED
}

setup_bridge_and_taps() {
  for dev in "${BRIDGE_NAME}" "${SERVER_TAP}" "${LOADGEN_TAP}"; do
    if ip link show "${dev}" >/dev/null 2>&1; then
      die "network device ${dev} already exists; remove it or override the name"
    fi
  done

  note "creating bridge ${BRIDGE_NAME} with TAPs ${SERVER_TAP}, ${LOADGEN_TAP}"
  sudo ip link add name "${BRIDGE_NAME}" type bridge
  BRIDGE_CREATED=1
  sudo ip addr add "${HOST_IP}/${NET_PREFIX}" dev "${BRIDGE_NAME}"
  sudo ip link set "${BRIDGE_NAME}" up

  sudo ip tuntap add dev "${SERVER_TAP}" mode tap user "$(id -un)"
  SERVER_TAP_CREATED=1
  sudo ip link set "${SERVER_TAP}" master "${BRIDGE_NAME}"
  apply_tap_tuning "${SERVER_TAP}" "server"

  sudo ip tuntap add dev "${LOADGEN_TAP}" mode tap user "$(id -un)"
  LOADGEN_TAP_CREATED=1
  sudo ip link set "${LOADGEN_TAP}" master "${BRIDGE_NAME}"
  apply_tap_tuning "${LOADGEN_TAP}" "loadgen"
  install_bridge_forward_rules

  ip -details link show "${BRIDGE_NAME}" >"${OUT_ROOT}/bridge-link.txt" 2>&1 || true
  bridge link show >"${OUT_ROOT}/bridge-members.txt" 2>&1 || true
}

write_run_env() {
  {
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'server_ip=%s\n' "${SERVER_IP}"
    printf 'loadgen_ip=%s\n' "${LOADGEN_IP}"
    printf 'port=%s\n' "${PORT}"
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
    printf 'server_fc_vcpus=%s\n' "${SERVER_FC_VCPUS}"
    printf 'server_fc_memory_mb=%s\n' "${SERVER_FC_MEMORY_MB}"
    printf 'server_fc_cores=%s\n' "${SERVER_FC_CORES}"
    printf 'server_fc_vcpu_cores=%s\n' "${SERVER_FC_VCPU_CORES:-disabled}"
    printf 'server_fc_service_cores=%s\n' "${SERVER_FC_SERVICE_CORES:-disabled}"
    printf 'loadgen_fc_vcpus=%s\n' "${LOADGEN_FC_VCPUS}"
    printf 'loadgen_fc_memory_mb=%s\n' "${LOADGEN_FC_MEMORY_MB}"
    printf 'loadgen_fc_cores=%s\n' "${LOADGEN_FC_CORES}"
    printf 'loadgen_fc_vcpu_cores=%s\n' "${LOADGEN_FC_VCPU_CORES:-disabled}"
    printf 'loadgen_fc_service_cores=%s\n' "${LOADGEN_FC_SERVICE_CORES:-disabled}"
    printf 'guest_driver_cpus=%s\n' "${GUEST_DRIVER_CPUS}"
    printf 'bridge_name=%s\n' "${BRIDGE_NAME}"
    printf 'server_tap=%s\n' "${SERVER_TAP}"
    printf 'loadgen_tap=%s\n' "${LOADGEN_TAP}"
    printf 'tap_tuning_preset=%s\n' "${TAP_TUNING_PRESET}"
    printf 'tap_txqueuelen=%s\n' "${TAP_TXQUEUELEN}"
    printf 'tap_qdisc=%s\n' "${TAP_QDISC}"
    printf 'tap_ethtool_features=%s\n' "${TAP_ETHTOOL_FEATURES:-disabled}"
    printf 'install_bridge_forward_rules=%s\n' "${FC_INSTALL_BRIDGE_FORWARD_RULES:-1}"
    printf 'host_ip=%s\n' "${HOST_IP}"
    printf 'net_prefix=%s\n' "${NET_PREFIX}"
    printf 'server_threads=%s\n' "${SERVER_THREADS}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
    memcached_server_run_env
    printf 'server_timing=%s\n' "${SERVER_TIMING}"
    printf 'server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE}"
    printf 'server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ}"
  } >"${OUT_ROOT}/run.env"
}

write_firecracker_config() {
  local role="$1"
  local config="$2"
  local rootfs="$3"
  local guest_ip="$4"
  local guest_mac="$5"
  local tap="$6"
  local vcpus="$7"
  local memory_mb="$8"
  local log_path="$9"
  local metrics_path="${10}"

  local boot_args
  boot_args="root=/dev/vda rw console=ttyS0 panic=1 reboot=k quiet pci=off init=/init"
  boot_args+=" fc_memcached_role=${role}"
  boot_args+=" fc_memcached_guest_ip=${guest_ip}"
  boot_args+=" fc_memcached_server_ip=${SERVER_IP}"
  boot_args+=" fc_memcached_prefix=${NET_PREFIX}"
  boot_args+=" fc_memcached_port=${PORT}"
  boot_args+=" fc_memcached_cache_mb=${CACHE_MB}"
  boot_args+=" fc_memcached_threads=${SERVER_THREADS}"
  boot_args+=" fc_memcached_max_connections=${MAX_CONNECTIONS}"
  boot_args+=" fc_memcached_guest_loopback=0"
  boot_args+=" fc_memcached_guest_memcached_cpus=0-$((SERVER_FC_VCPUS - 1))"
  boot_args+=" fc_memcached_guest_driver_cpus=${GUEST_DRIVER_CPUS}"
  boot_args+=" fc_memcached_driver_rate_rps=${RATE_RPS}"
  boot_args+=" fc_memcached_driver_rate_phases=${RATE_PHASES}"
  boot_args+=" fc_memcached_driver_duration=${DURATION}"
  boot_args+=" fc_memcached_driver_connections=${CONNECTIONS}"
  boot_args+=" fc_memcached_driver_local_port_base=${LOCAL_PORT_BASE}"
  boot_args+=" fc_memcached_driver_pipeline_window=${PIPELINE_WINDOW}"
  boot_args+=" fc_memcached_driver_profile=${PROFILE}"
  boot_args+=" fc_memcached_driver_keyspace=${KEYSPACE}"
  boot_args+=" fc_memcached_driver_value_bytes=${VALUE_BYTES}"
  boot_args+=" fc_memcached_driver_warmup_ops=${WARMUP_OPS}"
  boot_args+=" fc_memcached_driver_seed=${SEED}"
  boot_args+=" fc_memcached_backend_label=firecracker-two-vm$(memcached_server_suffix)"
  boot_args+="$(memcached_server_boot_args)"
  boot_args+=" fc_memcached_server_timing=${SERVER_TIMING}"
  boot_args+=" fc_memcached_server_timing_rx_source=${SERVER_TIMING_RX_SOURCE}"
  if [[ "${SERVER_TIMING}" == "1" ]]; then
    boot_args+=" fc_memcached_driver_server_tsc_khz=${SERVER_TIMING_TSC_KHZ}"
  else
    boot_args+=" fc_memcached_driver_server_tsc_khz=0"
  fi

  cat >"${config}" <<EOF
{
  "boot-source": {
    "kernel_image_path": "${FIRECRACKER_KERNEL}",
    "boot_args": "${boot_args}"
  },
  "drives": [
    {
      "drive_id": "rootfs",
      "path_on_host": "${rootfs}",
      "is_root_device": true,
      "is_read_only": false
    }
  ],
  "network-interfaces": [
    {
      "iface_id": "net0",
      "guest_mac": "${guest_mac}",
      "host_dev_name": "${tap}"
    }
  ],
  "machine-config": {
    "vcpu_count": ${vcpus},
    "mem_size_mib": ${memory_mb},
    "smt": false
  },
  "logger": {
    "log_path": "${log_path}",
    "level": "Info",
    "show_level": true,
    "show_log_origin": true
  },
  "metrics": {
    "metrics_path": "${metrics_path}"
  }
}
EOF
}

wait_for_loadgen_exit() {
  local deadline=$((SECONDS + FC_LOADGEN_TIMEOUT_SECONDS))
  while kill -0 "${LOADGEN_PID}" >/dev/null 2>&1; do
    local fc_state
    fc_state="$(ps -p "${LOADGEN_PID}" -o stat= 2>/dev/null | tr -d '[:space:]' || true)"
    if [[ -z "${fc_state}" || "${fc_state}" == Z* ]]; then
      break
    fi
    if grep -q 'reboot: System halted' "${LOADGEN_SERIAL_LOG}" 2>/dev/null; then
      break
    fi
    if (( SECONDS >= deadline )); then
      sed 's/^/[loadgen-serial] /' "${LOADGEN_SERIAL_LOG}" >&2 || true
      sed 's/^/[loadgen-stderr] /' "${LOADGEN_STDERR}" >&2 || true
      die "timed out waiting for loadgen VM after ${FC_LOADGEN_TIMEOUT_SECONDS}s"
    fi
    sleep 1
  done

  if kill -0 "${LOADGEN_PID}" >/dev/null 2>&1; then
    kill "${LOADGEN_PID}" >/dev/null 2>&1 || true
  fi
  wait "${LOADGEN_PID}" >/dev/null 2>&1 || true
  LOADGEN_PID=""
}

extract_loadgen_results() {
  if ! command -v debugfs >/dev/null 2>&1; then
    die "debugfs required to extract loadgen results from ${LOADGEN_ROOTFS}"
  fi
  debugfs -R "dump /results/driver/summary.json ${DRIVER_OUT}/summary.json" "${LOADGEN_ROOTFS}" \
    >"${OUT_ROOT}/debugfs-summary.log" 2>&1 || {
      sed 's/^/[loadgen-serial] /' "${LOADGEN_SERIAL_LOG}" >&2 || true
      sed 's/^/[debugfs] /' "${OUT_ROOT}/debugfs-summary.log" >&2 || true
      die "failed to extract loadgen summary from rootfs"
    }
  debugfs -R "dump /results/driver/raw/latency.csv ${DRIVER_OUT}/raw/latency.csv" "${LOADGEN_ROOTFS}" \
    >"${OUT_ROOT}/debugfs-latency.log" 2>&1 || true

  if [[ ! -s "${DRIVER_OUT}/summary.json" ]]; then
    sed 's/^/[loadgen-serial] /' "${LOADGEN_SERIAL_LOG}" >&2 || true
    die "loadgen did not produce summary.json"
  fi
  if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
    die "loadgen driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
  fi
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

note "building Firecracker rootfs with memcached and load generator"
env \
  FC_MEMCACHED_ROOTFS_MB="${FC_MEMCACHED_ROOTFS_MB}" \
  "$(memcached_server_rootfs_env "${SERVER_BIN}")" \
  MEMCACHED_DRIVER_BIN="${DRIVER_BIN}" \
  "${SCRIPT_DIR}/scripts/build-rootfs.sh" "${BASE_ROOTFS}" >"${OUT_ROOT}/rootfs.path"
cp --reflink=auto "${BASE_ROOTFS}" "${SERVER_ROOTFS}"
cp --reflink=auto "${BASE_ROOTFS}" "${LOADGEN_ROOTFS}"

if tcp_open "${SERVER_IP}" "${PORT}"; then
  die "TCP ${SERVER_IP}:${PORT} is already listening before Firecracker boot"
fi

write_run_env
setup_bridge_and_taps
write_firecracker_config server "${SERVER_CONFIG}" "${SERVER_ROOTFS}" "${SERVER_IP}" "${SERVER_MAC}" \
  "${SERVER_TAP}" "${SERVER_FC_VCPUS}" "${SERVER_FC_MEMORY_MB}" "${SERVER_FC_LOG}" "${SERVER_METRICS}"
write_firecracker_config loadgen "${LOADGEN_CONFIG}" "${LOADGEN_ROOTFS}" "${LOADGEN_IP}" "${LOADGEN_MAC}" \
  "${LOADGEN_TAP}" "${LOADGEN_FC_VCPUS}" "${LOADGEN_FC_MEMORY_MB}" "${LOADGEN_FC_LOG}" "${LOADGEN_METRICS}"

note "starting Firecracker server VM on cores ${SERVER_FC_CORES}"
set +e
taskset -c "${SERVER_FC_CORES}" \
  "${FIRECRACKER_BIN}" --no-api --config-file "${SERVER_CONFIG}" \
  >"${SERVER_SERIAL_LOG}" 2>"${SERVER_STDERR}" &
SERVER_PID=$!
set -e
pin_firecracker_threads "${SERVER_PID}" "${SERVER_FC_VCPUS}" "${SERVER_FC_VCPU_CORES}" \
  "${SERVER_FC_SERVICE_CORES}" "${OUT_ROOT}/server-firecracker-affinity.log"

wait_for_tcp "${SERVER_IP}" "${PORT}" "${SERVER_PID}" "${SERVER_SERIAL_LOG}" "${SERVER_STDERR}" || {
  sed 's/^/[server-serial] /' "${SERVER_SERIAL_LOG}" >&2 || true
  sed 's/^/[server-stderr] /' "${SERVER_STDERR}" >&2 || true
  die "timed out waiting for memcached at ${SERVER_IP}:${PORT}"
}

note "starting Firecracker loadgen VM on cores ${LOADGEN_FC_CORES}"
set +e
taskset -c "${LOADGEN_FC_CORES}" \
  "${FIRECRACKER_BIN}" --no-api --config-file "${LOADGEN_CONFIG}" \
  >"${LOADGEN_SERIAL_LOG}" 2>"${LOADGEN_STDERR}" &
LOADGEN_PID=$!
set -e
pin_firecracker_threads "${LOADGEN_PID}" "${LOADGEN_FC_VCPUS}" "${LOADGEN_FC_VCPU_CORES}" \
  "${LOADGEN_FC_SERVICE_CORES}" "${OUT_ROOT}/loadgen-firecracker-affinity.log"

wait_for_loadgen_exit
extract_loadgen_results

note "result directory: ${OUT_ROOT}"
