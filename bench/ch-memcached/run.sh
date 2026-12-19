#!/usr/bin/env bash
# Cloud Hypervisor upstream memcached baseline driven by the shared workload driver.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[ch-memcached]"
CH_PID=""
VHOST_USER_NET_PID=""
TAP_CREATED=0

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

default_ch_bin() {
  local vendored="${REPO_ROOT}/deps/cloud-hypervisor/target/release/cloud-hypervisor"
  if [[ -x "${vendored}" ]]; then
    printf '%s\n' "${vendored}"
  elif command -v cloud-hypervisor >/dev/null 2>&1; then
    command -v cloud-hypervisor
  else
    printf '%s\n' "${vendored}"
  fi
}

default_vhost_user_net_bin() {
  local vendored="${REPO_ROOT}/deps/cloud-hypervisor/target/release/vhost_user_net"
  if [[ -x "${vendored}" ]]; then
    printf '%s\n' "${vendored}"
  elif command -v vhost_user_net >/dev/null 2>&1; then
    command -v vhost_user_net
  else
    printf '%s\n' "${vendored}"
  fi
}

default_ch_vhost_hugepages() {
  awk '/^HugePages_Free:/ { print ($2 > 0) ? 1 : 0; found = 1 } END { if (!found) print 0 }' /proc/meminfo
}

cleanup() {
  local rc=$?
  if [[ -n "${VHOST_USER_NET_PID}" ]]; then
    terminate_child "${VHOST_USER_NET_PID}"
  fi
  if [[ -n "${CH_PID}" ]]; then
    terminate_child "${CH_PID}"
  fi
  if [[ "${TAP_CREATED}" -eq 1 ]]; then
    sudo ip link del "${TAP_NAME}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}

terminate_child() {
  local pid="$1"
  local i
  kill "${pid}" >/dev/null 2>&1 || true
  for i in {1..20}; do
    if ! kill -0 "${pid}" >/dev/null 2>&1; then
      wait "${pid}" >/dev/null 2>&1 || true
      return
    fi
    sleep 0.1
  done
  kill -KILL "${pid}" >/dev/null 2>&1 || true
  wait "${pid}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/ch-memcached/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
ROOTFS="${ROOTFS:-${SCRIPT_DIR}/target/rootfs.ext4}"
SERIAL_LOG="${OUT_ROOT}/serial.log"
CH_STDERR="${OUT_ROOT}/cloud-hypervisor.stderr.log"
CH_LOG="${OUT_ROOT}/cloud-hypervisor.stdout.log"
CH_CMDLINE_LOG="${OUT_ROOT}/cloud-hypervisor.cmdline"
CH_SOCKET_DIR="${CH_SOCKET_DIR:-/tmp}"
CH_SOCKET_TAG="${CH_SOCKET_TAG:-$(printf '%s' "${OUT_ROOT}" | sha256sum | awk '{print substr($1, 1, 16)}')}"
API_SOCKET="${API_SOCKET:-${CH_SOCKET_DIR}/hf-ch-${CH_SOCKET_TAG}.api.sock}"
CH_BIN="${CH_BIN:-$(default_ch_bin)}"
CH_KERNEL="${CH_KERNEL:-${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing}"
CH_DISK_IMAGE_TYPE="${CH_DISK_IMAGE_TYPE:-raw}"

CH_NET_MODE="${CH_NET_MODE:-tap}"
case "${CH_NET_MODE}" in
  tap|virtio-net|virtio_net)
    CH_NET_MODE="tap"
    ;;
  vhost|vhost-net|vhost_net|vhost-user|vhost_user|vhost-user-net|vhost_user_net)
    CH_NET_MODE="vhost-user-net"
    ;;
  *)
    die "unsupported CH_NET_MODE=${CH_NET_MODE}; expected tap or vhost-user-net"
    ;;
esac

TAP_NAME="${TAP_NAME:-chmc$(id -u)}"
HOST_IP="${HOST_IP:-172.31.252.1}"
GUEST_IP="${GUEST_IP:-172.31.252.2}"
NET_PREFIX="${NET_PREFIX:-30}"
GUEST_MAC="${GUEST_MAC:-06:00:ac:1f:fc:02}"
TAP_TUNING_PRESET="${TAP_TUNING_PRESET:-stock}"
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

CH_VCPUS="${CH_VCPUS:-8}"
CH_MAX_VCPUS="${CH_MAX_VCPUS:-${CH_VCPUS}}"
CH_MEMORY_MB="${CH_MEMORY_MB:-512}"
CH_CORES="${CH_CORES:-0-7}"
CH_VCPU_CORES="${CH_VCPU_CORES:-}"
CH_SERVICE_CORES="${CH_SERVICE_CORES:-}"
CH_BOOT_TIMEOUT_SECONDS="${CH_BOOT_TIMEOUT_SECONDS:-60}"
CH_READY_FILE="${CH_READY_FILE:-}"
CH_START_FILE="${CH_START_FILE:-}"
CH_STARTED_FILE="${CH_STARTED_FILE:-}"
CH_START_TIMEOUT_SECONDS="${CH_START_TIMEOUT_SECONDS:-120}"
CH_START_POLL_SEC="${CH_START_POLL_SEC:-0.05}"
CH_REBUILD_ROOTFS="${CH_REBUILD_ROOTFS:-1}"
CH_ONLINE_HOTPLUG_CPUS="${CH_ONLINE_HOTPLUG_CPUS:-0}"

[[ "${CH_VCPUS}" =~ ^[1-9][0-9]*$ ]] || die "CH_VCPUS must be a positive integer"
[[ "${CH_MAX_VCPUS}" =~ ^[1-9][0-9]*$ ]] || die "CH_MAX_VCPUS must be a positive integer"
(( CH_MAX_VCPUS >= CH_VCPUS )) || die "CH_MAX_VCPUS must be >= CH_VCPUS"

if [[ -n "${CH_NET_QUEUES:-}" ]]; then
  CH_NET_QUEUES="${CH_NET_QUEUES}"
elif [[ "${CH_NET_MODE}" == "vhost-user-net" ]]; then
  CH_NET_QUEUES="$((CH_VCPUS * 2))"
else
  CH_NET_QUEUES="2"
fi
if [[ -n "${CH_NET_QUEUE_SIZE:-}" ]]; then
  CH_NET_QUEUE_SIZE="${CH_NET_QUEUE_SIZE}"
elif [[ "${CH_NET_MODE}" == "vhost-user-net" ]]; then
  CH_NET_QUEUE_SIZE="1024"
else
  CH_NET_QUEUE_SIZE="256"
fi
CH_NET_OFFLOAD_TSO="${CH_NET_OFFLOAD_TSO:-on}"
CH_NET_OFFLOAD_UFO="${CH_NET_OFFLOAD_UFO:-on}"
CH_NET_OFFLOAD_CSUM="${CH_NET_OFFLOAD_CSUM:-on}"

CH_VHOST_USER_NET_BIN="${CH_VHOST_USER_NET_BIN:-$(default_vhost_user_net_bin)}"
CH_VHOST_SOCKET="${CH_VHOST_SOCKET:-${CH_SOCKET_DIR}/hf-ch-${CH_SOCKET_TAG}.vhu.sock}"
CH_VHOST_USER_NET_LOG="${CH_VHOST_USER_NET_LOG:-${OUT_ROOT}/vhost-user-net.log}"
CH_VHOST_HUGEPAGES="${CH_VHOST_HUGEPAGES:-$(default_ch_vhost_hugepages)}"
CH_VHOST_BACKEND_CORES="${CH_VHOST_BACKEND_CORES:-${CH_SERVICE_CORES}}"
CH_VHOST_MODE="${CH_VHOST_MODE:-client}"
case "${CH_VHOST_MODE}" in
  client) CH_VHOST_BACKEND_CLIENT="${CH_VHOST_BACKEND_CLIENT:-off}" ;;
  server) CH_VHOST_BACKEND_CLIENT="${CH_VHOST_BACKEND_CLIENT:-on}" ;;
  *) die "unsupported CH_VHOST_MODE=${CH_VHOST_MODE}; expected client or server" ;;
esac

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
THREADS="${THREADS:-${CH_VCPUS}}"
GUEST_MEMCACHED_CPUS="${GUEST_MEMCACHED_CPUS:-0-7}"
SERVER_TIMING="${SERVER_TIMING:-${CH_MEMCACHED_SERVER_TIMING:-1}}"
SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE:-${CH_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
SERVER_TIMING_TSC_KHZ="${SERVER_TIMING_TSC_KHZ:-1000000}"
case "${SERVER_TIMING_RX_SOURCE}" in
  event|libevent|event-ready) SERVER_TIMING_RX_SOURCE="event" ;;
  socket|sockstamp|siocgstampns) SERVER_TIMING_RX_SOURCE="socket" ;;
  kernel|kernel-ready|read-ready|socket-ready) SERVER_TIMING_RX_SOURCE="kernel" ;;
  *) die "unsupported SERVER_TIMING_RX_SOURCE=${SERVER_TIMING_RX_SOURCE}; expected kernel, event, or socket" ;;
esac
if [[ -n "${BACKEND_LABEL:-}" ]]; then
  DRIVER_BACKEND_LABEL="${BACKEND_LABEL}"
else
  DRIVER_BACKEND_LABEL="cloud-hypervisor-${CH_NET_MODE}"
fi
DRIVER_AFFINITY_CORES="$(bench_resolve_driver_cores DRIVER_AFFINITY_CORES "${CH_VCPU_CORES:-${CH_CORES}}")"
# Where the load driver runs (scripts/testbed.sh, eval/common/testbeds/).
# shellcheck source=../../scripts/testbed.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/scripts/testbed.sh"
testbed_load
testbed_map_server_cpus CH_CORES CH_VCPU_CORES CH_SERVICE_CORES CH_VHOST_BACKEND_CORES
DRIVER_AFFINITY_CORES="$(testbed_driver_cores "${DRIVER_AFFINITY_CORES}")"

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}"
testbed_preflight_kernel_net "${HOST_IP}" "${NET_PREFIX}" "${OUT_ROOT}"

[[ "${CH_NET_QUEUES}" =~ ^[1-9][0-9]*$ ]] || die "CH_NET_QUEUES must be a positive integer"
[[ "${CH_NET_QUEUE_SIZE}" =~ ^[1-9][0-9]*$ ]] || die "CH_NET_QUEUE_SIZE must be a positive integer"
if (( CH_NET_QUEUES < 2 || CH_NET_QUEUES % 2 != 0 )); then
  die "CH_NET_QUEUES must be an even integer >= 2"
fi
if (( CH_NET_QUEUES / 2 > CH_VCPUS )); then
  die "CH_NET_QUEUES/2 must be <= CH_VCPUS for Cloud Hypervisor net queue validation"
fi

prefix_to_netmask() {
  python3 - "$1" <<'PY'
import ipaddress
import sys

prefix = int(sys.argv[1])
print(ipaddress.IPv4Network(f"0.0.0.0/{prefix}").netmask)
PY
}

NET_MASK="${NET_MASK:-$(prefix_to_netmask "${NET_PREFIX}")}"

tcp_open() {
  local host="$1"
  local port="$2"
  testbed_tcp_open "${host}" "${port}"
}

process_running() {
  local pid="$1"
  local state
  state="$(ps -p "${pid}" -o stat= 2>/dev/null | tr -d '[:space:]' || true)"
  [[ -n "${state}" && "${state}" != Z* ]]
}

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local deadline=$((SECONDS + CH_BOOT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if tcp_open "${host}" "${port}"; then
      return 0
    fi
    if [[ -n "${CH_PID}" ]] && ! process_running "${CH_PID}"; then
      sed 's/^/[ch-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[ch-stderr] /' "${CH_STDERR}" >&2 || true
      if [[ -s "${CH_VHOST_USER_NET_LOG}" ]]; then
        sed 's/^/[vhost-user-net] /' "${CH_VHOST_USER_NET_LOG}" >&2 || true
      fi
      die "Cloud Hypervisor exited before memcached accepted TCP connections"
    fi
    if [[ -n "${VHOST_USER_NET_PID}" ]] && ! process_running "${VHOST_USER_NET_PID}"; then
      sed 's/^/[vhost-user-net] /' "${CH_VHOST_USER_NET_LOG}" >&2 || true
      die "vhost-user-net backend exited before memcached accepted TCP connections"
    fi
    sleep 0.05
  done
  return 1
}

wait_for_socket() {
  local path="$1"
  local timeout_s="$2"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    if [[ -S "${path}" || -e "${path}" ]]; then
      return 0
    fi
    if [[ -n "${CH_PID}" ]] && ! process_running "${CH_PID}"; then
      sed 's/^/[ch-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[ch-stderr] /' "${CH_STDERR}" >&2 || true
      die "Cloud Hypervisor exited before creating vhost-user socket ${path}"
    fi
    sleep 0.05
  done
  return 1
}

signal_ready_and_wait_for_start() {
  if [[ -n "${CH_READY_FILE}" ]]; then
    mkdir -p "$(dirname "${CH_READY_FILE}")"
    {
      printf 'ready_at_epoch=%s\n' "$(date +%s)"
      printf 'cloud_hypervisor_pid=%s\n' "${CH_PID}"
      printf 'driver_addr=%s\n' "${DRIVER_ADDR}"
      printf 'ch_net_mode=%s\n' "${CH_NET_MODE}"
      printf 'api_socket=%s\n' "${API_SOCKET}"
      printf 'vhost_socket=%s\n' "${CH_VHOST_SOCKET}"
    } >"${CH_READY_FILE}"
    note "wrote ready barrier ${CH_READY_FILE}"
  fi

  if [[ -z "${CH_START_FILE}" ]]; then
    return 0
  fi

  note "waiting for start barrier ${CH_START_FILE}"
  local deadline=$((SECONDS + CH_START_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if [[ -e "${CH_START_FILE}" ]]; then
      return 0
    fi
    if [[ -n "${CH_PID}" ]] && ! process_running "${CH_PID}"; then
      sed 's/^/[ch-serial] /' "${SERIAL_LOG}" >&2 || true
      sed 's/^/[ch-stderr] /' "${CH_STDERR}" >&2 || true
      die "Cloud Hypervisor exited before start barrier"
    fi
    sleep "${CH_START_POLL_SEC}"
  done
  die "timed out waiting for start barrier ${CH_START_FILE}"
}

signal_driver_started() {
  local driver_pid="$1"
  if [[ -z "${CH_STARTED_FILE}" ]]; then
    return 0
  fi
  mkdir -p "$(dirname "${CH_STARTED_FILE}")"
  {
    printf 'started_at_epoch=%s\n' "$(date +%s.%N)"
    printf 'start_file=%s\n' "${CH_START_FILE}"
    printf 'driver_pid=%s\n' "${driver_pid}"
  } >"${CH_STARTED_FILE}"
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
    printf 'cloud_hypervisor_bin=%s\n' "${CH_BIN}"
    printf 'cloud_hypervisor_kernel=%s\n' "${CH_KERNEL}"
    printf 'cloud_hypervisor_disk_image_type=%s\n' "${CH_DISK_IMAGE_TYPE}"
    printf 'cloud_hypervisor_vcpus=%s\n' "${CH_VCPUS}"
    printf 'cloud_hypervisor_max_vcpus=%s\n' "${CH_MAX_VCPUS}"
    printf 'cloud_hypervisor_memory_mb=%s\n' "${CH_MEMORY_MB}"
    printf 'cloud_hypervisor_cores=%s\n' "${CH_CORES}"
    printf 'cloud_hypervisor_vcpu_cores=%s\n' "${CH_VCPU_CORES:-disabled}"
    printf 'cloud_hypervisor_service_cores=%s\n' "${CH_SERVICE_CORES:-disabled}"
    printf 'cloud_hypervisor_ready_file=%s\n' "${CH_READY_FILE:-disabled}"
    printf 'cloud_hypervisor_start_file=%s\n' "${CH_START_FILE:-disabled}"
    printf 'cloud_hypervisor_started_file=%s\n' "${CH_STARTED_FILE:-disabled}"
    printf 'cloud_hypervisor_start_timeout_seconds=%s\n' "${CH_START_TIMEOUT_SECONDS}"
    printf 'cloud_hypervisor_api_socket=%s\n' "${API_SOCKET}"
    printf 'cloud_hypervisor_net_mode=%s\n' "${CH_NET_MODE}"
    printf 'cloud_hypervisor_online_hotplug_cpus=%s\n' "${CH_ONLINE_HOTPLUG_CPUS}"
    printf 'cloud_hypervisor_net_queues=%s\n' "${CH_NET_QUEUES}"
    printf 'cloud_hypervisor_net_queue_size=%s\n' "${CH_NET_QUEUE_SIZE}"
    printf 'cloud_hypervisor_net_offload_tso=%s\n' "${CH_NET_OFFLOAD_TSO}"
    printf 'cloud_hypervisor_net_offload_ufo=%s\n' "${CH_NET_OFFLOAD_UFO}"
    printf 'cloud_hypervisor_net_offload_csum=%s\n' "${CH_NET_OFFLOAD_CSUM}"
    printf 'cloud_hypervisor_vhost_user_net_bin=%s\n' "${CH_VHOST_USER_NET_BIN}"
    printf 'cloud_hypervisor_vhost_socket=%s\n' "${CH_VHOST_SOCKET}"
    printf 'cloud_hypervisor_vhost_hugepages=%s\n' "${CH_VHOST_HUGEPAGES}"
    printf 'cloud_hypervisor_vhost_mode=%s\n' "${CH_VHOST_MODE}"
    printf 'cloud_hypervisor_vhost_backend_client=%s\n' "${CH_VHOST_BACKEND_CLIENT}"
    printf 'cloud_hypervisor_vhost_backend_cores=%s\n' "${CH_VHOST_BACKEND_CORES:-disabled}"
    printf 'guest_memcached_cpus=%s\n' "${GUEST_MEMCACHED_CPUS}"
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
    printf 'net_mask=%s\n' "${NET_MASK}"
    printf 'threads=%s\n' "${THREADS}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
    printf 'server_timing=%s\n' "${SERVER_TIMING}"
    printf 'server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE}"
    printf 'server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ}"
    printf 'driver_backend_label=%s\n' "${DRIVER_BACKEND_LABEL}"
    testbed_metadata
  } >"${OUT_ROOT}/run.env"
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

pin_ch_threads() {
  if [[ -z "${CH_VCPU_CORES}" && -z "${CH_SERVICE_CORES}" ]]; then
    return 0
  fi

  local deadline=$((SECONDS + 5))
  local affinity_log="${OUT_ROOT}/cloud-hypervisor-affinity.log"
  local -a vcpu_cores=()
  if [[ -n "${CH_VCPU_CORES}" ]]; then
    mapfile -t vcpu_cores < <(expand_cpu_list "${CH_VCPU_CORES}")
    [[ "${#vcpu_cores[@]}" -gt 0 ]] || die "CH_VCPU_CORES did not expand to any CPUs"
  fi

  : >"${affinity_log}"
  while (( SECONDS < deadline )); do
    local found_vcpus=0
    while read -r tid comm rest; do
      [[ -n "${tid}" ]] || continue
      local name="${comm}${rest:+ ${rest}}"
      if [[ "${name}" =~ [Vv][Cc][Pp][Uu][^0-9]*([0-9]+) ]]; then
        found_vcpus=$((found_vcpus + 1))
        if [[ "${#vcpu_cores[@]}" -gt 0 ]]; then
          local vcpu_id="${BASH_REMATCH[1]}"
          local cpu="${vcpu_cores[$((vcpu_id % ${#vcpu_cores[@]}))]}"
          taskset -pc "${cpu}" "${tid}" >>"${affinity_log}" 2>&1 || true
        fi
      elif [[ -n "${CH_SERVICE_CORES}" ]]; then
        taskset -pc "${CH_SERVICE_CORES}" "${tid}" >>"${affinity_log}" 2>&1 || true
      fi
    done < <(ps -T -p "${CH_PID}" -o tid=,comm=,args= 2>/dev/null || true)

    if (( found_vcpus >= CH_VCPUS )); then
      note "applied Cloud Hypervisor thread affinity vcpu_cores=${CH_VCPU_CORES:-disabled} service_cores=${CH_SERVICE_CORES:-disabled}"
      return 0
    fi
    sleep 0.02
  done

  note "warning: timed out before all Cloud Hypervisor vCPU threads were visible for per-thread affinity"
}

setup_tap() {
  if ip link show "${TAP_NAME}" >/dev/null 2>&1; then
    die "TAP ${TAP_NAME} already exists; remove it or set TAP_NAME to a free interface"
  fi
  local conflicting_iface
  conflicting_iface="$(
    ip -o -4 addr show | awk -v cidr="${HOST_IP}/${NET_PREFIX}" -v tap="${TAP_NAME}" \
      '$4 == cidr && $2 != tap { print $2; exit }'
  )"
  if [[ -n "${conflicting_iface}" ]]; then
    die "HOST_IP ${HOST_IP}/${NET_PREFIX} is already configured on ${conflicting_iface}; remove the stale interface or choose a distinct HOST_IP/GUEST_IP pair"
  fi
  note "creating TAP ${TAP_NAME} host=${HOST_IP}/${NET_PREFIX} queue_pairs=$((CH_NET_QUEUES / 2))"
  local -a tap_flags=()
  if (( CH_NET_QUEUES / 2 > 1 )); then
    tap_flags+=(multi_queue)
  fi
  sudo ip tuntap add dev "${TAP_NAME}" mode tap user "$(id -un)" "${tap_flags[@]}"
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

build_ch_args() {
  local boot_args memory_spec net_spec
  boot_args="root=/dev/vda rw console=ttyS0 console=hvc0 panic=1 reboot=k quiet init=/init"
  boot_args+=" fc_memcached_guest_ip=${GUEST_IP}"
  boot_args+=" fc_memcached_prefix=${NET_PREFIX}"
  boot_args+=" fc_memcached_port=${PORT}"
  boot_args+=" fc_memcached_cache_mb=${CACHE_MB}"
  boot_args+=" fc_memcached_threads=${THREADS}"
  boot_args+=" fc_memcached_max_connections=${MAX_CONNECTIONS}"
  boot_args+=" fc_memcached_guest_memcached_cpus=${GUEST_MEMCACHED_CPUS}"
  boot_args+=" fc_memcached_backend_label=${DRIVER_BACKEND_LABEL}"
  boot_args+=" fc_memcached_server_timing=${SERVER_TIMING}"
  boot_args+=" fc_memcached_server_timing_rx_source=${SERVER_TIMING_RX_SOURCE}"
  boot_args+=" fc_memcached_online_hotplug_cpus=${CH_ONLINE_HOTPLUG_CPUS}"
  if [[ "${SERVER_TIMING}" == "1" ]]; then
    boot_args+=" fc_memcached_driver_server_tsc_khz=${SERVER_TIMING_TSC_KHZ}"
  else
    boot_args+=" fc_memcached_driver_server_tsc_khz=0"
  fi

  memory_spec="size=${CH_MEMORY_MB}M"
  if [[ "${CH_NET_MODE}" == "vhost-user-net" ]]; then
    memory_spec+=",shared=on"
    if [[ "${CH_VHOST_HUGEPAGES}" == "1" ]]; then
      memory_spec+=",hugepages=on"
    fi
    net_spec="mac=${GUEST_MAC},vhost_user=true,socket=${CH_VHOST_SOCKET},num_queues=${CH_NET_QUEUES},queue_size=${CH_NET_QUEUE_SIZE},vhost_mode=${CH_VHOST_MODE}"
  else
    net_spec="tap=${TAP_NAME},mac=${GUEST_MAC},num_queues=${CH_NET_QUEUES},queue_size=${CH_NET_QUEUE_SIZE},offload_tso=${CH_NET_OFFLOAD_TSO},offload_ufo=${CH_NET_OFFLOAD_UFO},offload_csum=${CH_NET_OFFLOAD_CSUM}"
  fi

  CH_ARGS=(
    --cpus "boot=${CH_VCPUS},max=${CH_MAX_VCPUS}"
    --memory "${memory_spec}"
    --kernel "${CH_KERNEL}"
    --cmdline "${boot_args}"
    --disk "path=${ROOTFS},image_type=${CH_DISK_IMAGE_TYPE}"
    --net "${net_spec}"
    --serial "file=${SERIAL_LOG}"
    --console off
    --api-socket "${API_SOCKET}"
  )
}

write_command_log() {
  {
    printf '%q ' "${CH_BIN}" "${CH_ARGS[@]}"
    printf '\n'
  } >"${CH_CMDLINE_LOG}"
}

start_vhost_user_net_backend() {
  [[ -x "${CH_VHOST_USER_NET_BIN}" ]] || die "vhost_user_net binary is not executable: ${CH_VHOST_USER_NET_BIN}"
  local backend_spec
  local host_mac
  host_mac="$(cat "/sys/class/net/${TAP_NAME}/address" 2>/dev/null || true)"
  backend_spec="tap=${TAP_NAME},ip=${HOST_IP},mask=${NET_MASK},socket=${CH_VHOST_SOCKET},client=${CH_VHOST_BACKEND_CLIENT},num_queues=${CH_NET_QUEUES},queue_size=${CH_NET_QUEUE_SIZE}"
  if [[ -n "${host_mac}" ]]; then
    backend_spec+=",host_mac=${host_mac}"
  fi
  note "starting vhost-user-net backend queue_pairs=$((CH_NET_QUEUES / 2)) socket=${CH_VHOST_SOCKET}"
  if [[ -n "${CH_VHOST_BACKEND_CORES}" ]]; then
    taskset -c "${CH_VHOST_BACKEND_CORES}" \
      "${CH_VHOST_USER_NET_BIN}" --net-backend "${backend_spec}" \
      >"${CH_VHOST_USER_NET_LOG}" 2>&1 &
  else
    "${CH_VHOST_USER_NET_BIN}" --net-backend "${backend_spec}" \
      >"${CH_VHOST_USER_NET_LOG}" 2>&1 &
  fi
  VHOST_USER_NET_PID=$!
  testbed_release_tap_address "${TAP_NAME}"
}

check_dependencies() {
  note "checking dependencies"
  local missing=0
  check_cmd() {
    local cmd="$1"
    local hint="$2"
    if command -v "${cmd}" >/dev/null 2>&1; then
      echo "${LOG_PREFIX} deps ok: ${cmd}" >&2
    else
      echo "${LOG_PREFIX} deps missing: ${cmd} (${hint})" >&2
      missing=1
    fi
  }

  "${REPO_ROOT}/eval/memcached/scripts/install-deps.sh" --check || missing=1
  check_cmd cargo "build shared memcached-driver and Cloud Hypervisor backends"
  check_cmd busybox "guest rootfs userspace"
  check_cmd mkfs.ext4 "build ext4 rootfs"
  check_cmd ldd "collect dynamic library dependencies"
  check_cmd ip "create and configure TAP device"
  check_cmd tc "inspect and tune TAP qdisc"
  check_cmd ethtool "inspect and tune TAP offload features"
  check_cmd taskset "pin Cloud Hypervisor and driver"
  check_cmd timeout "bound TCP readiness probes"

  if [[ -r /dev/kvm ]]; then
    echo "${LOG_PREFIX} deps ok: /dev/kvm" >&2
  else
    echo "${LOG_PREFIX} deps missing: readable /dev/kvm" >&2
    missing=1
  fi

  [[ "${missing}" -eq 0 ]] || die "dependency check failed"
}

check_dependencies

if [[ ! -x "${CH_BIN}" && "${CH_BIN}" == "${REPO_ROOT}/deps/cloud-hypervisor/target/release/cloud-hypervisor" ]]; then
  note "default Cloud Hypervisor binary missing; building"
  cargo build --manifest-path "${REPO_ROOT}/deps/cloud-hypervisor/Cargo.toml" --release -p cloud-hypervisor >/dev/null
fi
[[ -x "${CH_BIN}" ]] || die "Cloud Hypervisor binary is not executable: ${CH_BIN}"

if [[ "${CH_NET_MODE}" == "vhost-user-net" && ! -x "${CH_VHOST_USER_NET_BIN}" \
    && "${CH_VHOST_USER_NET_BIN}" == "${REPO_ROOT}/deps/cloud-hypervisor/target/release/vhost_user_net" ]]; then
  note "default vhost_user_net backend missing; building"
  cargo build --manifest-path "${REPO_ROOT}/deps/cloud-hypervisor/Cargo.toml" --release -p vhost_user_net >/dev/null
fi

if [[ ! -r "${CH_KERNEL}" && "${CH_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing" ]]; then
  note "kernel-internal timing kernel missing; building"
  FIRECRACKER_KERNEL_OUT="${CH_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/build-memcached-timing-kernel.sh"
fi
[[ -r "${CH_KERNEL}" ]] || die "Cloud Hypervisor kernel is not readable: ${CH_KERNEL}"
if [[ "${SERVER_TIMING_RX_SOURCE}" == "kernel" ]] \
    && ! grep -q '^FIRECRACKER_MEMCACHED_TIMING_KERNEL=1$' "${CH_KERNEL}.metadata.env" 2>/dev/null; then
  die "SERVER_TIMING_RX_SOURCE=kernel requires a kernel built by bench/firecracker-assets/build-memcached-timing-kernel.sh; set CH_KERNEL to that artifact or use SERVER_TIMING_RX_SOURCE=event/socket"
fi

note "building upstream memcached"
UPSTREAM_BIN="$("${REPO_ROOT}/eval/memcached/scripts/build-upstream.sh" 2>"${OUT_ROOT}/build-upstream.log")"
[[ -x "${UPSTREAM_BIN}" ]] || die "build did not produce an executable memcached binary: ${UPSTREAM_BIN}"

note "building shared memcached driver"
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null
DRIVER_BIN="${REPO_ROOT}/eval/memcached/target/release/memcached-driver"
[[ -x "${DRIVER_BIN}" ]] || die "driver build did not produce ${DRIVER_BIN}"
if [[ ! -r "${ROOTFS}" || "${CH_REBUILD_ROOTFS}" == "1" ]]; then
  note "building memcached rootfs at ${ROOTFS}"
  env \
    MEMCACHED_UPSTREAM_BIN="${UPSTREAM_BIN}" \
    FC_MEMCACHED_ROOTFS_MB="${CH_MEMCACHED_ROOTFS_MB:-256}" \
    "${REPO_ROOT}/bench/fc-memcached/scripts/build-rootfs.sh" "${ROOTFS}" >"${OUT_ROOT}/rootfs.path"
fi
[[ -r "${ROOTFS}" ]] || die "rootfs is not readable: ${ROOTFS}"

if tcp_open "${GUEST_IP}" "${PORT}"; then
  die "TCP ${DRIVER_ADDR} is already listening before Cloud Hypervisor boot"
fi

write_run_env
setup_tap
build_ch_args
write_command_log

rm -f "${API_SOCKET}" "${CH_VHOST_SOCKET}"
if [[ "${CH_NET_MODE}" == "vhost-user-net" && "${CH_VHOST_MODE}" == "client" ]]; then
  start_vhost_user_net_backend
  wait_for_socket "${CH_VHOST_SOCKET}" 10 || {
    sed 's/^/[vhost-user-net] /' "${CH_VHOST_USER_NET_LOG}" >&2 || true
    die "timed out waiting for vhost-user-net backend socket ${CH_VHOST_SOCKET}"
  }
fi
note "starting Cloud Hypervisor memcached VM mode=${CH_NET_MODE} cores=${CH_CORES} queues=${CH_NET_QUEUES}"
set +e
taskset -c "${CH_CORES}" "${CH_BIN}" "${CH_ARGS[@]}" >"${CH_LOG}" 2>"${CH_STDERR}" &
CH_PID=$!
set -e

if [[ "${CH_NET_MODE}" == "vhost-user-net" && "${CH_VHOST_MODE}" == "server" ]]; then
  wait_for_socket "${CH_VHOST_SOCKET}" 10 || {
    sed 's/^/[ch-serial] /' "${SERIAL_LOG}" >&2 || true
    sed 's/^/[ch-stderr] /' "${CH_STDERR}" >&2 || true
    die "timed out waiting for Cloud Hypervisor vhost-user socket ${CH_VHOST_SOCKET}"
  }
  start_vhost_user_net_backend
fi

pin_ch_threads

wait_for_tcp "${GUEST_IP}" "${PORT}" || {
  sed 's/^/[ch-serial] /' "${SERIAL_LOG}" >&2 || true
  sed 's/^/[ch-stderr] /' "${CH_STDERR}" >&2 || true
  if [[ -s "${CH_VHOST_USER_NET_LOG}" ]]; then
    sed 's/^/[vhost-user-net] /' "${CH_VHOST_USER_NET_LOG}" >&2 || true
  fi
  die "timed out waiting for memcached server at ${DRIVER_ADDR}"
}

signal_ready_and_wait_for_start

note "running shared driver against Cloud Hypervisor memcached server at ${DRIVER_ADDR}"
driver_cmd=(
  "${DRIVER_BIN}"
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

testbed_spawn_driver "${driver_cmd[@]}"
driver_pid="${TESTBED_DRIVER_PID}"
signal_driver_started "${driver_pid}"
driver_rc=0
wait "${driver_pid}" || driver_rc=$?
if [[ "${driver_rc}" -ne 0 ]]; then
  die "driver exited with status ${driver_rc}"
fi

if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
  die "driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
fi

note "result directory: ${OUT_ROOT}"
