#!/usr/bin/env bash
# Cloud Hypervisor x264 best-effort baseline driven by the closed-loop driver.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[ch-x264]"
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

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/ch-x264/$(date -u +%Y%m%dT%H%M%SZ)}"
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

TAP_NAME="${TAP_NAME:-chx264$(id -u)}"
HOST_IP="${HOST_IP:-172.31.254.1}"
GUEST_IP="${GUEST_IP:-172.31.254.2}"
NET_PREFIX="${NET_PREFIX:-30}"
GUEST_MAC="${GUEST_MAC:-06:00:ac:1f:fe:02}"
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
GUEST_SERVER_CPUS="${GUEST_SERVER_CPUS:-0-7}"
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

PORT="${PORT:-9095}"
DRIVER_ADDR="${DRIVER_ADDR:-${GUEST_IP}:${PORT}}"
DURATION="${DURATION:-10}"
CONNECTIONS="${CONNECTIONS:-4}"
WIDTH="${WIDTH:-352}"
HEIGHT="${HEIGHT:-288}"
FRAMES="${FRAMES:-8}"
QP="${QP:-26}"
SEARCH_RANGE="${SEARCH_RANGE:-16}"
SEED="${SEED:-1}"
WORKERS="${WORKERS:-${CH_VCPUS}}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-4096}"
DRIVER_BACKEND_LABEL="${BACKEND_LABEL:-cloud-hypervisor-${CH_NET_MODE}}"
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

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 required ($2)"
}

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
      die "Cloud Hypervisor exited before x264 accepted TCP connections"
    fi
    if [[ -n "${VHOST_USER_NET_PID}" ]] && ! process_running "${VHOST_USER_NET_PID}"; then
      sed 's/^/[vhost-user-net] /' "${CH_VHOST_USER_NET_LOG}" >&2 || true
      die "vhost-user-net backend exited before x264 accepted TCP connections"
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

write_run_env() {
  {
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'driver_addr=%s\n' "${DRIVER_ADDR}"
    printf 'duration=%s\n' "${DURATION}"
    printf 'connections=%s\n' "${CONNECTIONS}"
    printf 'width=%s\n' "${WIDTH}"
    printf 'height=%s\n' "${HEIGHT}"
    printf 'frames=%s\n' "${FRAMES}"
    printf 'qp=%s\n' "${QP}"
    printf 'search_range=%s\n' "${SEARCH_RANGE}"
    printf 'seed=%s\n' "${SEED}"
    printf 'workers=%s\n' "${WORKERS}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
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
    printf 'guest_server_cpus=%s\n' "${GUEST_SERVER_CPUS}"
    printf 'cloud_hypervisor_online_hotplug_cpus=%s\n' "${CH_ONLINE_HOTPLUG_CPUS}"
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
    printf 'driver_backend_label=%s\n' "${DRIVER_BACKEND_LABEL}"
    testbed_metadata
  } >"${OUT_ROOT}/run.env"
}

build_ch_args() {
  local boot_args memory_spec net_spec
  boot_args="root=/dev/vda rw console=ttyS0 console=hvc0 panic=1 reboot=k quiet init=/init"
  boot_args+=" fc_x264_guest_ip=${GUEST_IP}"
  boot_args+=" fc_x264_prefix=${NET_PREFIX}"
  boot_args+=" fc_x264_port=${PORT}"
  boot_args+=" fc_x264_workers=${WORKERS}"
  boot_args+=" fc_x264_max_connections=${MAX_CONNECTIONS}"
  boot_args+=" fc_x264_width=${WIDTH}"
  boot_args+=" fc_x264_height=${HEIGHT}"
  boot_args+=" fc_x264_frames=${FRAMES}"
  boot_args+=" fc_x264_qp=${QP}"
  boot_args+=" fc_x264_search_range=${SEARCH_RANGE}"
  boot_args+=" fc_x264_server_cpus=${GUEST_SERVER_CPUS}"
  boot_args+=" fc_x264_online_hotplug_cpus=${CH_ONLINE_HOTPLUG_CPUS}"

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

require_cmd cargo "build x264 binaries"
require_cmd ip "create and configure TAP device"
require_cmd sudo "create TAP device"
require_cmd tc "inspect and tune TAP qdisc"
require_cmd ethtool "inspect and tune TAP offload features"
require_cmd taskset "pin Cloud Hypervisor and optional driver"
require_cmd timeout "bound TCP readiness probes"
require_cmd python3 "print result summaries"
[[ -r /dev/kvm ]] || die "/dev/kvm is required"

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

note "building x264 driver and Linux server"
( cd "${REPO_ROOT}/hyperflux/apps/x264" && \
  cargo build -p x264-linux --release --target x86_64-unknown-linux-gnu ) >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/x264/Cargo.toml" --release --bin x264-driver >/dev/null
SERVER_BIN="${REPO_ROOT}/hyperflux/apps/x264/target/x86_64-unknown-linux-gnu/release/x264-linux"
DRIVER_BIN="${REPO_ROOT}/eval/x264/target/release/x264-driver"
[[ -x "${SERVER_BIN}" ]] || die "server build did not produce ${SERVER_BIN}"
[[ -x "${DRIVER_BIN}" ]] || die "driver build did not produce ${DRIVER_BIN}"

if [[ ! -r "${ROOTFS}" || "${CH_REBUILD_ROOTFS}" == "1" ]]; then
  note "building x264 rootfs at ${ROOTFS}"
  env \
    X264_LINUX_BIN="${SERVER_BIN}" \
    FC_X264_ROOTFS_MB="${CH_X264_ROOTFS_MB:-256}" \
    "${REPO_ROOT}/bench/fc-x264/scripts/build-rootfs.sh" "${ROOTFS}" >"${OUT_ROOT}/rootfs.path"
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
note "starting Cloud Hypervisor x264 VM mode=${CH_NET_MODE} cores=${CH_CORES} queues=${CH_NET_QUEUES}"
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
  die "timed out waiting for x264 at ${DRIVER_ADDR}"
}

signal_ready_and_wait_for_start

note "running closed-loop driver duration=${DURATION}s connections=${CONNECTIONS}"
driver_cmd=(
  "${DRIVER_BIN}"
  --addr "${DRIVER_ADDR}"
  --duration-sec "${DURATION}"
  --connections "${CONNECTIONS}"
  --width "${WIDTH}"
  --height "${HEIGHT}"
  --frames "${FRAMES}"
  --qp "${QP}"
  --search-range "${SEARCH_RANGE}"
  --seed "${SEED}"
  --backend-label "${DRIVER_BACKEND_LABEL}"
  --out "${DRIVER_OUT}"
  --summary-json "${DRIVER_OUT}/summary.json"
  --telemetry-log "${DRIVER_OUT}/telemetry.jsonl"
)

testbed_spawn_driver "${driver_cmd[@]}" >"${DRIVER_OUT}/stdout.log" 2>"${DRIVER_OUT}/stderr.log"
driver_pid="${TESTBED_DRIVER_PID}"
signal_driver_started "${driver_pid}"
driver_rc=0
wait "${driver_pid}" || driver_rc=$?
if [[ "${driver_rc}" -ne 0 ]]; then
  die "driver exited with status ${driver_rc}; see ${DRIVER_OUT}/stderr.log"
fi

python3 - "${DRIVER_OUT}/summary.json" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as f:
    data = json.load(f)
if data["successful_requests"] <= 0:
    raise SystemExit("driver reported zero successful requests")
if data["errors"] != 0:
    raise SystemExit(f"driver reported errors={data['errors']}")
print(
    f"backend={data.get('backend_label', 'cloud-hypervisor')} "
    f"requests={data['successful_requests']} "
    f"throughput_req_s={data['throughput_req_s']:.2f} "
    f"p50_ms={data['p50_ns']/1e6:.3f} "
    f"p95_ms={data['p95_ns']/1e6:.3f} "
    f"p99_ms={data['p99_ns']/1e6:.3f} "
    f"max_ms={data['max_ns']/1e6:.3f}"
)
PY

note "result directory: ${OUT_ROOT}"
