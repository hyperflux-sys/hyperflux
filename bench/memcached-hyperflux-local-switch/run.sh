#!/usr/bin/env bash
# Two-VM HyperFlux memcached benchmark through Packet same-host switching.
# shellcheck disable=SC2317

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"

LOG_PREFIX="[memcached-hyperflux-local-switch]"
SOCKET_DIR=""
FLUXION_PID=""
SERVER_VM_ID=""
LOADGEN_VM_ID=""
PACKET_LINKS_CREATED=0

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

pid_exists() {
  local pid="$1"
  [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null
}

terminate_pid() {
  local pid="$1"
  [[ -n "${pid}" ]] || return 0
  sudo -n kill -TERM "${pid}" >/dev/null 2>&1 || sudo kill -TERM "${pid}" >/dev/null 2>&1 || true
}

kill_pid() {
  local pid="$1"
  [[ -n "${pid}" ]] || return 0
  sudo -n kill -KILL "${pid}" >/dev/null 2>&1 || sudo kill -KILL "${pid}" >/dev/null 2>&1 || true
}

fluxion_pids_for_socket() {
  [[ -n "${FLUXION_SOCKET:-}" ]] || return 0
  local candidate cmdline
  for candidate in $(pgrep -f "${REPO_ROOT}/hyperflux/target/release/fluxion" 2>/dev/null || true); do
    cmdline="$(tr '\0' ' ' <"/proc/${candidate}/cmdline" 2>/dev/null || true)"
    if [[ "${cmdline}" == *"${FLUXION_SOCKET}"* ]]; then
      printf '%s\n' "${candidate}"
    fi
  done
}

stop_fluxion() {
  local pids pid
  pids="$(fluxion_pids_for_socket)"
  if [[ -n "${FLUXION_PID}" ]]; then
    pids="$(printf '%s\n%s\n' "${FLUXION_PID}" "${pids}" | awk 'NF && !seen[$1]++')"
  fi
  [[ -n "${pids}" ]] || return 0
  while read -r pid; do
    [[ -n "${pid}" ]] || continue
    terminate_pid "${pid}"
  done <<<"${pids}"
  for _ in 1 2 3 4 5 6; do
    sleep 0.5
    local alive=0
    while read -r pid; do
      [[ -n "${pid}" ]] || continue
      if pid_exists "${pid}"; then
        alive=1
      fi
    done <<<"${pids}"
    [[ "${alive}" -eq 0 ]] && break
  done
  while read -r pid; do
    [[ -n "${pid}" ]] || continue
    if pid_exists "${pid}"; then
      kill_pid "${pid}"
    fi
  done <<<"${pids}"
  if [[ -n "${FLUXION_PID}" ]]; then
    wait "${FLUXION_PID}" 2>/dev/null || true
  fi
  FLUXION_PID=""
}

capture_vm_artifacts() {
  local vm_id="$1"
  local prefix="$2"
  [[ "${vm_id}" =~ ^[0-9]+$ ]] || return 0
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
    --socket "${FLUXION_SOCKET}" metrics --vm "${vm_id}" \
    >"${OUT_ROOT}/hf-ctl-${prefix}-metrics.json" \
    2>"${OUT_ROOT}/hf-ctl-${prefix}-metrics.err" || true
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
    --socket "${FLUXION_SOCKET}" bench-metrics --vm "${vm_id}" \
    >"${OUT_ROOT}/hf-ctl-${prefix}-bench-metrics.json" \
    2>"${OUT_ROOT}/hf-ctl-${prefix}-bench-metrics.err" || true
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
    --socket "${FLUXION_SOCKET}" serial-output --vm "${vm_id}" \
    >"${OUT_ROOT}/${prefix}-serial.log" \
    2>"${OUT_ROOT}/${prefix}-serial.err" || true
}

cleanup() {
  local rc=$?
  capture_vm_artifacts "${LOADGEN_VM_ID}" "loadgen-final"
  capture_vm_artifacts "${SERVER_VM_ID}" "server-final"
  if [[ -n "${LOADGEN_VM_ID}" ]]; then
    "${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" destroy --vm "${LOADGEN_VM_ID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${SERVER_VM_ID}" ]]; then
    "${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" destroy --vm "${SERVER_VM_ID}" >/dev/null 2>&1 || true
  fi
  stop_fluxion
  if [[ -n "${SOCKET_DIR}" ]]; then
    rm -rf "${SOCKET_DIR}" 2>/dev/null || true
  fi
  if [[ "${PACKET_LINKS_CREATED}" -eq 1 ]]; then
    run_root ip link del "${PACKET_HOST_IFACE}" >/dev/null 2>&1 || true
  fi
  unload_kflux
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-hyperflux-local-switch/$(date -u +%Y%m%dT%H%M%SZ)}"
mkdir -p "${OUT_ROOT}"
OUT_ROOT="$(cd "${OUT_ROOT}" && pwd -P)"
DPDK_BUILD_SCRIPT="${REPO_ROOT}/hyperflux/scripts/build-dpdk.sh"
FLUXION_TELEMETRY="${OUT_ROOT}/fluxion-telemetry.jsonl"
FLUXION_LOG="${OUT_ROOT}/fluxion.log"
DRIVER_OUT="${OUT_ROOT}/driver"

PACKET_HOST_IFACE="${PACKET_HOST_IFACE:-hf-mls-host}"
PACKET_DPDK_IFACE="${PACKET_DPDK_IFACE:-hf-mls-dpdk}"
PACKET_HOST_CIDR="${PACKET_HOST_CIDR:-10.77.0.1/24}"

SERVER_IP="${SERVER_IP:-10.77.0.40}"
SERVER_MAC="${SERVER_MAC:-02:00:00:00:77:28}"
LOADGEN_IP="${LOADGEN_IP:-10.77.0.41}"
LOADGEN_MAC="${LOADGEN_MAC:-02:00:00:00:77:29}"
NETMASK="${NETMASK:-255.255.255.0}"
GATEWAY="${GATEWAY:-10.77.0.1}"

SERVER_MAX_CORES="${SERVER_MAX_CORES:-8}"
SERVER_GUARANTEED_CORES="${SERVER_GUARANTEED_CORES:-8}"
SERVER_SPINNING_VCPUS="${SERVER_SPINNING_VCPUS:-8}"
SERVER_MEMORY_MB="${SERVER_MEMORY_MB:-256}"
SERVER_ALLOWED_CORES="${SERVER_ALLOWED_CORES:-16-23}"
SERVER_CONFIG_DIR="${SERVER_CONFIG_DIR:-${REPO_ROOT}/configs/memcached/default}"

LOADGEN_CORES="${LOADGEN_CORES:-4}"
LOADGEN_MAX_CORES="${LOADGEN_MAX_CORES:-${LOADGEN_CORES}}"
LOADGEN_GUARANTEED_CORES="${LOADGEN_GUARANTEED_CORES:-${LOADGEN_CORES}}"
LOADGEN_SPINNING_VCPUS="${LOADGEN_SPINNING_VCPUS:-${LOADGEN_CORES}}"
LOADGEN_MEMORY_MB="${LOADGEN_MEMORY_MB:-512}"
LOADGEN_ALLOWED_CORES="${LOADGEN_ALLOWED_CORES:-24-27}"
GUEST_NET_PROFILE="${GUEST_NET_PROFILE:-0}"

PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-16}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
RATE_RPS="${RATE_RPS:-64000}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"
DRAIN_PORT="${DRAIN_PORT:-11212}"
DRAIN_CONNECT_TIMEOUT="${DRAIN_CONNECT_TIMEOUT:-300}"

[[ "${PIPELINE_WINDOW}" == "1" ]] \
  || die "PIPELINE_WINDOW=${PIPELINE_WINDOW} is unsupported by memcached_loadgen_hyperflux; use 1"

FLUXION_ALLOWED_CORES="${FLUXION_ALLOWED_CORES:-}"
FLUXION_SERVICE_CORES="${FLUXION_SERVICE_CORES:-}"
FLUXION_CONTROL_CORE="${FLUXION_CONTROL_CORE:-}"
FLUXION_DATAPLANE_CORE="${FLUXION_DATAPLANE_CORE:-}"
FLUXION_NET_CORE="${FLUXION_NET_CORE:-}"
FLUXION_PACKET_ACTIVE_RX_KICK="${FLUXION_PACKET_ACTIVE_RX_KICK:-0}"
FLUXION_PACKET_HALTED_RX_KICK="${FLUXION_PACKET_HALTED_RX_KICK:-0}"
SERVER_TSC_KHZ="${SERVER_TSC_KHZ:-}"

mkdir -p "${OUT_ROOT}/loadgen-config"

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

setup_packet_links() {
  [[ "${PACKET_HOST_CIDR}" == 10.77.0.1/* ]] \
    || die "PACKET_HOST_CIDR=${PACKET_HOST_CIDR} is unsupported; VM configs expect host 10.77.0.1"
  command -v ip >/dev/null || die "ip command is required for Packet AF_PACKET setup"
  command -v pkg-config >/dev/null || die "pkg-config is required for Packet AF_PACKET setup"
  if [[ "${EUID}" -ne 0 ]]; then
    sudo -n ip link show >/dev/null 2>&1 \
      || die "passwordless sudo is required for Packet veth setup"
  fi

  run_root ip link del "${PACKET_HOST_IFACE}" >/dev/null 2>&1 || true
  if run_root ip link show "${PACKET_DPDK_IFACE}" >/dev/null 2>&1; then
    die "interface ${PACKET_DPDK_IFACE} already exists after deleting ${PACKET_HOST_IFACE}"
  fi

  note "creating Packet veth pair ${PACKET_HOST_IFACE}<->${PACKET_DPDK_IFACE} with ${PACKET_HOST_CIDR}"
  run_root ip link add "${PACKET_HOST_IFACE}" type veth peer name "${PACKET_DPDK_IFACE}"
  run_root ip addr add "${PACKET_HOST_CIDR}" dev "${PACKET_HOST_IFACE}"
  run_root ip link set "${PACKET_HOST_IFACE}" mtu 1500 up
  run_root ip link set "${PACKET_DPDK_IFACE}" mtu 1500 up
  PACKET_LINKS_CREATED=1

  if command -v ethtool >/dev/null; then
    run_root ethtool -K "${PACKET_HOST_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
    run_root ethtool -K "${PACKET_DPDK_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  fi
}

generate_configs() {
  SERVER_TOML="${OUT_ROOT}/server.toml"
  LOADGEN_TOML="${OUT_ROOT}/loadgen.toml"
  LOADGEN_CFG="${OUT_ROOT}/loadgen-config/run.cfg"
  local guest_env=""
  local guest_env_entries=()
  if [[ "${GUEST_NET_PROFILE}" == "1" ]]; then
    guest_env_entries+=('["HYPERFLUX_NET_PROFILE", "1"]')
  elif [[ "${GUEST_NET_PROFILE}" != "0" ]]; then
    die "GUEST_NET_PROFILE=${GUEST_NET_PROFILE} is unsupported; use 0 or 1"
  fi
  if [[ -n "${GUEST_PACKET_SOFTIRQ_WORKERS:-}" ]]; then
    # Legacy diagnostic knob only. Canonical Packet runs keep softirq workers on.
    case "${GUEST_PACKET_SOFTIRQ_WORKERS}" in
      0|1) guest_env_entries+=("[\"HYPERFLUX_PACKET_SOFTIRQ_WORKERS\", \"${GUEST_PACKET_SOFTIRQ_WORKERS}\"]") ;;
      *) die "GUEST_PACKET_SOFTIRQ_WORKERS=${GUEST_PACKET_SOFTIRQ_WORKERS} is unsupported; use 0 or 1" ;;
    esac
  fi
  if [[ -n "${GUEST_PACKET_APP_MISS_KICKS:-}" ]]; then
    # Legacy diagnostic knob only. Canonical Packet runs keep app-miss kicks off.
    case "${GUEST_PACKET_APP_MISS_KICKS}" in
      0|1) guest_env_entries+=("[\"HYPERFLUX_PACKET_APP_MISS_KICKS\", \"${GUEST_PACKET_APP_MISS_KICKS}\"]") ;;
      *) die "GUEST_PACKET_APP_MISS_KICKS=${GUEST_PACKET_APP_MISS_KICKS} is unsupported; use 0 or 1" ;;
    esac
  fi
  if [[ -n "${GUEST_PACKET_IDLE_POLL_US:-}" ]]; then
    [[ "${ALLOW_PACKET_IDLE_POLL_OVERRIDE:-0}" == "1" ]] \
      || die "canonical local-switch experiments use the FluxOS default HYPERFLUX_PACKET_IDLE_POLL_US; set ALLOW_PACKET_IDLE_POLL_OVERRIDE=1 only for labeled sensitivity A/B runs"
    [[ "${GUEST_PACKET_IDLE_POLL_US}" =~ ^[0-9]+$ ]] \
      || die "GUEST_PACKET_IDLE_POLL_US=${GUEST_PACKET_IDLE_POLL_US} must be an integer"
    guest_env_entries+=("[\"HYPERFLUX_PACKET_IDLE_POLL_US\", \"${GUEST_PACKET_IDLE_POLL_US}\"]")
  fi
  if [[ -n "${GUEST_PACKET_RESIDENT_HOLD_US:-}" ]]; then
    [[ "${GUEST_PACKET_RESIDENT_HOLD_US}" =~ ^[0-9]+$ ]] \
      || die "GUEST_PACKET_RESIDENT_HOLD_US=${GUEST_PACKET_RESIDENT_HOLD_US} must be an integer"
    guest_env_entries+=("[\"HYPERFLUX_PACKET_RESIDENT_HOLD_US\", \"${GUEST_PACKET_RESIDENT_HOLD_US}\"]")
  fi
  if [[ "${#guest_env_entries[@]}" -gt 0 ]]; then
    local joined=""
    local entry
    for entry in "${guest_env_entries[@]}"; do
      if [[ -n "${joined}" ]]; then
        joined+=", "
      fi
      joined+="${entry}"
    done
    guest_env="env = [${joined}]"
  fi

  cat >"${SERVER_TOML}" <<EOF
max_cores = ${SERVER_MAX_CORES}
memory = ${SERVER_MEMORY_MB}
elf = "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
${guest_env}
priority = "latency-critical"
guaranteed_cores = ${SERVER_GUARANTEED_CORES}
spinning_vcpus = ${SERVER_SPINNING_VCPUS}
allowed_cores = "${SERVER_ALLOWED_CORES}"
attached_dirs = [{ label = "config", host_path = "${SERVER_CONFIG_DIR}" }]

[net]
mode = "packet"
ipv4 = "${SERVER_IP}"
netmask = "${NETMASK}"
gateway = "${GATEWAY}"
mac = "${SERVER_MAC}"
EOF

  cat >"${LOADGEN_TOML}" <<EOF
max_cores = ${LOADGEN_MAX_CORES}
memory = ${LOADGEN_MEMORY_MB}
elf = "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_loadgen_hyperflux"
${guest_env}
priority = "latency-critical"
guaranteed_cores = ${LOADGEN_GUARANTEED_CORES}
spinning_vcpus = ${LOADGEN_SPINNING_VCPUS}
allowed_cores = "${LOADGEN_ALLOWED_CORES}"
attached_dirs = [{ label = "config", host_path = "${OUT_ROOT}/loadgen-config" }]

[net]
mode = "packet"
ipv4 = "${LOADGEN_IP}"
netmask = "${NETMASK}"
gateway = "${GATEWAY}"
mac = "${LOADGEN_MAC}"
EOF

  cat >"${LOADGEN_CFG}" <<EOF
server_ip=${SERVER_IP}
server_port=11211
drain_port=${DRAIN_PORT}
profile=${PROFILE}
keyspace=${KEYSPACE}
value_bytes=${VALUE_BYTES}
cache_mb=${CACHE_MB}
connections=${CONNECTIONS}
pipeline_window=${PIPELINE_WINDOW}
rate_rps=${RATE_RPS}
duration_s=${DURATION}
warmup_ops=${WARMUP_OPS}
seed=${SEED}
EOF
}

boot_vm() {
  local config="$1"
  local label="$2"
  local output vm_id
  output="$("${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
    --socket "${FLUXION_SOCKET}" run --config "${config}" 2>&1)"
  printf '%s\n' "${output}" >"${OUT_ROOT}/hf-ctl-run-${label}.log"
  vm_id="$(printf '%s\n' "${output}" | sed -n 's/.*VM \([0-9][0-9]*\) created.*/\1/p' | tail -n1)"
  [[ "${vm_id}" =~ ^[0-9]+$ ]] || die "could not parse ${label} VM id; see ${OUT_ROOT}/hf-ctl-run-${label}.log"
  printf '%s\n' "${vm_id}"
}

note "building memcached guests, drain tool, fluxion, and hf-ctl"
cargo build --manifest-path "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux/Cargo.toml" \
  -p memcached-hyperflux --release --target x86_64-unknown-none >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null
PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH
DPDK_LIB_DIR="$(PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --variable=libdir libdpdk || true)"
if [[ -n "${DPDK_LIB_DIR}" ]]; then
  export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi
setup_packet_links
(cd "${REPO_ROOT}/hyperflux" && PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build --release -p fluxion --features dpdk-net) >/dev/null
(cd "${REPO_ROOT}/hyperflux" && cargo build --release -p hf-ctl) >/dev/null

ensure_kflux
generate_configs

SOCKET_DIR="$(mktemp -d -t hf-memcached-local.XXXXXX)"
FLUXION_SOCKET="${SOCKET_DIR}/fluxion.sock"
export FLUXION_SOCKET

note "starting fluxion with Packet AF_PACKET support"
fluxion_env=(
  "PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}"
  "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}"
)
if [[ -n "${RUST_LOG:-}" ]]; then
  fluxion_env+=("RUST_LOG=${RUST_LOG}")
fi
for fluxion_var in \
  FLUXION_PACKET_RESIDENCY \
  FLUXION_PACKET_RESIDENCY_HOLD_US \
  FLUXION_PACKET_ACTIVE_RX_KICK \
  FLUXION_PACKET_HALTED_RX_KICK \
  FLUXION_PACKET_LOCAL_TX_COALESCE_TARGET_FRAMES \
  FLUXION_PACKET_LOCAL_TX_COALESCE_MAX_POLLS \
  FLUXION_PACKET_SAME_CORE_RESUME \
  FLUXION_POLL_US \
  FLUXION_GRANT_THRESHOLD_NS \
  FLUXION_WARMUP_GRACE_MS
do
  if [[ -n "${!fluxion_var:-}" ]]; then
    fluxion_env+=("${fluxion_var}=${!fluxion_var}")
  fi
done

fluxion_cmd=(
  "${REPO_ROOT}/hyperflux/target/release/fluxion"
  --socket "${FLUXION_SOCKET}"
  --actuation-backend kflux
  --dpdk-af-packet-iface "${PACKET_DPDK_IFACE}"
  --telemetry-output "${FLUXION_TELEMETRY}"
)
if [[ -n "${FLUXION_ALLOWED_CORES}" ]]; then
  fluxion_cmd+=(--allowed-cores "${FLUXION_ALLOWED_CORES}")
fi
if [[ -n "${FLUXION_CONTROL_CORE}" ]]; then
  fluxion_cmd+=(--control-core "${FLUXION_CONTROL_CORE}")
fi
if [[ -n "${FLUXION_DATAPLANE_CORE}" ]]; then
  fluxion_cmd+=(--dataplane-core "${FLUXION_DATAPLANE_CORE}")
fi
if [[ -n "${FLUXION_NET_CORE}" ]]; then
  fluxion_cmd+=(--net-core "${FLUXION_NET_CORE}")
fi
if [[ -n "${FLUXION_SERVICE_CORES}" ]]; then
  fluxion_cmd=(taskset -c "${FLUXION_SERVICE_CORES}" "${fluxion_cmd[@]}")
fi

{
  printf 'server_ip=%s\n' "${SERVER_IP}"
  printf 'loadgen_ip=%s\n' "${LOADGEN_IP}"
  printf 'server_allowed_cores=%s\n' "${SERVER_ALLOWED_CORES}"
  printf 'loadgen_allowed_cores=%s\n' "${LOADGEN_ALLOWED_CORES}"
  printf 'server_max_cores=%s\n' "${SERVER_MAX_CORES}"
  printf 'server_guaranteed_cores=%s\n' "${SERVER_GUARANTEED_CORES}"
  printf 'server_spinning_vcpus=%s\n' "${SERVER_SPINNING_VCPUS}"
  printf 'loadgen_max_cores=%s\n' "${LOADGEN_MAX_CORES}"
  printf 'loadgen_guaranteed_cores=%s\n' "${LOADGEN_GUARANTEED_CORES}"
  printf 'loadgen_spinning_vcpus=%s\n' "${LOADGEN_SPINNING_VCPUS}"
  printf 'connections=%s\n' "${CONNECTIONS}"
  printf 'pipeline_window=%s\n' "${PIPELINE_WINDOW}"
  printf 'rate_rps=%s\n' "${RATE_RPS}"
  printf 'duration=%s\n' "${DURATION}"
  printf 'fluxion_service_cores=%s\n' "${FLUXION_SERVICE_CORES}"
  printf 'fluxion_control_core=%s\n' "${FLUXION_CONTROL_CORE}"
  printf 'fluxion_dataplane_core=%s\n' "${FLUXION_DATAPLANE_CORE}"
  printf 'fluxion_net_core=%s\n' "${FLUXION_NET_CORE}"
  printf 'fluxion_packet_active_rx_kick=%s\n' "${FLUXION_PACKET_ACTIVE_RX_KICK}"
  printf 'fluxion_packet_halted_rx_kick=%s\n' "${FLUXION_PACKET_HALTED_RX_KICK}"
  printf 'fluxion_packet_local_tx_coalesce_target_frames=%s\n' "${FLUXION_PACKET_LOCAL_TX_COALESCE_TARGET_FRAMES:-}"
  printf 'fluxion_packet_local_tx_coalesce_max_polls=%s\n' "${FLUXION_PACKET_LOCAL_TX_COALESCE_MAX_POLLS:-}"
  printf 'guest_net_profile=%s\n' "${GUEST_NET_PROFILE}"
  printf 'guest_packet_softirq_workers=%s\n' "${GUEST_PACKET_SOFTIRQ_WORKERS:-}"
  printf 'guest_packet_app_miss_kicks=%s\n' "${GUEST_PACKET_APP_MISS_KICKS:-}"
  printf 'guest_packet_idle_poll_us=%s\n' "${GUEST_PACKET_IDLE_POLL_US:-}"
  printf 'guest_packet_resident_hold_us=%s\n' "${GUEST_PACKET_RESIDENT_HOLD_US:-}"
} >"${OUT_ROOT}/run-metadata.env"

run_root env "${fluxion_env[@]}" "${fluxion_cmd[@]}" \
  >"${FLUXION_LOG}" 2>&1 &
FLUXION_PID=$!

for _ in $(seq 1 100); do
  if [[ -S "${FLUXION_SOCKET}" ]]; then
    break
  fi
  if ! kill -0 "${FLUXION_PID}" 2>/dev/null; then
    sed 's/^/[fluxion] /' "${FLUXION_LOG}" >&2 || true
    die "fluxion exited before opening socket"
  fi
  sleep 0.1
done
[[ -S "${FLUXION_SOCKET}" ]] || die "fluxion did not open ${FLUXION_SOCKET}"

server_tsc_khz="${SERVER_TSC_KHZ}"
if [[ -n "${server_tsc_khz}" && ! "${server_tsc_khz}" =~ ^[0-9]+$ ]]; then
  die "SERVER_TSC_KHZ must be a positive integer kHz value"
fi
if [[ -n "${server_tsc_khz}" && "${server_tsc_khz}" -le 0 ]]; then
  die "SERVER_TSC_KHZ must be > 0"
fi
if [[ -z "${server_tsc_khz}" ]]; then
  note "querying Fluxion calibrated TSC frequency for server timing conversion"
  if ! server_tsc_khz="$(detect_tsc_khz 2>"${OUT_ROOT}/hf-ctl-tsc-freq.err")"; then
    sed 's/^/[hf-ctl tsc-freq] /' "${OUT_ROOT}/hf-ctl-tsc-freq.err" >&2 || true
    die "could not query Fluxion TSC frequency"
  fi
fi
printf 'server_tsc_khz=%s\n' "${server_tsc_khz}" >>"${OUT_ROOT}/run-metadata.env"

note "booting memcached server VM from ${SERVER_TOML}"
SERVER_VM_ID="$(boot_vm "${SERVER_TOML}" "server")"
sleep 0.5
note "booting fixed-core loadgen VM from ${LOADGEN_TOML}"
LOADGEN_VM_ID="$(boot_vm "${LOADGEN_TOML}" "loadgen")"

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" list >"${OUT_ROOT}/hf-ctl-list-before-drain.json" \
  2>"${OUT_ROOT}/hf-ctl-list-before-drain.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" info >"${OUT_ROOT}/hf-ctl-info-before-drain.json" \
  2>"${OUT_ROOT}/hf-ctl-info-before-drain.err" || true
capture_vm_artifacts "${SERVER_VM_ID}" "server-before-drain"
capture_vm_artifacts "${LOADGEN_VM_ID}" "loadgen-before-drain"

note "waiting for post-run drain at ${LOADGEN_IP}:${DRAIN_PORT}"
drain_status=0
"${REPO_ROOT}/eval/memcached/target/release/memcached-loadgen-drain" \
  --addr "${LOADGEN_IP}:${DRAIN_PORT}" \
  --config "${LOADGEN_CFG}" \
  --backend-label hyperflux-local-switch \
  --server-tsc-khz "${server_tsc_khz}" \
  --connect-timeout "${DRAIN_CONNECT_TIMEOUT}" \
  --out "${DRIVER_OUT}" || drain_status=$?

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" list >"${OUT_ROOT}/hf-ctl-list.json" \
  2>"${OUT_ROOT}/hf-ctl-list.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" info >"${OUT_ROOT}/hf-ctl-info.json" \
  2>"${OUT_ROOT}/hf-ctl-info.err" || true
capture_vm_artifacts "${SERVER_VM_ID}" "server"
capture_vm_artifacts "${LOADGEN_VM_ID}" "loadgen"

note "result directory: ${OUT_ROOT}"
exit "${drain_status}"
