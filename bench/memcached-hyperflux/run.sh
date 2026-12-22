#!/usr/bin/env bash
# Direct HyperFlux-native memcached live smoke through Fluxion + kFlux.
# shellcheck disable=SC2317

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[memcached-hyperflux]"
SOCKET_DIR=""
FLUXION_PID=""
VM_ID=""
PACKET_LINKS_CREATED=0

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

reject_packet_idle_poll_override() {
  local raw="${1:-}"
  if [[ "${raw}" == *"HYPERFLUX_PACKET_IDLE_POLL_US="* \
        && "${ALLOW_PACKET_IDLE_POLL_OVERRIDE:-0}" != "1" ]]; then
    die "canonical memcached experiments use the FluxOS default HYPERFLUX_PACKET_IDLE_POLL_US; set ALLOW_PACKET_IDLE_POLL_OVERRIDE=1 only for labeled sensitivity A/B runs"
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

cleanup() {
  local rc=$?
  if [[ -n "${VM_ID}" ]]; then
    "${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" destroy --vm "${VM_ID}" >/dev/null 2>&1 || true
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

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-hyperflux/$(date -u +%Y%m%dT%H%M%SZ)}"
CONFIG="${CONFIG:-${REPO_ROOT}/configs/hyperflux/memcached-hyperflux.toml}"
DPDK_BUILD_SCRIPT="${REPO_ROOT}/hyperflux/scripts/build-dpdk.sh"
DRIVER_OUT="${OUT_ROOT}/driver"
FLUXION_TELEMETRY="${OUT_ROOT}/fluxion-telemetry.jsonl"
FLUXION_LOG="${OUT_ROOT}/fluxion.log"
PACKET_HOST_IFACE="${PACKET_HOST_IFACE:-hf-mem-host}"
PACKET_DPDK_IFACE="${PACKET_DPDK_IFACE:-hf-mem-dpdk}"
PACKET_HOST_CIDR="${PACKET_HOST_CIDR:-10.77.0.1/24}"
DRIVER_ADDR="${DRIVER_ADDR:-10.77.0.40:11211}"
PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-8}"
LOCAL_PORT_BASE="${LOCAL_PORT_BASE:-}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
RATE_RPS="${RATE_RPS:-1000}"
RATE_PHASES="${RATE_PHASES:-}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"
VM_MAX_CORES="${VM_MAX_CORES:-}"
VM_GUARANTEED_CORES="${VM_GUARANTEED_CORES:-}"
VM_SPINNING_VCPUS="${VM_SPINNING_VCPUS:-}"
VM_ALLOWED_CORES="${VM_ALLOWED_CORES:-}"
GUEST_ENV="${GUEST_ENV:-}"
reject_packet_idle_poll_override "${GUEST_ENV}"
FLUXION_ALLOWED_CORES="${FLUXION_ALLOWED_CORES:-}"
FLUXION_SERVICE_CORES="${FLUXION_SERVICE_CORES:-}"
FLUXION_CONTROL_CORE="${FLUXION_CONTROL_CORE:-}"
FLUXION_DATAPLANE_CORE="${FLUXION_DATAPLANE_CORE:-}"
FLUXION_NET_CORE="${FLUXION_NET_CORE:-}"
HOST_AFFINITY_CORES="${HOST_AFFINITY_CORES:-}"
bench_require_client_cpus HOST_AFFINITY_CORES "${HOST_AFFINITY_CORES}"
SERVER_TSC_KHZ="${SERVER_TSC_KHZ:-}"
ACTUATION_BACKEND="${ACTUATION_BACKEND:-kflux}"
case "${ACTUATION_BACKEND}" in
  kflux|affinity) ;;
  *) die "ACTUATION_BACKEND must be kflux or affinity" ;;
esac

mkdir -p "${OUT_ROOT}"

# Where the driver runs (scripts/testbed.sh, eval/common/testbeds/). Two-host:
# Fluxion drives the profile's mlx5 port and the driver runs on the client.
# shellcheck source=../../scripts/testbed.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/scripts/testbed.sh"
testbed_load
# Core knobs count harness CPUs (scripts/testbed.sh). With a profile that
# renumbers them, Fluxion's default pool is every CPU the profile lists rather
# than the whole host.
testbed_map_server_cpus FLUXION_ALLOWED_CORES FLUXION_SERVICE_CORES FLUXION_CONTROL_CORE \
  FLUXION_DATAPLANE_CORE FLUXION_NET_CORE VM_ALLOWED_CORES
if [[ -z "${FLUXION_ALLOWED_CORES}" ]] && testbed_has_server_cpus; then
  FLUXION_ALLOWED_CORES="$(IFS=,; printf '%s' "${TESTBED_SERVER_CPU_MAP[*]}")"
fi
# shellcheck disable=SC2034  # read by testbed_spawn_driver
DRIVER_AFFINITY_CORES="$(testbed_driver_cores "${HOST_AFFINITY_CORES}")"
testbed_preflight_fluxion "${PACKET_HOST_CIDR}" "${DRIVER_ADDR%%:*}" "${OUT_ROOT}"

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

resolve_dpdk_pkg_config_path() {
  if ! "${DPDK_BUILD_SCRIPT}" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path
}

setup_packet_links() {
  if testbed_is_two_host; then
    return 0
  fi
  [[ "${PACKET_HOST_CIDR}" == 10.77.0.1/* ]] \
    || die "PACKET_HOST_CIDR=${PACKET_HOST_CIDR} is unsupported; memcached config expects host 10.77.0.1"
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

note "building guest, driver, fluxion, and hf-ctl"
(cd "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux" && \
  cargo build -p memcached-hyperflux --release --target x86_64-unknown-none) >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null
if testbed_is_two_host; then
  PKG_CONFIG_PATH="$(testbed_dpdk_pkg_config_path)"
else
  PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
fi
export PKG_CONFIG_PATH
DPDK_LIB_DIR="$(PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --variable=libdir libdpdk || true)"
if [[ -n "${DPDK_LIB_DIR}" ]]; then
  export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi
setup_packet_links
(cd "${REPO_ROOT}/hyperflux" && PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build --release -p fluxion --features dpdk-net) >/dev/null
(cd "${REPO_ROOT}/hyperflux" && cargo build --release -p hf-ctl) >/dev/null

if [[ "${ACTUATION_BACKEND}" == "kflux" ]]; then
  ensure_kflux
fi

SOCKET_DIR="$(mktemp -d -t hf-memcached.XXXXXX)"
FLUXION_SOCKET="${SOCKET_DIR}/fluxion.sock"
export FLUXION_SOCKET

note "starting fluxion with ${ACTUATION_BACKEND} backend"
fluxion_env=(
  "PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}"
  "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}"
)
if [[ -n "${RUST_LOG:-}" ]]; then
  fluxion_env+=("RUST_LOG=${RUST_LOG}")
fi
for fluxion_var in \
  HF_DISABLE_WARM_POOL \
  FLUXION_PACKET_RESIDENCY \
  FLUXION_PACKET_RESIDENCY_HOLD_US \
  FLUXION_PACKET_ACTIVE_RX_KICK \
  FLUXION_PACKET_HALTED_RX_KICK \
  FLUXION_PACKET_SAME_CORE_RESUME \
  FLUXION_POLL_US \
  FLUXION_GRANT_THRESHOLD_NS \
  FLUXION_WARMUP_GRACE_MS
do
  if [[ -n "${!fluxion_var:-}" ]]; then
    fluxion_env+=("${fluxion_var}=${!fluxion_var}")
  fi
done
mapfile -t fluxion_net_args < <(testbed_fluxion_net_args "${PACKET_DPDK_IFACE}")
fluxion_cmd=(
  "${REPO_ROOT}/hyperflux/target/release/fluxion" \
  --socket "${FLUXION_SOCKET}" \
  --actuation-backend "${ACTUATION_BACKEND}" \
  "${fluxion_net_args[@]}" \
  --telemetry-output "${FLUXION_TELEMETRY}" \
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
  printf 'fluxion_allowed_cores=%s\n' "${FLUXION_ALLOWED_CORES}"
  printf 'fluxion_service_cores=%s\n' "${FLUXION_SERVICE_CORES}"
  printf 'fluxion_control_core=%s\n' "${FLUXION_CONTROL_CORE}"
  printf 'fluxion_dataplane_core=%s\n' "${FLUXION_DATAPLANE_CORE}"
  printf 'fluxion_net_core=%s\n' "${FLUXION_NET_CORE}"
  printf 'host_affinity_cores=%s\n' "${HOST_AFFINITY_CORES}"
  printf 'actuation_backend=%s\n' "${ACTUATION_BACKEND}"
  printf 'vm_max_cores=%s\n' "${VM_MAX_CORES}"
  printf 'vm_guaranteed_cores=%s\n' "${VM_GUARANTEED_CORES}"
  printf 'vm_spinning_vcpus=%s\n' "${VM_SPINNING_VCPUS}"
  printf 'vm_allowed_cores=%s\n' "${VM_ALLOWED_CORES}"
  printf 'connections=%s\n' "${CONNECTIONS}"
  printf 'pipeline_window=%s\n' "${PIPELINE_WINDOW}"
  printf 'rate_rps=%s\n' "${RATE_RPS}"
  printf 'rate_phases=%s\n' "${RATE_PHASES}"
  printf 'duration=%s\n' "${DURATION}"
  testbed_metadata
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

note "creating and booting memcached VM from ${CONFIG}"
run_cmd=(
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl"
  --socket "${FLUXION_SOCKET}"
  run
  --config "${CONFIG}"
)
if [[ -n "${VM_MAX_CORES}" ]]; then
  run_cmd+=(--max-cores "${VM_MAX_CORES}")
fi
if [[ -n "${VM_GUARANTEED_CORES}" ]]; then
  run_cmd+=(--guaranteed-cores "${VM_GUARANTEED_CORES}")
fi
if [[ -n "${VM_SPINNING_VCPUS}" ]]; then
  run_cmd+=(--spinning-vcpus "${VM_SPINNING_VCPUS}")
fi
if [[ -n "${VM_ALLOWED_CORES}" ]]; then
  run_cmd+=(--allowed-cores "${VM_ALLOWED_CORES}")
fi
if [[ -n "${HYPERFLUX_NET_PROFILE:-}" ]]; then
  run_cmd+=(--env "HYPERFLUX_NET_PROFILE=${HYPERFLUX_NET_PROFILE}")
fi
if [[ -n "${GUEST_ENV}" ]]; then
  read -r -a guest_env_pairs <<<"${GUEST_ENV}"
  for guest_env_pair in "${guest_env_pairs[@]}"; do
    run_cmd+=(--env "${guest_env_pair}")
  done
fi
run_status=0
RUN_OUTPUT="$("${run_cmd[@]}" 2>&1)" || run_status=$?
printf '%s\n' "${RUN_OUTPUT}" >"${OUT_ROOT}/hf-ctl-run.log"
if [[ "${run_status}" -ne 0 ]]; then
  sed 's/^/[hf-ctl run] /' "${OUT_ROOT}/hf-ctl-run.log" >&2 || true
  die "hf-ctl run failed with exit code ${run_status}; see ${OUT_ROOT}/hf-ctl-run.log"
fi
VM_ID="$(printf '%s\n' "${RUN_OUTPUT}" | sed -n -E -e 's/.*VM ([0-9]+) created.*/\1/p' -e 's/.*VM .* created \(id=([0-9]+),.*/\1/p' | tail -n1)"
[[ "${VM_ID}" =~ ^[0-9]+$ ]] || die "could not parse VM id from hf-ctl run output; see ${OUT_ROOT}/hf-ctl-run.log"

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  metrics --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-metrics-before.json" 2>"${OUT_ROOT}/hf-ctl-metrics-before.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  list >"${OUT_ROOT}/hf-ctl-list-before.json" 2>"${OUT_ROOT}/hf-ctl-list-before.err" || true

note "running shared memcached driver against ${DRIVER_ADDR}"
driver_cmd=(
  "${REPO_ROOT}/eval/memcached/target/release/memcached-driver"
  --addr "${DRIVER_ADDR}" \
  --profile "${PROFILE}" \
  --keyspace "${KEYSPACE}" \
  --value-bytes "${VALUE_BYTES}" \
  --cache-mb "${CACHE_MB}" \
  --connections "${CONNECTIONS}" \
  --pipeline-window "${PIPELINE_WINDOW}" \
  --rate-rps "${RATE_RPS}" \
  --duration "${DURATION}" \
  --warmup-ops "${WARMUP_OPS}" \
  --seed "${SEED}" \
  --backend-label hyperflux \
  --server-tsc-khz "${server_tsc_khz}" \
  --out "${DRIVER_OUT}"
)
if [[ -n "${RATE_PHASES}" ]]; then
  IFS=',' read -r -a rate_phase_specs <<<"${RATE_PHASES}"
  for rate_phase_spec in "${rate_phase_specs[@]}"; do
    [[ -n "${rate_phase_spec}" ]] || die "RATE_PHASES contains an empty phase"
    driver_cmd+=(--rate-phase "${rate_phase_spec}")
  done
fi
if [[ -n "${LOCAL_PORT_BASE}" ]]; then
  driver_cmd+=(--local-port-base "${LOCAL_PORT_BASE}")
fi
driver_status=0
testbed_spawn_driver "${driver_cmd[@]}"
wait "${TESTBED_DRIVER_PID}" || driver_status=$?

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  metrics --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-metrics.json" 2>"${OUT_ROOT}/hf-ctl-metrics.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  list >"${OUT_ROOT}/hf-ctl-list.json" 2>"${OUT_ROOT}/hf-ctl-list.err" || true

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  bench-metrics --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-bench-metrics.json" 2>"${OUT_ROOT}/hf-ctl-bench-metrics.err" || true

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" \
  --socket "${FLUXION_SOCKET}" \
  info >"${OUT_ROOT}/hf-ctl-info.json" 2>"${OUT_ROOT}/hf-ctl-info.err" || true

note "result directory: ${OUT_ROOT}"
exit "${driver_status}"
