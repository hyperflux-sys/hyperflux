#!/usr/bin/env bash
# HyperFlux x264 best-effort benchmark through Fluxion Packet networking.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"

LOG_PREFIX="[hyperflux-x264]"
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

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/hyperflux-x264/$(date -u +%Y%m%dT%H%M%SZ)}"
CONFIG="${CONFIG:-${REPO_ROOT}/configs/hyperflux/x264-hyperflux.toml}"
DRIVER_OUT="${OUT_ROOT}/driver"
FLUXION_TELEMETRY="${OUT_ROOT}/fluxion-telemetry.jsonl"
FLUXION_LOG="${OUT_ROOT}/fluxion.log"
X264_CONFIG_DIR="${OUT_ROOT}/guest-config"
PACKET_HOST_IFACE="${PACKET_HOST_IFACE:-hf-x264-host}"
PACKET_DPDK_IFACE="${PACKET_DPDK_IFACE:-hf-x264-dpdk}"
PACKET_HOST_CIDR="${PACKET_HOST_CIDR:-10.77.0.1/24}"
GUEST_IP="${GUEST_IP:-10.77.0.50}"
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
VM_MAX_CORES="${VM_MAX_CORES:-8}"
VM_MEMORY_MB="${VM_MEMORY_MB:-512}"
VM_GUARANTEED_CORES="${VM_GUARANTEED_CORES:-1}"
VM_SPINNING_VCPUS="${VM_SPINNING_VCPUS:-0}"
VM_ALLOWED_CORES="${VM_ALLOWED_CORES:-0-7}"
WORKERS="${WORKERS:-${VM_MAX_CORES}}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-4096}"
GUEST_ENV="${GUEST_ENV:-}"
FLUXION_ALLOWED_CORES="${FLUXION_ALLOWED_CORES:-0-7}"
FLUXION_SERVICE_CORES="${FLUXION_SERVICE_CORES:-}"
FLUXION_CONTROL_CORE="${FLUXION_CONTROL_CORE:-8}"
FLUXION_DATAPLANE_CORE="${FLUXION_DATAPLANE_CORE:-9}"
FLUXION_NET_CORE="${FLUXION_NET_CORE:-10}"
HOST_AFFINITY_CORES="${HOST_AFFINITY_CORES:-}"
ACTUATION_BACKEND="${ACTUATION_BACKEND:-kflux}"
BOOT_TIMEOUT_SECONDS="${BOOT_TIMEOUT_SECONDS:-90}"

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}"

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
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
  if ! "${REPO_ROOT}/hyperflux/scripts/build-dpdk.sh" --check >/dev/null 2>&1; then
    note "repo-local DPDK is missing; building it now"
    "${REPO_ROOT}/hyperflux/scripts/build-dpdk.sh" --build
  fi
  "${REPO_ROOT}/hyperflux/scripts/build-dpdk.sh" --print-pkg-config-path
}

setup_packet_links() {
  [[ "${PACKET_HOST_CIDR}" == "${GUEST_IP%.*}.1/"* || "${PACKET_HOST_CIDR}" == "10.77.0.1/"* ]] \
    || die "PACKET_HOST_CIDR=${PACKET_HOST_CIDR} must match the x264 guest subnet"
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

tcp_open() {
  local host="$1"
  local port="$2"
  timeout 0.2 bash -c 'exec 3<>"/dev/tcp/${1}/${2}"' _ "${host}" "${port}" >/dev/null 2>&1
}

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local deadline=$((SECONDS + BOOT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if tcp_open "${host}" "${port}"; then
      return 0
    fi
    if [[ -n "${FLUXION_PID}" ]] && ! kill -0 "${FLUXION_PID}" >/dev/null 2>&1; then
      sed 's/^/[fluxion] /' "${FLUXION_LOG}" >&2 || true
      die "Fluxion exited before x264 accepted TCP connections"
    fi
    sleep 0.05
  done
  return 1
}

write_run_env() {
  {
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'config=%s\n' "${CONFIG}"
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
    printf 'x264_config_dir=%s\n' "${X264_CONFIG_DIR}"
    printf 'vm_max_cores=%s\n' "${VM_MAX_CORES}"
    printf 'vm_memory_mb=%s\n' "${VM_MEMORY_MB}"
    printf 'vm_guaranteed_cores=%s\n' "${VM_GUARANTEED_CORES}"
    printf 'vm_spinning_vcpus=%s\n' "${VM_SPINNING_VCPUS}"
    printf 'vm_allowed_cores=%s\n' "${VM_ALLOWED_CORES}"
    printf 'fluxion_allowed_cores=%s\n' "${FLUXION_ALLOWED_CORES}"
    printf 'fluxion_service_cores=%s\n' "${FLUXION_SERVICE_CORES:-disabled}"
    printf 'actuation_backend=%s\n' "${ACTUATION_BACKEND}"
    printf 'packet_host_iface=%s\n' "${PACKET_HOST_IFACE}"
    printf 'packet_dpdk_iface=%s\n' "${PACKET_DPDK_IFACE}"
  } >"${OUT_ROOT}/run.env"
}

write_x264_run_cfg() {
  mkdir -p "${X264_CONFIG_DIR}"
  cat >"${X264_CONFIG_DIR}/run.cfg" <<EOF
# Generated by bench/hyperflux-x264/run.sh.
# Keep in sync with the Firecracker boot args and driver request shape.
port=${PORT}
max_connections=${MAX_CONNECTIONS}
workers=${WORKERS}
default_width=${WIDTH}
default_height=${HEIGHT}
default_frames=${FRAMES}
default_qp=${QP}
default_search_range=${SEARCH_RANGE}
EOF
}

command -v cargo >/dev/null 2>&1 || die "cargo required"
command -v python3 >/dev/null 2>&1 || die "python3 required"
case "${ACTUATION_BACKEND}" in
  affinity|kflux) ;;
  *) die "ACTUATION_BACKEND must be kflux or affinity" ;;
esac

note "building x264 guest, driver, fluxion, and hf-ctl"
( cd "${REPO_ROOT}/hyperflux/apps/x264" && \
  cargo build -p x264-hyperflux --release --target x86_64-unknown-none ) >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/x264/Cargo.toml" --release --bin x264-driver >/dev/null
PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH
DPDK_LIB_DIR="$(PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --variable=libdir libdpdk || true)"
if [[ -n "${DPDK_LIB_DIR}" ]]; then
  export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi
setup_packet_links
( cd "${REPO_ROOT}/hyperflux" && PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" cargo build --release -p fluxion --features dpdk-net ) >/dev/null
( cd "${REPO_ROOT}/hyperflux" && cargo build --release -p hf-ctl ) >/dev/null

if [[ "${ACTUATION_BACKEND}" == "kflux" ]]; then
  ensure_kflux
fi

SOCKET_DIR="$(mktemp -d -t hf-x264.XXXXXX)"
FLUXION_SOCKET="${SOCKET_DIR}/fluxion.sock"
export FLUXION_SOCKET

write_run_env
write_x264_run_cfg

note "starting Fluxion with ${ACTUATION_BACKEND} backend"
fluxion_cmd=(
  "${REPO_ROOT}/hyperflux/target/release/fluxion"
  --socket "${FLUXION_SOCKET}"
  --actuation-backend "${ACTUATION_BACKEND}"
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

run_root env "PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}" "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}" \
  "${fluxion_cmd[@]}" >"${FLUXION_LOG}" 2>&1 &
FLUXION_PID=$!

for _ in $(seq 1 100); do
  if [[ -S "${FLUXION_SOCKET}" ]]; then
    break
  fi
  if ! kill -0 "${FLUXION_PID}" 2>/dev/null; then
    sed 's/^/[fluxion] /' "${FLUXION_LOG}" >&2 || true
    die "Fluxion exited before opening socket"
  fi
  sleep 0.1
done
[[ -S "${FLUXION_SOCKET}" ]] || die "Fluxion did not open ${FLUXION_SOCKET}"

note "creating and booting x264 best-effort VM"
run_cmd=(
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl"
  --socket "${FLUXION_SOCKET}"
  run
  --config "${CONFIG}"
  --max-cores "${VM_MAX_CORES}"
  --memory "${VM_MEMORY_MB}"
  --guaranteed-cores "${VM_GUARANTEED_CORES}"
  --spinning-vcpus "${VM_SPINNING_VCPUS}"
)
if [[ -n "${VM_ALLOWED_CORES}" ]]; then
  run_cmd+=(--allowed-cores "${VM_ALLOWED_CORES}")
fi
run_cmd+=(--attach-dir "config=${X264_CONFIG_DIR}")
if [[ -n "${GUEST_ENV}" ]]; then
  read -r -a guest_env_pairs <<<"${GUEST_ENV}"
  for guest_env_pair in "${guest_env_pairs[@]}"; do
    run_cmd+=(--env "${guest_env_pair}")
  done
fi
set +e
RUN_OUTPUT="$("${run_cmd[@]}" 2>&1)"
run_status=$?
set -e
printf '%s\n' "${RUN_OUTPUT}" >"${OUT_ROOT}/hf-ctl-run.log"
if [[ "${run_status}" -ne 0 ]]; then
  sed 's/^/[hf-ctl run] /' "${OUT_ROOT}/hf-ctl-run.log" >&2 || true
  die "hf-ctl run failed with status ${run_status}"
fi
VM_ID="$(printf '%s\n' "${RUN_OUTPUT}" | sed -n 's/.*VM \([0-9][0-9]*\) created.*/\1/p' | tail -n1)"
[[ "${VM_ID}" =~ ^[0-9]+$ ]] || die "could not parse VM id from hf-ctl run output; see ${OUT_ROOT}/hf-ctl-run.log"

wait_for_tcp "${GUEST_IP}" "${PORT}" || {
  "${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" serial-output --vm "${VM_ID}" \
    >"${OUT_ROOT}/serial-timeout.json" 2>"${OUT_ROOT}/serial-timeout.err" || true
  sed 's/^/[fluxion] /' "${FLUXION_LOG}" >&2 || true
  die "timed out waiting for x264 at ${DRIVER_ADDR}"
}

note "running closed-loop driver against ${DRIVER_ADDR}"
driver_cmd=(
  "${REPO_ROOT}/eval/x264/target/release/x264-driver"
  --addr "${DRIVER_ADDR}"
  --duration-sec "${DURATION}"
  --connections "${CONNECTIONS}"
  --width "${WIDTH}"
  --height "${HEIGHT}"
  --frames "${FRAMES}"
  --qp "${QP}"
  --search-range "${SEARCH_RANGE}"
  --seed "${SEED}"
  --backend-label hyperflux
  --out "${DRIVER_OUT}"
  --summary-json "${DRIVER_OUT}/summary.json"
  --telemetry-log "${DRIVER_OUT}/telemetry.jsonl"
)
driver_status=0
driver_launch_cmd=("${driver_cmd[@]}")
if [[ -n "${HOST_AFFINITY_CORES}" ]]; then
  driver_launch_cmd=(taskset -c "${HOST_AFFINITY_CORES}" "${driver_launch_cmd[@]}")
fi
"${driver_launch_cmd[@]}" >"${DRIVER_OUT}/stdout.log" 2>"${DRIVER_OUT}/stderr.log" || driver_status=$?

"${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" \
  metrics --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-metrics.json" 2>"${OUT_ROOT}/hf-ctl-metrics.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" \
  bench-metrics --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-bench-metrics.json" 2>"${OUT_ROOT}/hf-ctl-bench-metrics.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" \
  serial-output --vm "${VM_ID}" >"${OUT_ROOT}/hf-ctl-serial.json" 2>"${OUT_ROOT}/hf-ctl-serial.err" || true
"${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" \
  info >"${OUT_ROOT}/hf-ctl-info.json" 2>"${OUT_ROOT}/hf-ctl-info.err" || true

if [[ "${driver_status}" -ne 0 ]]; then
  sed 's/^/[x264-driver] /' "${DRIVER_OUT}/stderr.log" >&2 || true
  die "x264-driver failed with status ${driver_status}"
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
    "backend=hyperflux "
    f"requests={data['successful_requests']} "
    f"throughput_req_s={data['throughput_req_s']:.2f} "
    f"p50_ms={data['p50_ns']/1e6:.3f} "
    f"p95_ms={data['p95_ns']/1e6:.3f} "
    f"p99_ms={data['p99_ns']/1e6:.3f} "
    f"max_ms={data['max_ns']/1e6:.3f}"
)
PY

note "result directory: ${OUT_ROOT}"
