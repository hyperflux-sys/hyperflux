#!/usr/bin/env bash
# Direct Linux baseline for the shared minimal HTTP LC workload, driven by wrk2.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

LOG_PREFIX="[webserver-linux]"
SERVER_PID=""

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

cleanup() {
  local rc=$?
  if [[ -n "${SERVER_PID}" ]]; then
    kill "${SERVER_PID}" >/dev/null 2>&1 || true
    wait "${SERVER_PID}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/webserver-linux/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
SERVER_LOG="${OUT_ROOT}/server.log"
LISTEN_ADDR="${LISTEN_ADDR:-127.0.0.1}"
PORT="${PORT:-8080}"
DRIVER_ADDR="${DRIVER_ADDR:-${LISTEN_ADDR}:${PORT}}"
ENDPOINT="${ENDPOINT:-compute:32000}"
THREADS="${THREADS:-4}"
CONNECTIONS="${CONNECTIONS:-64}"
RATE_RPS="${RATE_RPS:-10000}"
RATE_PHASES="${RATE_PHASES:-}"
DURATION="${DURATION:-10}"
WARMUP_SECONDS="${WARMUP_SECONDS:-3}"
SERVER_CORES="${SERVER_CORES:-0-3}"
DRIVER_AFFINITY_CORES="${DRIVER_AFFINITY_CORES:-}"
bench_require_client_cpus DRIVER_AFFINITY_CORES "${DRIVER_AFFINITY_CORES}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-4096}"
DEFAULT_COMPUTE_ITERS="${DEFAULT_COMPUTE_ITERS:-32000}"

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}"

tcp_open() {
  local host="$1"
  local port="$2"
  if (exec 3<>"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
    exec 3>&-
    exec 3<&-
    return 0
  fi
  return 1
}

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local retries="${3:-200}"
  while (( retries > 0 )); do
    if tcp_open "${host}" "${port}"; then
      return 0
    fi
    if [[ -n "${SERVER_PID}" ]] && ! kill -0 "${SERVER_PID}" >/dev/null 2>&1; then
      sed 's/^/[webserver] /' "${SERVER_LOG}" >&2 || true
      die "webserver-linux exited before accepting TCP connections"
    fi
    retries=$((retries - 1))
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
  printf 'server_cores=%s\n' "${SERVER_CORES}"
  printf 'driver_affinity_cores=%s\n' "${DRIVER_AFFINITY_CORES:-disabled}"
  printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
  printf 'default_compute_iters=%s\n' "${DEFAULT_COMPUTE_ITERS}"
} >"${OUT_ROOT}/run.env"

note "building shared Linux webserver and wrk2 driver"
( cd "${REPO_ROOT}/hyperflux/apps/webserver" && \
  cargo build -p webserver-linux --release --target x86_64-unknown-linux-gnu ) >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/webserver/Cargo.toml" --release >/dev/null
WRK2_BIN="$("${REPO_ROOT}/eval/webserver/scripts/build-wrk2.sh" --build)"

if tcp_open "${LISTEN_ADDR}" "${PORT}"; then
  die "TCP ${DRIVER_ADDR} is already listening; refusing to run against an unmanaged server"
fi

note "starting webserver-linux on ${DRIVER_ADDR} pinned to ${SERVER_CORES}"
taskset -c "${SERVER_CORES}" \
  "${REPO_ROOT}/hyperflux/apps/webserver/target/x86_64-unknown-linux-gnu/release/webserver-linux" \
  --addr "${LISTEN_ADDR}" \
  --port "${PORT}" \
  --max-connections "${MAX_CONNECTIONS}" \
  --default-compute-iters "${DEFAULT_COMPUTE_ITERS}" \
  >"${SERVER_LOG}" 2>&1 &
SERVER_PID=$!

wait_for_tcp "${LISTEN_ADDR}" "${PORT}" 200 || {
  sed 's/^/[webserver] /' "${SERVER_LOG}" >&2 || true
  die "timed out waiting for webserver-linux at ${DRIVER_ADDR}"
}

note "running wrk2 driver against ${DRIVER_ADDR}"
driver_cmd=(
  "${REPO_ROOT}/eval/webserver/target/release/webserver-wrk2-driver"
  --addr "${DRIVER_ADDR}"
  --endpoint "${ENDPOINT}"
  --threads "${THREADS}"
  --connections "${CONNECTIONS}"
  --rate-rps "${RATE_RPS}"
  "${rate_phase_args[@]}"
  --duration "${DURATION}"
  --warmup-seconds "${WARMUP_SECONDS}"
  --backend-label linux
  --wrk2 "${WRK2_BIN}"
  --out "${DRIVER_OUT}"
)
if [[ -n "${DRIVER_AFFINITY_CORES}" ]]; then
  taskset -c "${DRIVER_AFFINITY_CORES}" "${driver_cmd[@]}"
else
  "${driver_cmd[@]}"
fi

if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
  die "driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
fi

note "result directory: ${OUT_ROOT}"
