#!/usr/bin/env bash
# Direct upstream Linux memcached baseline run with the shared workload driver.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/common.sh"

LOG_PREFIX="[memcached-linux]"
LAUNCHER_PID=""

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

cleanup() {
  local rc=$?
  if [[ -n "${LAUNCHER_PID}" ]]; then
    kill "${LAUNCHER_PID}" >/dev/null 2>&1 || true
    wait "${LAUNCHER_PID}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-linux/$(date -u +%Y%m%dT%H%M%SZ)}"
DRIVER_OUT="${OUT_ROOT}/driver"
SERVER_RUN_DIR="${OUT_ROOT}/server"
LAUNCHER_LOG="${OUT_ROOT}/launcher.log"
BUILD_LOG="${OUT_ROOT}/build-upstream.log"
LISTEN_ADDR="${LISTEN_ADDR:-127.0.0.1}"
PORT="${PORT:-11211}"
DRIVER_ADDR="${DRIVER_ADDR:-${LISTEN_ADDR}:${PORT}}"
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
SERVER_CORES="${SERVER_CORES:-0-3}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-1024}"
THREADS="${THREADS:-}"

mkdir -p "${OUT_ROOT}" "${DRIVER_OUT}" "${SERVER_RUN_DIR}"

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
    if [[ -n "${LAUNCHER_PID}" ]] && ! kill -0 "${LAUNCHER_PID}" >/dev/null 2>&1; then
      sed 's/^/[memcached-daemon] /' "${SERVER_RUN_DIR}/memcached.log" >&2 || true
      die "upstream memcached exited before accepting TCP connections"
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
    printf 'server_cores=%s\n' "${SERVER_CORES}"
    printf 'threads=%s\n' "${THREADS:-auto}"
    printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
  } >"${OUT_ROOT}/run.env"
}

write_run_env

note "checking upstream memcached build dependencies"
"${REPO_ROOT}/eval/memcached/scripts/install-deps.sh" --check

note "building upstream memcached"
UPSTREAM_BIN="$("${REPO_ROOT}/eval/memcached/scripts/build-upstream.sh" 2>"${BUILD_LOG}")"
[[ -x "${UPSTREAM_BIN}" ]] || die "build did not produce an executable memcached binary: ${UPSTREAM_BIN}"

note "building shared memcached driver"
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null

if tcp_open "${LISTEN_ADDR}" "${PORT}"; then
  die "TCP ${DRIVER_ADDR} is already listening; refusing to run against an unmanaged daemon"
fi

note "starting upstream daemon on ${DRIVER_ADDR} pinned to ${SERVER_CORES}"
RUN_DIR="${SERVER_RUN_DIR}" \
MEMCACHED_UPSTREAM_BIN="${UPSTREAM_BIN}" \
LISTEN_ADDR="${LISTEN_ADDR}" \
PORT="${PORT}" \
CACHE_MB="${CACHE_MB}" \
MAX_CONNECTIONS="${MAX_CONNECTIONS}" \
SERVER_CORES="${SERVER_CORES}" \
THREADS="${THREADS}" \
  "${REPO_ROOT}/eval/memcached/scripts/launch-upstream.sh" >"${LAUNCHER_LOG}" 2>&1 &
LAUNCHER_PID=$!

wait_for_tcp "${LISTEN_ADDR}" "${PORT}" 200 || {
  sed 's/^/[launcher] /' "${LAUNCHER_LOG}" >&2 || true
  sed 's/^/[memcached-daemon] /' "${SERVER_RUN_DIR}/memcached.log" >&2 || true
  die "timed out waiting for upstream memcached at ${DRIVER_ADDR}"
}

note "running shared driver against upstream memcached"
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
  "${rate_phase_args[@]}" \
  --duration "${DURATION}" \
  --warmup-ops "${WARMUP_OPS}" \
  --seed "${SEED}" \
  --backend-label linux \
  --out "${DRIVER_OUT}"
)
if [[ -n "${LOCAL_PORT_BASE}" ]]; then
  driver_cmd+=(--local-port-base "${LOCAL_PORT_BASE}")
fi
"${driver_cmd[@]}"

if ! grep -q '"errors": 0' "${DRIVER_OUT}/summary.json"; then
  die "driver reported nonzero errors; see ${DRIVER_OUT}/summary.json"
fi

note "result directory: ${OUT_ROOT}"
