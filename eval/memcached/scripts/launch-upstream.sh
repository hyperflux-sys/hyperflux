#!/usr/bin/env bash
# Supervised launcher for the upstream Linux memcached baseline.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
BIN="${MEMCACHED_UPSTREAM_BIN:-${ROOT}/eval/memcached/build/upstream/install/bin/memcached}"
RUN_DIR="${RUN_DIR:-${ROOT}/eval/memcached/build/upstream/run}"
LISTEN_ADDR="${LISTEN_ADDR:-127.0.0.1}"
PORT="${PORT:-11211}"
CACHE_MB="${CACHE_MB:-64}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-1024}"
SERVER_CORES="${SERVER_CORES:-0-3}"
THREADS="${THREADS:-}"

die() {
  echo "[memcached][launch] ERROR: $*" >&2
  exit 1
}

count_core_list() {
  local spec="$1"
  local total=0
  local token start end
  IFS=',' read -ra parts <<<"${spec}"
  for token in "${parts[@]}"; do
    token="${token//[[:space:]]/}"
    [[ -n "${token}" ]] || continue
    if [[ "${token}" =~ ^([0-9]+)-([0-9]+)$ ]]; then
      start="${BASH_REMATCH[1]}"
      end="${BASH_REMATCH[2]}"
      (( end >= start )) || die "invalid SERVER_CORES range: ${token}"
      total=$(( total + end - start + 1 ))
    elif [[ "${token}" =~ ^[0-9]+$ ]]; then
      total=$(( total + 1 ))
    else
      die "invalid SERVER_CORES token: ${token}"
    fi
  done
  (( total > 0 )) || die "SERVER_CORES must name at least one core"
  printf '%s\n' "${total}"
}

shell_join() {
  local out="" arg
  for arg in "$@"; do
    printf -v arg '%q' "${arg}"
    out+="${arg} "
  done
  printf '%s\n' "${out% }"
}

[[ -x "${BIN}" ]] || die "memcached binary not executable: ${BIN}"
command -v taskset >/dev/null 2>&1 || die "taskset not found; run eval/memcached/scripts/install-deps.sh --install"

if [[ -z "${THREADS}" ]]; then
  THREADS="$(count_core_list "${SERVER_CORES}")"
fi
[[ "${THREADS}" =~ ^[0-9]+$ && "${THREADS}" -gt 0 ]] || die "THREADS must be a positive integer"

mkdir -p "${RUN_DIR}"

VERSION_FILE="${RUN_DIR}/memcached.version"
PID_FILE="${RUN_DIR}/memcached.pid"
LOG_FILE="${RUN_DIR}/memcached.log"
LAUNCH_ENV="${RUN_DIR}/launch.env"
BUILD_MANIFEST="${ROOT}/eval/memcached/build/upstream/build-manifest.json"

"${BIN}" -h >"${VERSION_FILE}" 2>&1 || true
if [[ -r "${BUILD_MANIFEST}" ]]; then
  cp "${BUILD_MANIFEST}" "${RUN_DIR}/build-manifest.json"
fi

cmd=(
  taskset -c "${SERVER_CORES}"
  "${BIN}"
  -l "${LISTEN_ADDR}"
  -p "${PORT}"
  -U 0
  -m "${CACHE_MB}"
  -t "${THREADS}"
  -c "${MAX_CONNECTIONS}"
)

{
  printf 'binary=%s\n' "${BIN}"
  printf 'listen_addr=%s\n' "${LISTEN_ADDR}"
  printf 'port=%s\n' "${PORT}"
  printf 'cache_mb=%s\n' "${CACHE_MB}"
  printf 'max_connections=%s\n' "${MAX_CONNECTIONS}"
  printf 'server_cores=%s\n' "${SERVER_CORES}"
  printf 'threads=%s\n' "${THREADS}"
  printf 'command=%s\n' "$(shell_join "${cmd[@]}")"
} >"${LAUNCH_ENV}"

echo "[memcached][launch] starting: $(shell_join "${cmd[@]}")" >&2
"${cmd[@]}" >"${LOG_FILE}" 2>&1 &
MEMCACHED_PID=$!
printf '%s\n' "${MEMCACHED_PID}" >"${PID_FILE}"

cleanup() {
  local rc=$?
  if kill -0 "${MEMCACHED_PID}" >/dev/null 2>&1; then
    kill "${MEMCACHED_PID}" >/dev/null 2>&1 || true
    wait "${MEMCACHED_PID}" >/dev/null 2>&1 || true
  fi
  exit "${rc}"
}
trap cleanup INT TERM EXIT

wait "${MEMCACHED_PID}"
