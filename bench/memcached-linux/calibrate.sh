#!/usr/bin/env bash
# Simple static-core offered-load sweep for the upstream Linux memcached baseline.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[memcached-linux-calibrate]"

note() {
  echo "${LOG_PREFIX} $*" >&2
}

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-linux-calibration/$(date -u +%Y%m%dT%H%M%SZ)}"
RATES="${RATES:-5000 10000 20000 32000 48000 64000}"
CORE_SPECS="${CORE_SPECS:-4:0-3 8:0-7}"
PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-64}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"
PORT_BASE="${PORT_BASE:-11211}"

mkdir -p "${OUT_ROOT}"

{
  printf 'rates=%s\n' "${RATES}"
  printf 'core_specs=%s\n' "${CORE_SPECS}"
  printf 'profile=%s\n' "${PROFILE}"
  printf 'keyspace=%s\n' "${KEYSPACE}"
  printf 'value_bytes=%s\n' "${VALUE_BYTES}"
  printf 'cache_mb=%s\n' "${CACHE_MB}"
  printf 'connections=%s\n' "${CONNECTIONS}"
  printf 'pipeline_window=%s\n' "${PIPELINE_WINDOW}"
  printf 'duration=%s\n' "${DURATION}"
  printf 'warmup_ops=%s\n' "${WARMUP_OPS}"
  printf 'seed=%s\n' "${SEED}"
} >"${OUT_ROOT}/calibration.env"

idx=0
for core_spec in ${CORE_SPECS}; do
  label="${core_spec%%:*}"
  cores="${core_spec#*:}"
  for rate in ${RATES}; do
    port=$((PORT_BASE + idx))
    run_dir="${OUT_ROOT}/cores-${label}/rps-${rate}"
    note "running cores=${cores} threads=${label} rate=${rate} port=${port}"
    OUT_ROOT="${run_dir}" \
    SERVER_CORES="${cores}" \
    THREADS="${label}" \
    PORT="${port}" \
    PROFILE="${PROFILE}" \
    KEYSPACE="${KEYSPACE}" \
    VALUE_BYTES="${VALUE_BYTES}" \
    CACHE_MB="${CACHE_MB}" \
    CONNECTIONS="${CONNECTIONS}" \
    PIPELINE_WINDOW="${PIPELINE_WINDOW}" \
    RATE_RPS="${rate}" \
    DURATION="${DURATION}" \
    WARMUP_OPS="${WARMUP_OPS}" \
    SEED="${SEED}" \
      "${SCRIPT_DIR}/run.sh"
    idx=$((idx + 1))
  done
done

note "calibration result directory: ${OUT_ROOT}"
