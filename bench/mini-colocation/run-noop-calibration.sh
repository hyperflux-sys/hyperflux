#!/usr/bin/env bash
# Run same-path memcached/noop calibration for Firecracker static and HyperFlux.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[mini-colocation-noop-calibration]"

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

usage() {
  cat >&2 <<'EOF'
Usage:
  bench/mini-colocation/run-noop-calibration.sh [options]

Options:
  --rate QPS             Constant LC offered load [default: 50000]
  --duration SEC         Total duration including warmup [default: 40]
  --warmup SEC           Unmeasured warmup phase [default: 10]
  --pre SEC              Pre-burst measured phase [default: 10]
  --burst SEC            Burst measured phase [default: 10]
  --post SEC             Post-burst measured phase [default: 10]
  --be APP               BE app [default: x264]
  --out-root DIR         Output root [default: results/mini-colocation/noop-calibration-<stamp>]
  --dry-run              Generate delegated manifests without running workloads
  --help                 Show this help

Environment such as X264_CONNECTIONS, X264_WORKERS, MEMCACHED_CONNECTIONS,
PROFILE, VALUE_BYTES, and CACHE_MB is passed through to run.sh.
EOF
}

RATE_QPS="50000"
DURATION="40"
WARMUP_S="10"
PRE_S="10"
BURST_S="10"
POST_S="10"
BE_APP="x264"
OUT_ROOT=""
DRY_RUN=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --rate) RATE_QPS="${2:-}"; shift 2 ;;
    --duration) DURATION="${2:-}"; shift 2 ;;
    --warmup) WARMUP_S="${2:-}"; shift 2 ;;
    --pre) PRE_S="${2:-}"; shift 2 ;;
    --burst) BURST_S="${2:-}"; shift 2 ;;
    --post) POST_S="${2:-}"; shift 2 ;;
    --be) BE_APP="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

[[ "${RATE_QPS}" =~ ^[1-9][0-9]*$ ]] || die "--rate must be a positive integer"
[[ "${DURATION}" =~ ^[1-9][0-9]*$ ]] || die "--duration must be a positive integer"
[[ "${WARMUP_S}" =~ ^[0-9]+$ ]] || die "--warmup must be a non-negative integer"
[[ "${PRE_S}" =~ ^[1-9][0-9]*$ ]] || die "--pre must be a positive integer"
[[ "${BURST_S}" =~ ^[1-9][0-9]*$ ]] || die "--burst must be a positive integer"
[[ "${POST_S}" =~ ^[1-9][0-9]*$ ]] || die "--post must be a positive integer"
[[ $((WARMUP_S + PRE_S + BURST_S + POST_S)) -eq "${DURATION}" ]] \
  || die "--warmup + --pre + --burst + --post must equal --duration"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation/noop-calibration-${RATE_QPS}-${STAMP}}"
mkdir -p "${OUT_ROOT}"

run_cell() {
  local label="$1"
  local lc_app="$2"
  local mode="$3"
  local cell_dir="${OUT_ROOT}/${label}"
  local -a args=(
    --mode "${mode}"
    --lc "${lc_app}"
    --be "${BE_APP}"
    --rate-low "${RATE_QPS}"
    --rate-high "${RATE_QPS}"
    --duration "${DURATION}"
    --warmup "${WARMUP_S}"
    --pre "${PRE_S}"
    --burst "${BURST_S}"
    --post "${POST_S}"
    --be-phase burst
    --out-root "${cell_dir}"
  )
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi
  note "start ${label}: mode=${mode} lc=${lc_app} rate=${RATE_QPS} out=${cell_dir}"
  if [[ "${mode}" == "fc-static" ]]; then
    FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-1}" "${SCRIPT_DIR}/run.sh" "${args[@]}" \
      >"${OUT_ROOT}/${label}.log" 2>&1
  else
    "${SCRIPT_DIR}/run.sh" "${args[@]}" >"${OUT_ROOT}/${label}.log" 2>&1
  fi
  note "done ${label}"
}

run_cell fc-static-memcached memcached fc-static
run_cell fc-static-noop memcached-noop fc-static
run_cell hyperflux-memcached memcached hyperflux
run_cell hyperflux-noop memcached-noop hyperflux

if [[ "${DRY_RUN}" == "0" ]]; then
  "${SCRIPT_DIR}/analyze-noop-calibration.py" "${OUT_ROOT}"
fi

note "result root: ${OUT_ROOT}"
