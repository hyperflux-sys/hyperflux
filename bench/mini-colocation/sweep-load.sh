#!/usr/bin/env bash
# Sweep LC offered load through bench/mini-colocation/run.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[mini-colocation-sweep]"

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
  bench/mini-colocation/sweep-load.sh --mode MODE --lc APP --rates "R1 R2 ..." [options]

Options are forwarded to run.sh where possible:
  --be APP
  --duration SEC
  --warmup SEC
  --pre SEC
  --burst SEC
  --post SEC
  --rate-low QPS
  --actuation kflux|affinity   HyperFlux actuation [default: kflux; affinity is fallback/debug]
  --constant-rate              For hyperflux/fc-static, pass each rate as both low and high
  --out-root DIR
  --dry-run                    Generate delegated manifests without running workloads

For fc-alone, each rate is passed as --rate and run.sh expands it into the
same warmup/pre/burst/post phase shape used by the colocation modes.
For hyperflux and fc-static, each rate is passed as --rate-high by default.
With --constant-rate, each rate is passed as both --rate-low and --rate-high.
EOF
}

MODE=""
LC_APP=""
BE_APP="tpch"
RATES=""
DURATION="30"
WARMUP_S="0"
PRE_S=""
BURST_S=""
POST_S=""
RATE_LOW_QPS="5000"
ACTUATION="kflux"
CONSTANT_RATE=0
OUT_ROOT=""
DRY_RUN=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --mode) MODE="${2:-}"; shift 2 ;;
    --lc) LC_APP="${2:-}"; shift 2 ;;
    --be) BE_APP="${2:-}"; shift 2 ;;
    --rates) RATES="${2:-}"; shift 2 ;;
    --duration) DURATION="${2:-}"; shift 2 ;;
    --warmup) WARMUP_S="${2:-}"; shift 2 ;;
    --pre) PRE_S="${2:-}"; shift 2 ;;
    --burst) BURST_S="${2:-}"; shift 2 ;;
    --post) POST_S="${2:-}"; shift 2 ;;
    --rate-low) RATE_LOW_QPS="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --constant-rate) CONSTANT_RATE=1; shift ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

[[ -n "${MODE}" ]] || die "--mode is required"
[[ -n "${LC_APP}" ]] || die "--lc is required"
[[ -n "${RATES}" ]] || die "--rates is required"

phase_args=(
  --duration "${DURATION}"
  --warmup "${WARMUP_S}"
)
if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" ]]; then
  [[ -n "${PRE_S}" && -n "${BURST_S}" && -n "${POST_S}" ]] \
    || die "--pre, --burst, and --post must be supplied together"
  phase_args+=(--pre "${PRE_S}" --burst "${BURST_S}" --post "${POST_S}")
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation-sweep/${STAMP}}"
mkdir -p "${OUT_ROOT}"

SUMMARY="${OUT_ROOT}/sweep-summary.csv"
printf 'rate,exit_code,result_dir\n' >"${SUMMARY}"

for rate in ${RATES}; do
  [[ "${rate}" =~ ^[1-9][0-9]*$ ]] || die "rate must be a positive integer, got '${rate}'"
  case_dir="${OUT_ROOT}/rate-${rate}"
  note "rate=${rate} out=${case_dir}"
  rc=0
  if [[ "${MODE}" == "hyperflux" || "${MODE}" == "fc-static" ]]; then
    rate_low_for_case="${RATE_LOW_QPS}"
    if [[ "${CONSTANT_RATE}" == "1" ]]; then
      rate_low_for_case="${rate}"
      note "constant LC rate: low=${rate_low_for_case} high=${rate}"
    else
      note "step LC rate: low=${rate_low_for_case} high=${rate}"
    fi
    run_args=(
      --mode "${MODE}"
      --lc "${LC_APP}"
      --be "${BE_APP}"
      --rate-low "${rate_low_for_case}"
      --rate-high "${rate}"
      "${phase_args[@]}"
      --actuation "${ACTUATION}"
      --out-root "${case_dir}"
    )
    if [[ "${DRY_RUN}" == "1" ]]; then
      run_args+=(--dry-run)
    fi
    "${SCRIPT_DIR}/run.sh" "${run_args[@]}" || rc=$?
  else
    run_args=(
      --mode "${MODE}"
      --lc "${LC_APP}"
      --be "${BE_APP}"
      --rate "${rate}"
      "${phase_args[@]}"
      --out-root "${case_dir}"
    )
    if [[ "${DRY_RUN}" == "1" ]]; then
      run_args+=(--dry-run)
    fi
    "${SCRIPT_DIR}/run.sh" "${run_args[@]}" || rc=$?
  fi
  printf '%s,%s,%s\n' "${rate}" "${rc}" "${case_dir}" >>"${SUMMARY}"
  if [[ "${rc}" -ne 0 && "${MINI_SWEEP_STRICT:-0}" == "1" ]]; then
    die "rate ${rate} failed with exit code ${rc}"
  fi
done

note "summary: ${SUMMARY}"
