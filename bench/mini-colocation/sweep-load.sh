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
  --rate-low QPS
  --actuation kflux|affinity   HyperFlux actuation [default: kflux; affinity is fallback/debug]
  --out-root DIR

For fc-alone, each rate is passed as --rate.
For hyperflux, each rate is passed as --rate-high.
EOF
}

MODE=""
LC_APP=""
BE_APP="tpch"
RATES=""
DURATION="30"
RATE_LOW_QPS="5000"
ACTUATION="kflux"
OUT_ROOT=""

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --mode) MODE="${2:-}"; shift 2 ;;
    --lc) LC_APP="${2:-}"; shift 2 ;;
    --be) BE_APP="${2:-}"; shift 2 ;;
    --rates) RATES="${2:-}"; shift 2 ;;
    --duration) DURATION="${2:-}"; shift 2 ;;
    --rate-low) RATE_LOW_QPS="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

[[ -n "${MODE}" ]] || die "--mode is required"
[[ -n "${LC_APP}" ]] || die "--lc is required"
[[ -n "${RATES}" ]] || die "--rates is required"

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
  if [[ "${MODE}" == "hyperflux" ]]; then
    "${SCRIPT_DIR}/run.sh" \
      --mode "${MODE}" \
      --lc "${LC_APP}" \
      --be "${BE_APP}" \
      --rate-low "${RATE_LOW_QPS}" \
      --rate-high "${rate}" \
      --duration "${DURATION}" \
      --actuation "${ACTUATION}" \
      --out-root "${case_dir}" || rc=$?
  else
    "${SCRIPT_DIR}/run.sh" \
      --mode "${MODE}" \
      --lc "${LC_APP}" \
      --be "${BE_APP}" \
      --rate "${rate}" \
      --duration "${DURATION}" \
      --out-root "${case_dir}" || rc=$?
  fi
  printf '%s,%s,%s\n' "${rate}" "${rc}" "${case_dir}" >>"${SUMMARY}"
  if [[ "${rc}" -ne 0 && "${MINI_SWEEP_STRICT:-0}" == "1" ]]; then
    die "rate ${rate} failed with exit code ${rc}"
  fi
done

note "summary: ${SUMMARY}"
