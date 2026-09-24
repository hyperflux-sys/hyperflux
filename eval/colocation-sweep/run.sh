#!/usr/bin/env bash
# Reproducible one-LC/one-BE colocation load sweeps.

set -euo pipefail

# Campaign scheduling delegates each immutable attempt back to this harness.
if [[ "${1:-}" == "--campaign" ]]; then
  shift
  exec python3 "$(dirname "${BASH_SOURCE[0]}")/../common/repetitions.py" colocation-sweep "$@"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[colocation-sweep]"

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
  eval/colocation-sweep/run.sh [options]

Runs these HyperFlux mini-colocation load sweeps:
  1. memcached LC + TPC-H BE
  2. webserver LC + TPC-H BE
  3. TPC-H Q1 LC + x264 BE

Options:
  --campaign ...          Independent five-run campaign; use --campaign --help
  --case NAME              all|memcached-tpch|webserver-tpch|tpch-x264 [default: all]
  --out-root DIR           Result root [default: eval/colocation-sweep/results/<timestamp>]
  --memcached-rates LIST   LC offered load sweep [default: 10000..100000 step 10000]
  --webserver-rates LIST   LC offered load sweep [default: 10000..70000 step 10000]
  --tpch-rates LIST        TPC-H Q1 LC offered load sweep [default: 50..500 step 50]
  --tpch-sf SF             TPC-H scale factor [default: 0.1]
  --tpch-dataset-dir DIR   Dataset directory [default: eval/tpch/dataset/sf-$SF]
  --prime SEC              Clean-window prime duration [default: 10]
  --prime-rate QPS         Clean-window prime LC rate [default: 10000]
  --tpch-prime-rate QPS    Clean-window TPC-H LC prime rate [default: 50]
  --drain SEC              Clean-window drain duration [default: 10]
  --measure SEC            Clean-window measured duration [default: 30]
  --cooldown SEC           Clean-window cooldown duration [default: 10]
  --actuation MODE         kflux|affinity [default: kflux]
  --strict                 Stop at first failed rate instead of recording failures
  --dry-run                Generate delegated manifests/scenarios without running workloads
  --extract-only           Only regenerate summary.csv/core_usage.csv from --out-root
  --skip-extract           Do not run derive.py after sweeps
  --help                   Show this help
EOF
}

CASE="all"
OUT_ROOT=""
MEMCACHED_RATES="10000 20000 30000 40000 50000 60000 70000 80000 90000 100000"
WEBSERVER_RATES="10000 20000 30000 40000 50000 60000 70000"
TPCH_RATES="50 100 150 200 250 300 350 400 450 500"
TPCH_SF_VALUE="${TPCH_SF:-0.1}"
TPCH_DATASET_DIR_VALUE="${TPCH_DATASET_DIR:-}"
PRIME_S="10"
PRIME_RATE_QPS="10000"
TPCH_PRIME_RATE_QPS="50"
DRAIN_S="10"
MEASURE_S="30"
COOLDOWN_S="10"
ACTUATION="kflux"
STRICT=0
DRY_RUN=0
EXTRACT_ONLY=0
SKIP_EXTRACT=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --case) CASE="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --memcached-rates) MEMCACHED_RATES="${2:-}"; shift 2 ;;
    --webserver-rates) WEBSERVER_RATES="${2:-}"; shift 2 ;;
    --tpch-rates) TPCH_RATES="${2:-}"; shift 2 ;;
    --tpch-sf) TPCH_SF_VALUE="${2:-}"; shift 2 ;;
    --tpch-dataset-dir) TPCH_DATASET_DIR_VALUE="${2:-}"; shift 2 ;;
    --prime) PRIME_S="${2:-}"; shift 2 ;;
    --prime-rate) PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --tpch-prime-rate) TPCH_PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --drain) DRAIN_S="${2:-}"; shift 2 ;;
    --measure) MEASURE_S="${2:-}"; shift 2 ;;
    --cooldown) COOLDOWN_S="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --strict) STRICT=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-extract) SKIP_EXTRACT=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

case "${CASE}" in
  all|memcached-tpch|webserver-tpch|tpch-x264) ;;
  *) die "--case must be all, memcached-tpch, webserver-tpch, or tpch-x264" ;;
esac
case "${ACTUATION}" in
  kflux|affinity) ;;
  *) die "--actuation must be kflux or affinity" ;;
esac

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
TPCH_DATASET_DIR_VALUE="${TPCH_DATASET_DIR_VALUE:-${REPO_ROOT}/eval/tpch/dataset/sf-${TPCH_SF_VALUE}}"

mkdir -p "${OUT_ROOT}"

write_manifest() {
  cat >"${OUT_ROOT}/run.env" <<EOF
case=${CASE}
out_root=${OUT_ROOT}
actuation=${ACTUATION}
phase_model=clean_window
prime_s=${PRIME_S}
prime_rate_qps=${PRIME_RATE_QPS}
tpch_prime_rate_qps=${TPCH_PRIME_RATE_QPS}
drain_s=${DRAIN_S}
measure_s=${MEASURE_S}
cooldown_s=${COOLDOWN_S}
tpch_sf=${TPCH_SF_VALUE}
tpch_dataset_dir=${TPCH_DATASET_DIR_VALUE}
memcached_rates=${MEMCACHED_RATES}
webserver_rates=${WEBSERVER_RATES}
tpch_rates=${TPCH_RATES}
memcached_upper_bound_rps=100000
webserver_upper_bound_rps=70000
webserver_saturation_probe_rps=100000
tpch_q1_lc_upper_bound_rps=500
tpch_q1_lc_saturation_probe_rps=800
strict=${STRICT}
dry_run=${DRY_RUN}
extract_only=${EXTRACT_ONLY}
EOF
}

ensure_tpch_dataset() {
  if [[ "${EXTRACT_ONLY}" == "1" || "${DRY_RUN}" == "1" ]]; then
    return
  fi
  if [[ -f "${TPCH_DATASET_DIR_VALUE}/manifest.json" ]]; then
    note "TPC-H dataset already present: ${TPCH_DATASET_DIR_VALUE}"
    return
  fi
  note "generating TPC-H SF-${TPCH_SF_VALUE} dataset at ${TPCH_DATASET_DIR_VALUE}"
  "${REPO_ROOT}/eval/tpch/scripts/gen-dataset.sh" \
    --sf "${TPCH_SF_VALUE}" \
    --out "${TPCH_DATASET_DIR_VALUE}"
}

run_case() {
  local case_name="$1"
  local lc_app="$2"
  local be_app="$3"
  local rates="$4"
  local case_prime_rate="$5"
  local case_dir="${OUT_ROOT}/${case_name}"

  mkdir -p "${case_dir}"
  note "case=${case_name} lc=${lc_app} be=${be_app} rates=${rates}"
  if [[ "${EXTRACT_ONLY}" == "1" ]]; then
    return
  fi

  local -a args=(
    --mode hyperflux
    --lc "${lc_app}"
    --be "${be_app}"
    --rates "${rates}"
    --clean-window
    --prime "${PRIME_S}"
    --prime-rate "${case_prime_rate}"
    --drain "${DRAIN_S}"
    --measure "${MEASURE_S}"
    --cooldown "${COOLDOWN_S}"
    --be-phase burst
    --actuation "${ACTUATION}"
    --out-root "${case_dir}"
  )
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi

  local rc=0
  MINI_SWEEP_STRICT="${STRICT}" \
  TPCH_SF="${TPCH_SF_VALUE}" \
  TPCH_DATASET_DIR="${TPCH_DATASET_DIR_VALUE}" \
  COLOCATION_SKIP_EVALUATE="${COLOCATION_SKIP_EVALUATE:-1}" \
  "${REPO_ROOT}/bench/mini-colocation/sweep-load.sh" "${args[@]}" \
    > >(tee "${case_dir}/stdout.log") \
    2> >(tee "${case_dir}/stderr.log" >&2) || rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    if [[ "${STRICT}" == "1" ]]; then
      die "case ${case_name} failed with exit code ${rc}"
    fi
    note "case=${case_name} exited ${rc}; continuing because --strict is not set"
  fi
}

write_manifest
ensure_tpch_dataset

if [[ "${CASE}" == "all" || "${CASE}" == "memcached-tpch" ]]; then
  run_case memcached-tpch memcached tpch "${MEMCACHED_RATES}" "${PRIME_RATE_QPS}"
fi
if [[ "${CASE}" == "all" || "${CASE}" == "webserver-tpch" ]]; then
  run_case webserver-tpch webserver tpch "${WEBSERVER_RATES}" "${PRIME_RATE_QPS}"
fi
if [[ "${CASE}" == "all" || "${CASE}" == "tpch-x264" ]]; then
  run_case tpch-x264 tpch x264 "${TPCH_RATES}" "${TPCH_PRIME_RATE_QPS}"
fi

if [[ "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  note "extracting summary/core usage"
  "${SCRIPT_DIR}/derive.py" --root "${OUT_ROOT}"
fi

note "result root: ${OUT_ROOT}"
