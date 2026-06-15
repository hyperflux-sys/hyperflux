#!/usr/bin/env bash
# Reproducible HyperFlux LC-alone load sweeps.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[alone-measure]"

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
  eval/alone-measure/run.sh [options]

Runs HyperFlux LC-alone load sweeps for:
  - memcached LC
  - webserver LC
  - TPC-H Q1 LC

Each app is measured under two LC shapes:
  - nospin: guaranteed 8 cores, spinning_vcpus=0
  - spin8:  guaranteed 8 cores, spinning_vcpus=8

Options:
  --app NAME                all|memcached|webserver|tpch [default: all]
  --setting NAME            all|nospin|spin8 [default: all]
  --out-root DIR            Result root [default: eval/alone-measure/results/<timestamp>]
  --memcached-rates LIST    Offered load sweep [default: 10000..100000 step 10000]
  --webserver-rates LIST    Offered load sweep [default: 10000..70000 step 10000]
  --tpch-rates LIST         Offered load sweep [default: 50..500 step 50]
  --tpch-sf SF              TPC-H scale factor [default: 0.1]
  --tpch-dataset-dir DIR    Dataset directory [default: eval/tpch/dataset/sf-$SF]
  --prime SEC               Clean-window prime duration [default: 10]
  --prime-rate QPS          Clean-window memcached/webserver prime load [default: 10000]
  --tpch-prime-rate QPS     Clean-window TPC-H prime load [default: 50]
  --drain SEC               Clean-window drain duration [default: 10]
  --measure SEC             Clean-window measured duration [default: 30]
  --cooldown SEC            Clean-window cooldown duration [default: 10]
  --actuation MODE          kflux|affinity [default: kflux]
  --strict                  Stop at first failed rate instead of recording failures
  --dry-run                 Generate delegated manifests/scenarios without running workloads
  --extract-only            Only regenerate summary.csv/core_usage.csv from --out-root
  --skip-extract            Do not run derive.py after sweeps
  --help                    Show this help
EOF
}

APP="all"
SETTING="all"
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
    --app) APP="${2:-}"; shift 2 ;;
    --setting) SETTING="${2:-}"; shift 2 ;;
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

case "${APP}" in
  all|memcached|webserver|tpch) ;;
  *) die "--app must be all, memcached, webserver, or tpch" ;;
esac
case "${SETTING}" in
  all|nospin|spin8) ;;
  *) die "--setting must be all, nospin, or spin8" ;;
esac
case "${ACTUATION}" in
  kflux|affinity) ;;
  *) die "--actuation must be kflux or affinity" ;;
esac

for positive_int in PRIME_S PRIME_RATE_QPS TPCH_PRIME_RATE_QPS DRAIN_S MEASURE_S COOLDOWN_S; do
  [[ "${!positive_int}" =~ ^[1-9][0-9]*$ ]] || die "${positive_int} must be a positive integer"
done

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
TPCH_DATASET_DIR_VALUE="${TPCH_DATASET_DIR_VALUE:-${REPO_ROOT}/eval/tpch/dataset/sf-${TPCH_SF_VALUE}}"

mkdir -p "${OUT_ROOT}"

write_manifest() {
  cat >"${OUT_ROOT}/run.env" <<EOF
app=${APP}
setting=${SETTING}
out_root=${OUT_ROOT}
actuation=${ACTUATION}
mode=hyperflux-alone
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
lc_max_cores=8
lc_guaranteed_cores=8
settings=nospin:spinning_vcpus=0 spin8:spinning_vcpus=8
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

setting_spinning_vcpus() {
  case "$1" in
    nospin) printf '0\n' ;;
    spin8) printf '8\n' ;;
    *) die "unsupported setting '$1'" ;;
  esac
}

should_run_app() {
  [[ "${APP}" == "all" || "${APP}" == "$1" ]]
}

should_run_setting() {
  [[ "${SETTING}" == "all" || "${SETTING}" == "$1" ]]
}

run_app_setting() {
  local app="$1"
  local setting="$2"
  local rates="$3"
  local case_prime_rate="$4"
  local spin
  local cell_dir

  spin="$(setting_spinning_vcpus "${setting}")"
  cell_dir="${OUT_ROOT}/${app}/${setting}"
  mkdir -p "${cell_dir}"

  note "app=${app} setting=${setting} guarantee=8 spin=${spin} rates=${rates}"
  if [[ "${EXTRACT_ONLY}" == "1" ]]; then
    return
  fi

  local -a args=(
    --mode hyperflux-alone
    --lc "${app}"
    --rates "${rates}"
    --clean-window
    --prime "${PRIME_S}"
    --prime-rate "${case_prime_rate}"
    --drain "${DRAIN_S}"
    --measure "${MEASURE_S}"
    --cooldown "${COOLDOWN_S}"
    --actuation "${ACTUATION}"
    --hf-lc-max-cores 8
    --hf-lc-guaranteed-cores 8
    --hf-lc-spinning-vcpus "${spin}"
    --out-root "${cell_dir}"
  )
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi

  local rc=0
  MINI_SWEEP_STRICT="${STRICT}" \
  TPCH_SF="${TPCH_SF_VALUE}" \
  TPCH_DATASET_DIR="${TPCH_DATASET_DIR_VALUE}" \
  COLOCATION_SKIP_EVALUATE=1 \
  "${REPO_ROOT}/bench/mini-colocation/sweep-load.sh" "${args[@]}" \
    > >(tee "${cell_dir}/stdout.log") \
    2> >(tee "${cell_dir}/stderr.log" >&2) || rc=$?

  if [[ "${rc}" -ne 0 ]]; then
    if [[ "${STRICT}" == "1" ]]; then
      die "app=${app} setting=${setting} failed with exit code ${rc}"
    fi
    note "app=${app} setting=${setting} exited ${rc}; continuing because --strict is not set"
  fi
}

run_for_app() {
  local app="$1"
  local rates="$2"
  local case_prime_rate="$3"
  if ! should_run_app "${app}"; then
    return
  fi
  if should_run_setting nospin; then
    run_app_setting "${app}" nospin "${rates}" "${case_prime_rate}"
  fi
  if should_run_setting spin8; then
    run_app_setting "${app}" spin8 "${rates}" "${case_prime_rate}"
  fi
}

write_manifest
ensure_tpch_dataset

run_for_app memcached "${MEMCACHED_RATES}" "${PRIME_RATE_QPS}"
run_for_app webserver "${WEBSERVER_RATES}" "${PRIME_RATE_QPS}"
run_for_app tpch "${TPCH_RATES}" "${TPCH_PRIME_RATE_QPS}"

if [[ "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  note "extracting latency summary"
  "${SCRIPT_DIR}/derive.py" --root "${OUT_ROOT}"
fi

note "result root: ${OUT_ROOT}"
