#!/usr/bin/env bash
# Policy-tunable sensitivity sweep for memcached and webserver LC workloads.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_PREFIX="[policy-sensitivity]"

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
  eval/policy-sensitivity/run.sh [options]

Runs one-at-a-time sensitivity sweeps around the current HyperFlux policy
defaults:
  min_hold_us = 100
  poll_us     = 10
  cooldown_ms = 500

Options:
  --workload NAME          all|memcached|webserver [default: all]
  --axis NAME              all|min-hold|policy-interval|cooldown [default: all]
  --out-root DIR           Result root [default: eval/policy-sensitivity/results/<timestamp>]
  --repetitions N          Repetitions per cell [default: 3]
  --memcached-rate QPS     Measured-window memcached offer [default: 60000]
  --webserver-rate QPS     Measured-window webserver offer [default: 50000]
  --prime-rate QPS         Clean-window prime offer [default: 10000]
  --prime SEC              Prime duration [default: 10]
  --drain SEC              Drain duration [default: 10]
  --measure SEC            Measured duration [default: 30]
  --cleanup SEC            Zero-rate cleanup duration [default: 10]
  --min-hold-values LIST   Override min-hold sweep values in us
  --poll-values LIST       Override policy-interval sweep values in us
  --cooldown-values LIST   Override cooldown sweep values in ms
  --dry-run                Generate scenarios/manifests without running VMs
  --extract-only           Only regenerate CSVs/figures from --out-root
  --skip-build             Reuse existing host/guest/workload binaries per cell
  --skip-plot              Do not run the plotting script
  --quick                  One repetition and short phases for local smoke
  --help                   Show this help
EOF
}

WORKLOAD="all"
AXIS="all"
OUT_ROOT=""
REPETITIONS="3"
MEMCACHED_RATE="60000"
WEBSERVER_RATE="50000"
PRIME_RATE="10000"
PRIME_S="10"
DRAIN_S="10"
MEASURE_S="30"
CLEANUP_S="10"
MIN_HOLD_VALUES="${MIN_HOLD_VALUES:-0 25 50 100 200 500}"
POLL_VALUES="${POLL_VALUES:-0 5 10 20 50 100}"
COOLDOWN_VALUES="${COOLDOWN_VALUES:-0 50 100 250 500 1000}"
DRY_RUN=0
EXTRACT_ONLY=0
SKIP_BUILD=0
SKIP_PLOT=0
PLOT_PYTHON="${PLOT_PYTHON:-}"

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --workload) WORKLOAD="${2:-}"; shift 2 ;;
    --axis) AXIS="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --repetitions) REPETITIONS="${2:-}"; shift 2 ;;
    --memcached-rate) MEMCACHED_RATE="${2:-}"; shift 2 ;;
    --webserver-rate) WEBSERVER_RATE="${2:-}"; shift 2 ;;
    --prime-rate) PRIME_RATE="${2:-}"; shift 2 ;;
    --prime) PRIME_S="${2:-}"; shift 2 ;;
    --drain) DRAIN_S="${2:-}"; shift 2 ;;
    --measure) MEASURE_S="${2:-}"; shift 2 ;;
    --cleanup) CLEANUP_S="${2:-}"; shift 2 ;;
    --min-hold-values) MIN_HOLD_VALUES="${2:-}"; shift 2 ;;
    --poll-values) POLL_VALUES="${2:-}"; shift 2 ;;
    --cooldown-values) COOLDOWN_VALUES="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --skip-plot) SKIP_PLOT=1; shift ;;
    --quick)
      REPETITIONS=1
      PRIME_S=2
      DRAIN_S=1
      MEASURE_S=3
      CLEANUP_S=1
      MIN_HOLD_VALUES="100"
      POLL_VALUES="10"
      COOLDOWN_VALUES="500"
      shift
      ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

case "${WORKLOAD}" in
  all|memcached|webserver) ;;
  *) die "--workload must be all, memcached, or webserver" ;;
esac
case "${AXIS}" in
  all|min-hold|policy-interval|cooldown) ;;
  *) die "--axis must be all, min-hold, policy-interval, or cooldown" ;;
esac
for numeric in REPETITIONS MEMCACHED_RATE WEBSERVER_RATE PRIME_RATE PRIME_S DRAIN_S MEASURE_S CLEANUP_S; do
  [[ "${!numeric}" =~ ^[1-9][0-9]*$ ]] || die "${numeric} must be a positive integer"
done

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
mkdir -p "${OUT_ROOT}"

BASE_MIN_HOLD_US=100
BASE_POLL_US=10
BASE_COOLDOWN_MS=500

RUN_MANIFEST="${OUT_ROOT}/run-manifest.csv"
MANIFEST_HEADER='workload,axis,value,unit,repetition,poll_us,min_hold_us,cooldown_ms,rate_rps,exit_code,result_dir'

write_run_env() {
  cat >"${OUT_ROOT}/run.env" <<EOF
experiment=policy-sensitivity
out_root=${OUT_ROOT}
workload=${WORKLOAD}
axis=${AXIS}
repetitions=${REPETITIONS}
memcached_rate_rps=${MEMCACHED_RATE}
webserver_rate_rps=${WEBSERVER_RATE}
prime_rate_rps=${PRIME_RATE}
prime_s=${PRIME_S}
drain_s=${DRAIN_S}
measure_s=${MEASURE_S}
cleanup_s=${CLEANUP_S}
base_min_hold_us=${BASE_MIN_HOLD_US}
base_poll_us=${BASE_POLL_US}
base_cooldown_ms=${BASE_COOLDOWN_MS}
min_hold_values_us=${MIN_HOLD_VALUES}
poll_values_us=${POLL_VALUES}
cooldown_values_ms=${COOLDOWN_VALUES}
dry_run=${DRY_RUN}
extract_only=${EXTRACT_ONLY}
skip_build=${SKIP_BUILD}
skip_plot=${SKIP_PLOT}
EOF
}

axis_values() {
  case "$1" in
    min-hold) printf '%s\n' "${MIN_HOLD_VALUES}" ;;
    policy-interval) printf '%s\n' "${POLL_VALUES}" ;;
    cooldown) printf '%s\n' "${COOLDOWN_VALUES}" ;;
    *) return 1 ;;
  esac
}

axis_unit() {
  case "$1" in
    min-hold|policy-interval) printf 'us\n' ;;
    cooldown) printf 'ms\n' ;;
    *) return 1 ;;
  esac
}

workload_rate() {
  case "$1" in
    memcached) printf '%s\n' "${MEMCACHED_RATE}" ;;
    webserver) printf '%s\n' "${WEBSERVER_RATE}" ;;
    *) return 1 ;;
  esac
}

selected_workloads() {
  if [[ "${WORKLOAD}" == "all" ]]; then
    printf '%s\n' memcached webserver
  else
    printf '%s\n' "${WORKLOAD}"
  fi
}

selected_axes() {
  if [[ "${AXIS}" == "all" ]]; then
    printf '%s\n' min-hold policy-interval cooldown
  else
    printf '%s\n' "${AXIS}"
  fi
}

plot_python() {
  if [[ -n "${PLOT_PYTHON}" ]]; then
    [[ -x "${PLOT_PYTHON}" ]] || die "PLOT_PYTHON is not executable: ${PLOT_PYTHON}"
    printf '%s\n' "${PLOT_PYTHON}"
  elif [[ -x "${REPO_ROOT}/plots/.venv/bin/python" ]]; then
    printf '%s\n' "${REPO_ROOT}/plots/.venv/bin/python"
  else
    command -v python3 || die "python3 not found and no bundled plotting Python is available"
  fi
}

cell_policy_values() {
  local axis="$1"
  local value="$2"
  local poll="${BASE_POLL_US}"
  local min_hold="${BASE_MIN_HOLD_US}"
  local cooldown="${BASE_COOLDOWN_MS}"
  case "${axis}" in
    min-hold) min_hold="${value}" ;;
    policy-interval) poll="${value}" ;;
    cooldown) cooldown="${value}" ;;
  esac
  printf '%s %s %s\n' "${poll}" "${min_hold}" "${cooldown}"
}

run_cell() {
  local workload="$1"
  local axis="$2"
  local value="$3"
  local repetition="$4"
  local unit rate poll_us min_hold_us cooldown_ms

  unit="$(axis_unit "${axis}")"
  rate="$(workload_rate "${workload}")"
  read -r poll_us min_hold_us cooldown_ms < <(cell_policy_values "${axis}" "${value}")

  local value_label="${value}${unit}"
  local rep_label
  rep_label="$(printf 'rep-%02d' "${repetition}")"
  local run_dir="${OUT_ROOT}/raw/${workload}/${axis}/${value_label}/${rep_label}"
  mkdir -p "${run_dir}"

  note "workload=${workload} axis=${axis} value=${value}${unit} rep=${repetition}/${REPETITIONS} poll_us=${poll_us} min_hold_us=${min_hold_us} cooldown_ms=${cooldown_ms}"

  local -a args=(
    --mode hyperflux
    --lc "${workload}"
    --be tpch
    --rate-high "${rate}"
    --clean-window
    --prime "${PRIME_S}"
    --prime-rate "${PRIME_RATE}"
    --drain "${DRAIN_S}"
    --measure "${MEASURE_S}"
    --cooldown "${CLEANUP_S}"
    --be-phase burst
    --actuation kflux
    --out-root "${run_dir}"
  )
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi

  local rc=0
  FLUXION_POLL_US="${poll_us}" \
  FLUXION_MIN_HOLD_US="${min_hold_us}" \
  FLUXION_COOLDOWN_MS="${cooldown_ms}" \
  COLOCATION_SKIP_BUILD="${SKIP_BUILD}" \
  COLOCATION_SKIP_EVALUATE=1 \
  "${REPO_ROOT}/bench/mini-colocation/run.sh" "${args[@]}" \
    > >(tee "${run_dir}/stdout.log") \
    2> >(tee "${run_dir}/stderr.log" >&2) || rc=$?

  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
    "${workload}" "${axis}" "${value}" "${unit}" "${repetition}" \
    "${poll_us}" "${min_hold_us}" "${cooldown_ms}" "${rate}" "${rc}" "${run_dir}" \
    >>"${RUN_MANIFEST}"
  return 0
}

if [[ "${EXTRACT_ONLY}" == "0" ]]; then
  printf '%s\n' "${MANIFEST_HEADER}" >"${RUN_MANIFEST}"
  write_run_env
elif [[ ! -f "${RUN_MANIFEST}" ]]; then
  note "run manifest is missing; analyzer will try to discover raw result directories"
fi

if [[ "${EXTRACT_ONLY}" == "0" ]]; then
  while IFS= read -r workload; do
    while IFS= read -r axis; do
      for value in $(axis_values "${axis}"); do
        [[ "${value}" =~ ^[0-9]+$ ]] || die "${axis} value must be a non-negative integer, got '${value}'"
        for rep in $(seq 1 "${REPETITIONS}"); do
          run_cell "${workload}" "${axis}" "${value}" "${rep}"
        done
      done
    done < <(selected_axes)
  done < <(selected_workloads)
fi

note "extracting policy sensitivity CSVs"
"${SCRIPT_DIR}/analyze.py" --root "${OUT_ROOT}"

if [[ "${SKIP_PLOT}" == "0" ]]; then
  note "generating figures"
  PLOT_PY="$(plot_python)"
  "${PLOT_PY}" "${REPO_ROOT}/plots/plotting/plot_policy_sensitivity.py" \
    --csv "${OUT_ROOT}/metrics-median.csv" \
    --out-dir "${OUT_ROOT}/figures"

  mkdir -p "${REPO_ROOT}/plots/data/policy-sensitivity"
  cp "${OUT_ROOT}/run.env" "${REPO_ROOT}/plots/data/policy-sensitivity/run.env"
  cp "${OUT_ROOT}/run-manifest.csv" "${REPO_ROOT}/plots/data/policy-sensitivity/run-manifest.csv"
  cp "${OUT_ROOT}/metrics.csv" "${REPO_ROOT}/plots/data/policy-sensitivity/metrics.csv"
  cp "${OUT_ROOT}/metrics-median.csv" "${REPO_ROOT}/plots/data/policy-sensitivity/metrics-median.csv"
  cp "${OUT_ROOT}/summary.md" "${REPO_ROOT}/plots/data/policy-sensitivity/summary.md"
  "${PLOT_PY}" "${REPO_ROOT}/plots/plotting/plot_policy_sensitivity.py" \
    --csv "${REPO_ROOT}/plots/data/policy-sensitivity/metrics-median.csv" \
    --out-dir "${REPO_ROOT}/plots/figures"
fi

note "result root: ${OUT_ROOT}"
