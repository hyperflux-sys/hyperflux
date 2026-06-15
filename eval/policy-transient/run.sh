#!/usr/bin/env bash
# Transient/oscillation policy-tunable sensitivity sweep.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_PREFIX="[policy-transient]"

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
  eval/policy-transient/run.sh [options]

Runs a repeated low/high LC-load experiment that exposes transition response
and cooldown/oscillation behavior. Each measured high phase has a first-second
transition bin and a second-second settled bin.

Options:
  --workload NAME          all|memcached|webserver [default: all]
  --axis NAME              all|min-hold|policy-interval|cooldown [default: all]
  --out-root DIR           Result root [default: eval/policy-transient/results/<timestamp>]
  --repetitions N          Repetitions per cell [default: 5]
  --memcached-low QPS      Memcached low-phase offer [default: 10000]
  --memcached-high QPS     Memcached high-phase offer [default: 60000]
  --webserver-low QPS      Webserver low-phase offer [default: 10000]
  --webserver-high QPS     Webserver high-phase offer [default: 50000]
  --phase-sec SEC          Duration of each low/high phase [default: 2]
  --cycles N               Number of high/low oscillation cycles [default: 3]
  --warmup SEC             Unmeasured low-rate warmup [default: 4]
  --bucket-ms MS           Analysis bucket width for memcached [default: 100]
  --webserver-bin-sec SEC  Webserver wrk2 interval bin size [default: 1]
  --min-hold-values LIST   Override min-hold sweep values in us
  --poll-values LIST       Override policy-interval sweep values in us
  --cooldown-values LIST   Override cooldown sweep values in ms
  --dry-run                Generate scenarios/manifests without running VMs
  --extract-only           Only regenerate CSVs/figures from --out-root
  --skip-build             Reuse existing host/guest/workload binaries per cell
  --skip-plot              Do not run the plotting script
  --quick                  One repetition, one cycle, defaults only
  --help                   Show this help
EOF
}

WORKLOAD="all"
AXIS="all"
OUT_ROOT=""
REPETITIONS="5"
MEMCACHED_LOW="10000"
MEMCACHED_HIGH="60000"
WEBSERVER_LOW="10000"
WEBSERVER_HIGH="50000"
PHASE_S="2"
CYCLES="3"
WARMUP_S="4"
BUCKET_MS="100"
WEBSERVER_BIN_S="1"
MIN_HOLD_VALUES="${MIN_HOLD_VALUES:-0 25 50 100 200 500 1000}"
POLL_VALUES="${POLL_VALUES:-0 10 50 100 250 500 1000 2000 5000}"
COOLDOWN_VALUES="${COOLDOWN_VALUES:-0 50 100 250 500 1000 2000}"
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
    --memcached-low) MEMCACHED_LOW="${2:-}"; shift 2 ;;
    --memcached-high) MEMCACHED_HIGH="${2:-}"; shift 2 ;;
    --webserver-low) WEBSERVER_LOW="${2:-}"; shift 2 ;;
    --webserver-high) WEBSERVER_HIGH="${2:-}"; shift 2 ;;
    --phase-sec) PHASE_S="${2:-}"; shift 2 ;;
    --cycles) CYCLES="${2:-}"; shift 2 ;;
    --warmup) WARMUP_S="${2:-}"; shift 2 ;;
    --bucket-ms) BUCKET_MS="${2:-}"; shift 2 ;;
    --webserver-bin-sec) WEBSERVER_BIN_S="${2:-}"; shift 2 ;;
    --min-hold-values) MIN_HOLD_VALUES="${2:-}"; shift 2 ;;
    --poll-values) POLL_VALUES="${2:-}"; shift 2 ;;
    --cooldown-values) COOLDOWN_VALUES="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --skip-plot) SKIP_PLOT=1; shift ;;
    --quick)
      REPETITIONS=1
      CYCLES=1
      WARMUP_S=1
      PHASE_S=1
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
for numeric in REPETITIONS MEMCACHED_LOW MEMCACHED_HIGH WEBSERVER_LOW WEBSERVER_HIGH PHASE_S CYCLES WARMUP_S BUCKET_MS WEBSERVER_BIN_S; do
  [[ "${!numeric}" =~ ^[1-9][0-9]*$ ]] || die "${numeric} must be a positive integer"
done
(( MEMCACHED_LOW < MEMCACHED_HIGH )) || die "--memcached-low must be < --memcached-high"
(( WEBSERVER_LOW < WEBSERVER_HIGH )) || die "--webserver-low must be < --webserver-high"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
mkdir -p "${OUT_ROOT}"

BASE_MIN_HOLD_US=100
BASE_POLL_US=10
BASE_COOLDOWN_MS=500

RUN_MANIFEST="${OUT_ROOT}/run-manifest.csv"
MANIFEST_HEADER='workload,axis,value,unit,repetition,poll_us,min_hold_us,cooldown_ms,low_rate_rps,high_rate_rps,phase_s,cycles,exit_code,result_dir'

write_run_env() {
  cat >"${OUT_ROOT}/run.env" <<EOF
experiment=policy-transient
out_root=${OUT_ROOT}
workload=${WORKLOAD}
axis=${AXIS}
repetitions=${REPETITIONS}
memcached_low_rps=${MEMCACHED_LOW}
memcached_high_rps=${MEMCACHED_HIGH}
webserver_low_rps=${WEBSERVER_LOW}
webserver_high_rps=${WEBSERVER_HIGH}
phase_s=${PHASE_S}
cycles=${CYCLES}
warmup_s=${WARMUP_S}
bucket_ms=${BUCKET_MS}
webserver_bin_s=${WEBSERVER_BIN_S}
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

workload_rates() {
  case "$1" in
    memcached) printf '%s %s\n' "${MEMCACHED_LOW}" "${MEMCACHED_HIGH}" ;;
    webserver) printf '%s %s\n' "${WEBSERVER_LOW}" "${WEBSERVER_HIGH}" ;;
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

phase_spec() {
  local low="$1"
  local high="$2"
  local spec="warmup:${WARMUP_S}:${low}:false:false,low0:${PHASE_S}:${low}:true:false"
  local i
  for i in $(seq 1 "${CYCLES}"); do
    spec+=",high${i}:${PHASE_S}:${high}:true:true,low${i}:${PHASE_S}:${low}:true:false"
  done
  printf '%s\n' "${spec}"
}

run_cell() {
  local workload="$1"
  local axis="$2"
  local value="$3"
  local repetition="$4"
  local unit low_rate high_rate poll_us min_hold_us cooldown_ms

  unit="$(axis_unit "${axis}")"
  read -r low_rate high_rate < <(workload_rates "${workload}")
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
    --rate-phases "$(phase_spec "${low_rate}" "${high_rate}")"
    --be-phase full
    --actuation kflux
    --out-root "${run_dir}"
  )
  if [[ "${workload}" == "webserver" ]]; then
    args+=(--webserver-telemetry-interval "${WEBSERVER_BIN_S}")
  fi
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi

  local rc=0
  FLUXION_POLL_US="${poll_us}" \
  FLUXION_MIN_HOLD_US="${min_hold_us}" \
  FLUXION_COOLDOWN_MS="${cooldown_ms}" \
  WARMUP_SECONDS=0 \
  COLOCATION_SKIP_BUILD="${SKIP_BUILD}" \
  COLOCATION_SKIP_EVALUATE=1 \
  "${REPO_ROOT}/bench/mini-colocation/run.sh" "${args[@]}" \
    > >(tee "${run_dir}/stdout.log") \
    2> >(tee "${run_dir}/stderr.log" >&2) || rc=$?

  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
    "${workload}" "${axis}" "${value}" "${unit}" "${repetition}" \
    "${poll_us}" "${min_hold_us}" "${cooldown_ms}" "${low_rate}" "${high_rate}" \
    "${PHASE_S}" "${CYCLES}" "${rc}" "${run_dir}" \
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

note "extracting transient policy CSVs"
"${SCRIPT_DIR}/analyze.py" --root "${OUT_ROOT}" --bucket-ms "${BUCKET_MS}"

if [[ "${SKIP_PLOT}" == "0" ]]; then
  note "generating figures"
  PLOT_PY="$(plot_python)"
  "${PLOT_PY}" "${REPO_ROOT}/plots/plotting/plot_policy_transient.py" \
    --csv "${OUT_ROOT}/metrics-median.csv" \
    --out-dir "${OUT_ROOT}/figures"

  mkdir -p "${REPO_ROOT}/plots/data/policy-transient"
  cp "${OUT_ROOT}/run.env" "${REPO_ROOT}/plots/data/policy-transient/run.env"
  cp "${OUT_ROOT}/run-manifest.csv" "${REPO_ROOT}/plots/data/policy-transient/run-manifest.csv"
  cp "${OUT_ROOT}/transitions.csv" "${REPO_ROOT}/plots/data/policy-transient/transitions.csv"
  cp "${OUT_ROOT}/metrics.csv" "${REPO_ROOT}/plots/data/policy-transient/metrics.csv"
  cp "${OUT_ROOT}/metrics-median.csv" "${REPO_ROOT}/plots/data/policy-transient/metrics-median.csv"
  cp "${OUT_ROOT}/summary.md" "${REPO_ROOT}/plots/data/policy-transient/summary.md"
  "${PLOT_PY}" "${REPO_ROOT}/plots/plotting/plot_policy_transient.py" \
    --csv "${REPO_ROOT}/plots/data/policy-transient/metrics-median.csv" \
    --out-dir "${REPO_ROOT}/plots/figures"
fi

note "result root: ${OUT_ROOT}"
