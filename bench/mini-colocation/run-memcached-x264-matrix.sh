#!/usr/bin/env bash
# Full memcached+x264 mini-colocation matrix.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[mini-colocation-matrix]"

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
  bench/mini-colocation/run-memcached-x264-matrix.sh [options]

Runs the full memcached+x264 matrix:
  1. Firecracker memcached alone
  2. Firecracker static memcached+x264 colocation
  3. HyperFlux memcached alone, no spinning vCPUs
  4. HyperFlux memcached alone, spin8
  5. HyperFlux memcached+x264 colocation

Options:
  --rates "R1 R2 ..."     Offered LC rates [default: 10000..100000 step 10000]
  --out-root DIR          Matrix result root [default: results/mini-colocation/memcached-x264-full-<timestamp>]
  --prime SEC             Clean-window prime duration [default: 10]
  --prime-rate QPS        Clean-window prime load [default: 10000]
  --drain SEC             Clean-window zero-rate drain duration [default: 10]
  --measure SEC           Clean-window measured duration [default: 10]
  --cooldown SEC          Clean-window zero-rate cooldown duration [default: 10]
  --repetitions N         Repeat the full matrix N times [default: 1]
  --x264-connections N    x264 closed-loop connections [default: 8]
  --x264-workers N        x264 guest workers [default: 8]
  --keep-going            Continue to later configurations after a failed sweep
  --dry-run               Generate manifests/scenarios without booting workloads
  --extract-only          Only regenerate metrics.csv from an existing --out-root
  --skip-extract          Do not write metrics.csv after runs
  --help                  Show this help

The script writes:
  matrix.env           Reproducibility metadata
  matrix-summary.csv   Per-repetition/configuration sweep exit codes
  metrics.csv          Per-repetition flattened LC/BE metrics, unless --skip-extract is used
  metrics-median.csv   Median metrics by configuration/rate, unless --skip-extract is used
  commands.sh          Equivalent commands for each matrix cell
EOF
}

DEFAULT_RATES="10000 20000 30000 40000 50000 60000 70000 80000 90000 100000"
RATES="${RATES:-${DEFAULT_RATES}}"
OUT_ROOT=""
PRIME_S="10"
PRIME_RATE_QPS="10000"
DRAIN_S="10"
MEASURE_S="10"
COOLDOWN_S="10"
REPETITIONS="1"
X264_CONNECTIONS_VALUE="${X264_CONNECTIONS:-8}"
X264_WORKERS_VALUE="${X264_WORKERS:-8}"
KEEP_GOING=0
DRY_RUN=0
EXTRACT_ONLY=0
SKIP_EXTRACT=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --rates) RATES="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --prime) PRIME_S="${2:-}"; shift 2 ;;
    --prime-rate) PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --drain) DRAIN_S="${2:-}"; shift 2 ;;
    --measure) MEASURE_S="${2:-}"; shift 2 ;;
    --cooldown) COOLDOWN_S="${2:-}"; shift 2 ;;
    --repetitions) REPETITIONS="${2:-}"; shift 2 ;;
    --x264-connections) X264_CONNECTIONS_VALUE="${2:-}"; shift 2 ;;
    --x264-workers) X264_WORKERS_VALUE="${2:-}"; shift 2 ;;
    --keep-going) KEEP_GOING=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-extract) SKIP_EXTRACT=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

[[ -n "${RATES}" ]] || die "--rates must not be empty"
for rate in ${RATES}; do
  [[ "${rate}" =~ ^[1-9][0-9]*$ ]] || die "rate must be a positive integer, got '${rate}'"
done
for numeric in PRIME_S PRIME_RATE_QPS DRAIN_S MEASURE_S COOLDOWN_S REPETITIONS X264_CONNECTIONS_VALUE X264_WORKERS_VALUE; do
  [[ "${!numeric}" =~ ^[1-9][0-9]*$ ]] || die "${numeric} must be a positive integer"
done

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation/memcached-x264-full-${STAMP}}"
mkdir -p "${OUT_ROOT}"

SUMMARY="${OUT_ROOT}/matrix-summary.csv"
COMMANDS="${OUT_ROOT}/commands.sh"
METRICS_CSV="${OUT_ROOT}/metrics.csv"
MEDIAN_CSV="${OUT_ROOT}/metrics-median.csv"

extract_metrics() {
  note "extracting CSV metrics to ${METRICS_CSV}"
  "${SCRIPT_DIR}/extract-memcached-x264-matrix.py" \
    --root "${OUT_ROOT}" \
    --rates "${RATES}" \
    --out "${METRICS_CSV}" \
    --median-out "${MEDIAN_CSV}"
}

if [[ "${EXTRACT_ONLY}" == "1" ]]; then
  extract_metrics
  exit 0
fi

cat >"${OUT_ROOT}/matrix.env" <<EOF
rates=${RATES}
phase_model=clean_window
prime_s=${PRIME_S}
prime_rate_qps=${PRIME_RATE_QPS}
drain_s=${DRAIN_S}
measure_s=${MEASURE_S}
cooldown_s=${COOLDOWN_S}
repetitions=${REPETITIONS}
x264_connections=${X264_CONNECTIONS_VALUE}
x264_workers=${X264_WORKERS_VALUE}
lc_app=memcached
be_app=x264
hyperflux_alone_nospin_lc_max_cores=8
hyperflux_alone_nospin_lc_guaranteed_cores=8
hyperflux_alone_nospin_lc_spinning_vcpus=0
hyperflux_alone_spin8_lc_max_cores=8
hyperflux_alone_spin8_lc_guaranteed_cores=8
hyperflux_alone_spin8_lc_spinning_vcpus=8
hyperflux_colocation_lc_max_cores=8
hyperflux_colocation_lc_guaranteed_cores=4
hyperflux_colocation_lc_spinning_vcpus=0
hyperflux_colocation_be_max_cores=8
hyperflux_colocation_be_guaranteed_cores=0
hyperflux_colocation_be_spinning_vcpus=0
out_root=${OUT_ROOT}
EOF

printf 'repetition,config,exit_code,result_dir\n' >"${SUMMARY}"
{
  printf '#!/usr/bin/env bash\n'
  printf 'set -euo pipefail\n\n'
} >"${COMMANDS}"
chmod +x "${COMMANDS}"

phase_args=(
  --clean-window
  --prime "${PRIME_S}"
  --prime-rate "${PRIME_RATE_QPS}"
  --drain "${DRAIN_S}"
  --measure "${MEASURE_S}"
  --cooldown "${COOLDOWN_S}"
)

run_case() {
  local repetition="$1"
  shift
  local config="$1"
  shift
  local result_dir
  local rc=0
  local sweep_strict=1
  local -a cmd=("$@")
  if [[ "${REPETITIONS}" -gt 1 ]]; then
    result_dir="${OUT_ROOT}/rep-$(printf '%02d' "${repetition}")/${config}"
  else
    result_dir="${OUT_ROOT}/${config}"
  fi
  if [[ "${DRY_RUN}" == "1" ]]; then
    cmd+=(--dry-run)
  fi
  if [[ "${KEEP_GOING}" == "1" ]]; then
    sweep_strict=0
  fi

  note "running rep=${repetition}/${REPETITIONS} ${config}: ${result_dir}"
  {
    printf '\n# repetition %s: %s\n' "${repetition}" "${config}"
    printf 'X264_CONNECTIONS=%q X264_WORKERS=%q MINI_SWEEP_STRICT=%q ' \
      "${X264_CONNECTIONS_VALUE}" "${X264_WORKERS_VALUE}" "${sweep_strict}"
    printf '%q ' "${cmd[@]}"
    printf '\n'
  } >>"${COMMANDS}"

  X264_CONNECTIONS="${X264_CONNECTIONS_VALUE}" \
  X264_WORKERS="${X264_WORKERS_VALUE}" \
  MINI_SWEEP_STRICT="${sweep_strict}" \
    "${cmd[@]}" || rc=$?

  printf '%s,%s,%s,%s\n' "${repetition}" "${config}" "${rc}" "${result_dir}" >>"${SUMMARY}"
  if [[ "${rc}" -ne 0 && "${KEEP_GOING}" != "1" ]]; then
    die "rep=${repetition} ${config} failed with exit code ${rc}; see ${result_dir}"
  fi
}

case_out_root() {
  local repetition="$1"
  local config="$2"
  if [[ "${REPETITIONS}" -gt 1 ]]; then
    printf '%s/rep-%02d/%s\n' "${OUT_ROOT}" "${repetition}" "${config}"
  else
    printf '%s/%s\n' "${OUT_ROOT}" "${config}"
  fi
}

for repetition in $(seq 1 "${REPETITIONS}"); do
  run_case "${repetition}" "fc-alone" \
    "${SCRIPT_DIR}/sweep-load.sh" \
    --mode fc-alone \
    --lc memcached \
    --rates "${RATES}" \
    "${phase_args[@]}" \
    --out-root "$(case_out_root "${repetition}" "fc-alone")"

  run_case "${repetition}" "fc-static" \
    "${SCRIPT_DIR}/sweep-load.sh" \
    --mode fc-static \
    --lc memcached \
    --be x264 \
    --be-phase burst \
    --rates "${RATES}" \
    "${phase_args[@]}" \
    --out-root "$(case_out_root "${repetition}" "fc-static")"

  run_case "${repetition}" "hyperflux-alone-nospin" \
    "${SCRIPT_DIR}/sweep-load.sh" \
    --mode hyperflux-alone \
    --lc memcached \
    --rates "${RATES}" \
    "${phase_args[@]}" \
    --hf-lc-max-cores 8 \
    --hf-lc-guaranteed-cores 8 \
    --hf-lc-spinning-vcpus 0 \
    --out-root "$(case_out_root "${repetition}" "hyperflux-alone-nospin")"

  run_case "${repetition}" "hyperflux-alone-spin8" \
    "${SCRIPT_DIR}/sweep-load.sh" \
    --mode hyperflux-alone \
    --lc memcached \
    --rates "${RATES}" \
    "${phase_args[@]}" \
    --hf-lc-max-cores 8 \
    --hf-lc-guaranteed-cores 8 \
    --hf-lc-spinning-vcpus 8 \
    --out-root "$(case_out_root "${repetition}" "hyperflux-alone-spin8")"

  run_case "${repetition}" "hyperflux-colocation" \
    "${SCRIPT_DIR}/sweep-load.sh" \
    --mode hyperflux \
    --lc memcached \
    --be x264 \
    --be-phase burst \
    --rates "${RATES}" \
    "${phase_args[@]}" \
    --hf-lc-max-cores 8 \
    --hf-lc-guaranteed-cores 4 \
    --hf-lc-spinning-vcpus 0 \
    --hf-be-max-cores 8 \
    --hf-be-guaranteed-cores 0 \
    --hf-be-spinning-vcpus 0 \
    --out-root "$(case_out_root "${repetition}" "hyperflux-colocation")"
done

if [[ "${SKIP_EXTRACT}" != "1" && "${DRY_RUN}" != "1" ]]; then
  extract_metrics
fi

note "matrix result root: ${OUT_ROOT}"
