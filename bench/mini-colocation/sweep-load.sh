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
  --be-phase full|burst
  --duration SEC
  --warmup SEC
  --pre SEC
  --burst SEC
  --post SEC
  --clean-window              Use prime/drain/measure/cooldown phases
  --prime SEC                 Clean-window prime duration [default: 10]
  --prime-rate QPS            Clean-window prime load [default: 10000]
  --drain SEC                 Clean-window zero-rate drain duration [default: 10]
  --measure SEC               Clean-window measured duration [default: 10]
  --cooldown SEC              Clean-window zero-rate cleanup duration [default: 10]
  --rate-low QPS
  --ch-net-mode tap|vhost-user-net
  --actuation kflux|affinity   HyperFlux actuation [default: kflux; affinity is fallback/debug]
  --hf-lc-max-cores N
  --hf-lc-guaranteed-cores N
  --hf-lc-spinning-vcpus N
  --hf-be-max-cores N
  --hf-be-guaranteed-cores N
  --hf-be-spinning-vcpus N
  --constant-rate              For hyperflux/fc-static/ch-static, pass each rate as both low and high
  --out-root DIR
  --dry-run                    Generate delegated manifests without running workloads

For fc-alone, each rate is passed as --rate and run.sh expands it into the
same phase shape used by the selected mode: legacy warmup/pre/burst/post or
clean prime/drain/measure/cooldown.
For hyperflux, fc-static, and ch-static, each rate is passed as --rate-high by default.
With --constant-rate, each rate is passed as both --rate-low and --rate-high.
For fc-alone, ch-alone, and hyperflux-alone, each rate is passed as --rate.
EOF
}

MODE=""
LC_APP=""
BE_APP="tpch"
BE_PHASE="full"
RATES=""
DURATION="30"
WARMUP_S="0"
PRE_S=""
BURST_S=""
POST_S=""
CLEAN_WINDOW=0
PRIME_S="10"
PRIME_RATE_QPS=""
DRAIN_S="10"
MEASURE_S="10"
COOLDOWN_S="10"
RATE_LOW_QPS="5000"
CH_NET_MODE=""
ACTUATION="kflux"
HF_LC_MAX_CORES=""
HF_LC_GUARANTEED_CORES=""
HF_LC_SPINNING_VCPUS=""
HF_BE_MAX_CORES=""
HF_BE_GUARANTEED_CORES=""
HF_BE_SPINNING_VCPUS=""
CONSTANT_RATE=0
OUT_ROOT=""
DRY_RUN=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --mode) MODE="${2:-}"; shift 2 ;;
    --lc) LC_APP="${2:-}"; shift 2 ;;
    --be) BE_APP="${2:-}"; shift 2 ;;
    --be-phase) BE_PHASE="${2:-}"; shift 2 ;;
    --rates) RATES="${2:-}"; shift 2 ;;
    --duration) DURATION="${2:-}"; shift 2 ;;
    --warmup) WARMUP_S="${2:-}"; shift 2 ;;
    --pre) PRE_S="${2:-}"; shift 2 ;;
    --burst) BURST_S="${2:-}"; shift 2 ;;
    --post) POST_S="${2:-}"; shift 2 ;;
    --clean-window) CLEAN_WINDOW=1; shift ;;
    --prime) PRIME_S="${2:-}"; shift 2 ;;
    --prime-rate) PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --drain) DRAIN_S="${2:-}"; shift 2 ;;
    --measure) MEASURE_S="${2:-}"; shift 2 ;;
    --cooldown) COOLDOWN_S="${2:-}"; shift 2 ;;
    --rate-low) RATE_LOW_QPS="${2:-}"; shift 2 ;;
    --ch-net-mode) CH_NET_MODE="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --hf-lc-max-cores) HF_LC_MAX_CORES="${2:-}"; shift 2 ;;
    --hf-lc-guaranteed-cores) HF_LC_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --hf-lc-spinning-vcpus) HF_LC_SPINNING_VCPUS="${2:-}"; shift 2 ;;
    --hf-be-max-cores) HF_BE_MAX_CORES="${2:-}"; shift 2 ;;
    --hf-be-guaranteed-cores) HF_BE_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --hf-be-spinning-vcpus) HF_BE_SPINNING_VCPUS="${2:-}"; shift 2 ;;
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
case "${BE_PHASE}" in
  full|burst) ;;
  *) die "--be-phase must be full or burst" ;;
esac

phase_args=()
if [[ "${CLEAN_WINDOW}" == "1" ]]; then
  [[ "${WARMUP_S}" == "0" && -z "${PRE_S}" && -z "${BURST_S}" && -z "${POST_S}" ]] \
    || die "--clean-window cannot be combined with --warmup/--pre/--burst/--post"
  phase_args+=(--clean-window --prime "${PRIME_S}" --drain "${DRAIN_S}" --measure "${MEASURE_S}" --cooldown "${COOLDOWN_S}")
  if [[ -n "${PRIME_RATE_QPS}" ]]; then
    phase_args+=(--prime-rate "${PRIME_RATE_QPS}")
  fi
else
  phase_args=(
    --duration "${DURATION}"
    --warmup "${WARMUP_S}"
  )
  if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" ]]; then
    [[ -n "${PRE_S}" && -n "${BURST_S}" && -n "${POST_S}" ]] \
      || die "--pre, --burst, and --post must be supplied together"
    phase_args+=(--pre "${PRE_S}" --burst "${BURST_S}" --post "${POST_S}")
  fi
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation-sweep/${STAMP}}"
mkdir -p "${OUT_ROOT}"

SUMMARY="${OUT_ROOT}/sweep-summary.csv"
printf 'rate,exit_code,result_dir\n' >"${SUMMARY}"

hyperflux_args=()
if [[ -n "${HF_LC_MAX_CORES}" ]]; then
  hyperflux_args+=(--hf-lc-max-cores "${HF_LC_MAX_CORES}")
fi
if [[ -n "${HF_LC_GUARANTEED_CORES}" ]]; then
  hyperflux_args+=(--hf-lc-guaranteed-cores "${HF_LC_GUARANTEED_CORES}")
fi
if [[ -n "${HF_LC_SPINNING_VCPUS}" ]]; then
  hyperflux_args+=(--hf-lc-spinning-vcpus "${HF_LC_SPINNING_VCPUS}")
fi
if [[ -n "${HF_BE_MAX_CORES}" ]]; then
  hyperflux_args+=(--hf-be-max-cores "${HF_BE_MAX_CORES}")
fi
if [[ -n "${HF_BE_GUARANTEED_CORES}" ]]; then
  hyperflux_args+=(--hf-be-guaranteed-cores "${HF_BE_GUARANTEED_CORES}")
fi
if [[ -n "${HF_BE_SPINNING_VCPUS}" ]]; then
  hyperflux_args+=(--hf-be-spinning-vcpus "${HF_BE_SPINNING_VCPUS}")
fi

ch_args=()
if [[ -n "${CH_NET_MODE}" ]]; then
  ch_args+=(--ch-net-mode "${CH_NET_MODE}")
fi

for rate in ${RATES}; do
  [[ "${rate}" =~ ^[1-9][0-9]*$ ]] || die "rate must be a positive integer, got '${rate}'"
  case_dir="${OUT_ROOT}/rate-${rate}"
  note "rate=${rate} out=${case_dir}"
  rc=0
  if [[ "${MODE}" == "hyperflux" || "${MODE}" == "fc-static" || "${MODE}" == "ch-static" ]]; then
    rate_low_for_case="${RATE_LOW_QPS}"
    if [[ "${CONSTANT_RATE}" == "1" ]]; then
      rate_low_for_case="${rate}"
      note "constant LC rate: low=${rate_low_for_case} high=${rate}"
    elif [[ "${CLEAN_WINDOW}" == "1" ]]; then
      note "clean-window LC rate: prime=${PRIME_RATE_QPS:-10000} measure=${rate}"
    else
      note "step LC rate: low=${rate_low_for_case} high=${rate}"
    fi
    run_args=(
      --mode "${MODE}"
      --lc "${LC_APP}"
      --be "${BE_APP}"
      --be-phase "${BE_PHASE}"
      --rate-low "${rate_low_for_case}"
      --rate-high "${rate}"
      "${phase_args[@]}"
      --actuation "${ACTUATION}"
      "${hyperflux_args[@]}"
      "${ch_args[@]}"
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
      --be-phase "${BE_PHASE}"
      --rate "${rate}"
      "${phase_args[@]}"
      --actuation "${ACTUATION}"
      "${hyperflux_args[@]}"
      "${ch_args[@]}"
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
