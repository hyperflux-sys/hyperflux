#!/usr/bin/env bash
# Bursty Memcached latency experiment across HyperFlux, cgroups, and CH hotplug.

set -euo pipefail

# Campaign scheduling delegates each immutable attempt back to this harness.
if [[ "${1:-}" == "--campaign" ]]; then
  shift
  exec python3 "$(dirname "${BASH_SOURCE[0]}")/../common/repetitions.py" bursty "$@"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../../bench/lib/cpu-affinity.sh
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"
# shellcheck source=../../bench/lib/memcached-server.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-server.sh"
LOG_PREFIX="[bursty]"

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
  eval/bursty/run.sh [options]

Cases:
  hyperflux-colocated
  fc-cgroup-colocated
  ch-cgroup-vhost-colocated
  ch-hotplug-vhost-colocated
  ch-cgroup-tap-colocated
  ch-hotplug-tap-colocated
  hyperflux-elastic
  fc-cgroup
  ch-cgroup-vhost
  ch-hotplug-vhost
  fc-static8
  ch-static8-vhost

Options:
  --campaign ...          Independent five-run campaign; use --campaign --help
  --case NAME              Case to run, or all [default: all]
  --be NAME                Best-effort workload: x264|tpch [default: x264]
  --out-root DIR           Result root [default: eval/bursty/results/<timestamp>]
  --repetitions N          Repetitions per case [default: 1]
  --low-rate QPS           Low offered rate [default: 5000]
  --high-rate QPS          High offered rate [default: 30000]
  --peak-rate QPS          Peak offered rate [default: 60000]
  --phase-sec SEC          Default measured phase duration [default: 5]
  --measured-sec SEC       Measured duration after warmup [default: 60]
  --phase-iterations N     Override measured low/high/peak cycle count
  --phase-model MODE       bursty|clean-window [default: bursty]
  --warmup-sec SEC         Unmeasured warmup duration; 0 disables [default: 5]
  --prime-sec SEC          Clean-window prime duration [default: 10]
  --drain-sec SEC          Clean-window drain duration [default: 10]
  --cooldown-sec SEC       Clean-window cooldown duration [default: 10]
  --low-sec SEC            Low measured phase duration [default: --phase-sec]
  --high-sec SEC           High measured phase duration [default: --phase-sec]
  --burst-sec SEC          Alias for --high-sec
  --peak-sec SEC           Peak measured phase duration [default: --phase-sec]
  --low-cores N            Baseline low-phase LC core budget [default: 2]
  --mid-cores N            Baseline middle/high-phase LC core budget [default: midpoint]
  --high-cores N           Baseline peak/max LC core budget [default: 6]
  --boot-vcpus N           Boot/provisioned vCPUs for FC/CH baselines [default: 8]
  --hf-max-vcpus N         HyperFlux LC and BE max vCPUs [default: 8]
  --hf-lc-guaranteed-cores N
                           HyperFlux LC guaranteed/floor cores [default: 4]
  --hf-be-guaranteed-cores N
                           HyperFlux BE guaranteed/floor cores [default: 0]
  --bucket-ms MS           Derivation bucket width [default: 100]
  --actuation MODE         HyperFlux actuation: kflux|affinity [default: kflux]
  --cgroup-period-us US    cgroup cpu.max period for cgroup cases [default: 1000]
  --tpch-sf SF             TPC-H scale factor for --be tpch [default: 0.1]
  --tpch-dataset-dir DIR   TPC-H dataset directory [default: eval/tpch/dataset/sf-$SF]
  --tpch-mode MODE         TPC-H continuous BE mode [default: query_barrier]
  --strict                 Stop the matrix at the first failed case
  --dry-run                Write manifests and delegated commands only
  --extract-only           Only regenerate CSVs/plots from --out-root
  --skip-extract           Do not run derive.py
  --skip-plot              Do not run plot.py
  --help                   Show this help
EOF
}

ALL_CASES=(
  hyperflux-colocated
  fc-cgroup-colocated
  ch-cgroup-vhost-colocated
  ch-hotplug-vhost-colocated
  ch-cgroup-tap-colocated
  ch-hotplug-tap-colocated
)
OPTIONAL_CASES=(
  hyperflux-elastic
  fc-cgroup
  ch-cgroup-vhost
  ch-hotplug-vhost
  fc-static8
  ch-static8-vhost
)

CASE="all"
BE_APP="${BURSTY_BE:-x264}"
OUT_ROOT=""
REPETITIONS="1"
LOW_RATE="5000"
HIGH_RATE="30000"
PEAK_RATE="60000"
PHASE_SEC="5"
MEASURED_SEC="60"
PHASE_ITERATIONS=""
PHASE_MODEL="${BURSTY_PHASE_MODEL:-bursty}"
WARMUP_SEC="5"
PRIME_SEC="${BURSTY_PRIME_SEC:-10}"
DRAIN_SEC="${BURSTY_DRAIN_SEC:-10}"
COOLDOWN_SEC="${BURSTY_COOLDOWN_SEC:-10}"
LOW_SEC=""
HIGH_SEC=""
PEAK_SEC=""
LOW_CORES="2"
MID_CORES="${BURSTY_MID_CORES:-}"
HIGH_CORES="6"
BOOT_VCPUS="8"
HF_MAX_VCPUS="${BURSTY_HF_MAX_VCPUS:-8}"
HF_LC_MAX_VCPUS="${BURSTY_HF_LC_MAX_VCPUS:-}"
HF_BE_MAX_VCPUS="${BURSTY_HF_BE_MAX_VCPUS:-}"
HF_LC_GUARANTEED_CORES="${BURSTY_HF_LC_GUARANTEED_CORES:-4}"
HF_BE_GUARANTEED_CORES="${BURSTY_HF_BE_GUARANTEED_CORES:-0}"
BUCKET_MS="100"
ACTUATION="kflux"
CGROUP_PERIOD_US="1000"
TPCH_SF_VALUE="${TPCH_SF:-0.1}"
TPCH_DATASET_DIR_VALUE="${TPCH_DATASET_DIR:-}"
TPCH_MODE_VALUE="${TPCH_MODE:-query_barrier}"
STRICT=0
DRY_RUN=0
EXTRACT_ONLY=0
SKIP_EXTRACT=0
SKIP_PLOT=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --case) CASE="${2:-}"; shift 2 ;;
    --be) BE_APP="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --repetitions) REPETITIONS="${2:-}"; shift 2 ;;
    --low-rate) LOW_RATE="${2:-}"; shift 2 ;;
    --high-rate) HIGH_RATE="${2:-}"; shift 2 ;;
    --peak-rate) PEAK_RATE="${2:-}"; shift 2 ;;
    --phase-sec) PHASE_SEC="${2:-}"; shift 2 ;;
    --measured-sec) MEASURED_SEC="${2:-}"; shift 2 ;;
    --phase-iterations) PHASE_ITERATIONS="${2:-}"; shift 2 ;;
    --phase-model) PHASE_MODEL="${2:-}"; shift 2 ;;
    --warmup-sec) WARMUP_SEC="${2:-}"; shift 2 ;;
    --prime-sec) PRIME_SEC="${2:-}"; shift 2 ;;
    --drain-sec) DRAIN_SEC="${2:-}"; shift 2 ;;
    --cooldown-sec) COOLDOWN_SEC="${2:-}"; shift 2 ;;
    --low-sec) LOW_SEC="${2:-}"; shift 2 ;;
    --high-sec|--burst-sec) HIGH_SEC="${2:-}"; shift 2 ;;
    --peak-sec) PEAK_SEC="${2:-}"; shift 2 ;;
    --final-low-sec) note "--final-low-sec is ignored by the three measured-phase plan"; shift 2 ;;
    --low-cores) LOW_CORES="${2:-}"; shift 2 ;;
    --mid-cores) MID_CORES="${2:-}"; shift 2 ;;
    --high-cores) HIGH_CORES="${2:-}"; shift 2 ;;
    --boot-vcpus) BOOT_VCPUS="${2:-}"; shift 2 ;;
    --hf-max-vcpus) HF_MAX_VCPUS="${2:-}"; shift 2 ;;
    --hf-lc-max-vcpus) HF_LC_MAX_VCPUS="${2:-}"; shift 2 ;;
    --hf-be-max-vcpus) HF_BE_MAX_VCPUS="${2:-}"; shift 2 ;;
    --hf-lc-guaranteed-cores) HF_LC_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --hf-be-guaranteed-cores) HF_BE_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --bucket-ms) BUCKET_MS="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --cgroup-period-us) CGROUP_PERIOD_US="${2:-}"; shift 2 ;;
    --tpch-sf) TPCH_SF_VALUE="${2:-}"; shift 2 ;;
    --tpch-dataset-dir) TPCH_DATASET_DIR_VALUE="${2:-}"; shift 2 ;;
    --tpch-mode) TPCH_MODE_VALUE="${2:-}"; shift 2 ;;
    --strict) STRICT=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-extract) SKIP_EXTRACT=1; shift ;;
    --skip-plot) SKIP_PLOT=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

LOW_SEC="${LOW_SEC:-${PHASE_SEC}}"
HIGH_SEC="${HIGH_SEC:-${PHASE_SEC}}"
PEAK_SEC="${PEAK_SEC:-${PHASE_SEC}}"
if [[ -z "${MID_CORES}" ]]; then
  MID_CORES=$(((LOW_CORES + HIGH_CORES) / 2))
fi
HF_LC_MAX_VCPUS="${HF_LC_MAX_VCPUS:-${HF_MAX_VCPUS}}"
HF_BE_MAX_VCPUS="${HF_BE_MAX_VCPUS:-${HF_MAX_VCPUS}}"

case "${BE_APP}" in
  x264|tpch) ;;
  *) die "--be must be x264 or tpch" ;;
esac
case "${TPCH_MODE_VALUE}" in
  partition_scan|query_barrier) ;;
  *) die "--tpch-mode must be partition_scan or query_barrier" ;;
esac
case "${ACTUATION}" in
  kflux|affinity) ;;
  *) die "--actuation must be kflux or affinity" ;;
esac
case "${PHASE_MODEL}" in
  bursty|clean-window) ;;
  *) die "--phase-model must be bursty or clean-window" ;;
esac

for value in "${REPETITIONS}" "${LOW_RATE}" "${HIGH_RATE}" "${PEAK_RATE}" "${PHASE_SEC}" \
  "${MEASURED_SEC}" "${LOW_SEC}" "${HIGH_SEC}" "${PEAK_SEC}" "${LOW_CORES}" \
  "${MID_CORES}" "${HIGH_CORES}" "${BOOT_VCPUS}" "${HF_MAX_VCPUS}" "${HF_LC_MAX_VCPUS}" \
  "${HF_BE_MAX_VCPUS}" "${BUCKET_MS}" "${CGROUP_PERIOD_US}"; do
  [[ "${value}" =~ ^[1-9][0-9]*$ ]] || die "numeric options must be positive integers; got '${value}'"
done
for value in "${HF_LC_GUARANTEED_CORES}" "${HF_BE_GUARANTEED_CORES}"; do
  [[ "${value}" =~ ^[0-9]+$ ]] || die "HyperFlux guaranteed-core options must be non-negative integers; got '${value}'"
done
if [[ -n "${PHASE_ITERATIONS}" ]]; then
  [[ "${PHASE_ITERATIONS}" =~ ^[1-9][0-9]*$ ]] || die "--phase-iterations must be a positive integer; got '${PHASE_ITERATIONS}'"
fi
for value in "${WARMUP_SEC}" "${PRIME_SEC}" "${DRAIN_SEC}" "${COOLDOWN_SEC}"; do
  [[ "${value}" =~ ^[0-9]+$ ]] || die "duration options must be non-negative integers; got '${value}'"
done
if [[ "${PHASE_MODEL}" == "clean-window" && -n "${PHASE_ITERATIONS}" ]]; then
  die "--phase-iterations is only valid with --phase-model bursty"
fi
(( LOW_CORES <= MID_CORES )) || die "--low-cores must be <= --mid-cores"
(( MID_CORES <= HIGH_CORES )) || die "--mid-cores must be <= --high-cores"
(( HIGH_CORES <= BOOT_VCPUS )) || die "--high-cores must be <= --boot-vcpus"
(( HF_LC_GUARANTEED_CORES <= HF_LC_MAX_VCPUS )) || die "--hf-lc-guaranteed-cores must be <= --hf-lc-max-vcpus/--hf-max-vcpus"
(( HF_BE_GUARANTEED_CORES <= HF_BE_MAX_VCPUS )) || die "--hf-be-guaranteed-cores must be <= --hf-be-max-vcpus/--hf-max-vcpus"
(( HF_LC_GUARANTEED_CORES + HF_BE_GUARANTEED_CORES <= 16 )) || die "sum of HyperFlux guaranteed cores must be <= eval scenario managed-core limit (16)"
BE_LOW_CORES=$((BOOT_VCPUS - LOW_CORES))
BE_MID_CORES=$((BOOT_VCPUS - MID_CORES))
BE_HIGH_CORES=$((BOOT_VCPUS - HIGH_CORES))
(( BE_HIGH_CORES > 0 )) || die "--boot-vcpus - --high-cores must be > 0 for BE"
(( BE_HIGH_CORES <= BE_MID_CORES && BE_MID_CORES <= BE_LOW_CORES )) || die "BE peak cores must be <= BE mid cores <= BE low cores"
CH_QUEUE_COUNT="${CH_NET_QUEUES:-$((BOOT_VCPUS * 2))}"
[[ "${CH_QUEUE_COUNT}" =~ ^[1-9][0-9]*$ ]] || die "CH_NET_QUEUES must be a positive integer"
(( CH_QUEUE_COUNT >= 2 && CH_QUEUE_COUNT % 2 == 0 )) || die "CH_NET_QUEUES must be an even integer >= 2"
(( CH_QUEUE_COUNT / 2 <= BOOT_VCPUS )) || die "CH_NET_QUEUES/2 must be <= --boot-vcpus"

DEFAULT_VM_HOST_CORES="${BURSTY_VM_HOST_CORES:-3-10}"
DEFAULT_SERVICE_CORES="${BURSTY_SERVICE_CORES:-0,1,2}"
DEFAULT_HF_ALLOWED_CORES="${BURSTY_HF_ALLOWED_CORES:-0,1,3,4,5,6,7,8,9,10}"
DEFAULT_HF_BOUNDED_CORES="${BURSTY_HF_BOUNDED_CORES:-10}"
DEFAULT_HF_CONTROL_CORE="${BURSTY_HF_CONTROL_CORE:-0}"
DEFAULT_HF_DATAPLANE_CORE="${BURSTY_HF_DATAPLANE_CORE:-1}"
DEFAULT_DRIVER_CORES="${BURSTY_DRIVER_CORES:-$(bench_client_cpus_outside BURSTY_DRIVER_CORES 0-10)}"
DEFAULT_LC_DRIVER_CORES="${BURSTY_LC_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}"
DEFAULT_BE_DRIVER_CORES="${BURSTY_BE_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}"

contains_case() {
  local needle="$1"
  local item
  for item in "${ALL_CASES[@]}" "${OPTIONAL_CASES[@]}"; do
    [[ "${item}" == "${needle}" ]] && return 0
  done
  return 1
}

selected_cases() {
  if [[ "${CASE}" == "all" ]]; then
    if [[ "${BE_APP}" == "tpch" ]]; then
      printf '%s\n' hyperflux-colocated
      return
    fi
    printf '%s\n' "${ALL_CASES[@]}"
    return
  fi
  contains_case "${CASE}" || die "--case must be all or one of: ${ALL_CASES[*]} ${OPTIONAL_CASES[*]}"
  printf '%s\n' "${CASE}"
}

if [[ "${BE_APP}" == "tpch" && "${CASE}" != "all" && "${CASE}" != "hyperflux-colocated" ]]; then
  die "--be tpch is supported only for --case hyperflux-colocated"
fi

json_quote() {
  python3 - "$1" <<'PY'
import json
import sys

print(json.dumps(sys.argv[1]))
PY
}

workload_slug() {
  case "${BE_APP}" in
    x264) printf 'memcached+x264\n' ;;
    tpch) printf 'memcached+tpch\n' ;;
  esac
}

be_label() {
  case "${BE_APP}" in
    x264) printf 'x264\n' ;;
    tpch) printf 'TPC-H Q1\n' ;;
  esac
}

workload_label() {
  printf 'Memcached+%s\n' "$(be_label)"
}

hyperflux_scenario_name() {
  printf 'bursty-memcached-%s\n' "${BE_APP}"
}

tpch_guest_elf() {
  case "${TPCH_MODE_VALUE}" in
    query_barrier)
      printf 'hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1_continuous_query\n'
      ;;
    partition_scan)
      printf 'hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1_continuous\n'
      ;;
  esac
}

colocation_variant() {
  if [[ "${BE_APP}" == "tpch" && "${TPCH_MODE_VALUE}" == "query_barrier" ]]; then
    printf 'short-query\n'
  else
    printf 'short\n'
  fi
}

be_workload_fairness_text() {
  case "${BE_APP}" in
    x264)
      cat <<'EOF'
  VM.
EOF
      ;;
    tpch)
      cat <<EOF
  VM. The BE VM runs the in-guest continuous TPC-H Q1 loop at SF ${TPCH_SF_VALUE}
  in ${TPCH_MODE_VALUE} mode; it has no separate host-side BE load generator.
EOF
      ;;
  esac
}

phase_shape_description() {
  if [[ "${PHASE_MODEL}" == "clean-window" ]]; then
    cat <<EOF
  The clean-window shape is aligned with eval/colocation-sweep: prime=${PRIME_SEC}s
  at ${LOW_RATE} qps (unmeasured), drain=${DRAIN_SEC}s at 0 qps (unmeasured),
  measure=${MEASURED_SEC}s at ${PEAK_RATE} qps (measured), and
  cooldown=${COOLDOWN_SEC}s at 0 qps (unmeasured). Plots and derived summaries
  include only the measure window.
EOF
  else
    cat <<EOF
  The warmup phase is ${WARMUP_SEC}s at ${LOW_RATE} qps and is marked
  unmeasured. Plots and derived phase summaries omit it. The measured cycle
  repeats ${PHASE_ITERATIONS} times for ${MEASURED_DURATION}s total after
  warmup: low=${LOW_SEC}s at ${LOW_RATE} qps, high=${HIGH_SEC}s at ${HIGH_RATE}
  qps, and peak=${PEAK_SEC}s at ${PEAK_RATE} qps.
EOF
  fi
}

phase_model_short_description() {
  if [[ "${PHASE_MODEL}" == "clean-window" ]]; then
    printf 'sweep-aligned clean window: prime %ss@%s, drain %ss@0, measure %ss@%s, cooldown %ss@0' \
      "${PRIME_SEC}" "${LOW_RATE}" "${DRAIN_SEC}" "${MEASURED_SEC}" "${PEAK_RATE}" "${COOLDOWN_SEC}"
  else
    printf 'warmup plus %s repeated %ss/%ss/%ss phases at %s/%s/%s qps' \
      "${PHASE_ITERATIONS}" "${LOW_SEC}" "${HIGH_SEC}" "${PEAK_SEC}" \
      "${LOW_RATE}" "${HIGH_RATE}" "${PEAK_RATE}"
  fi
}

baseline_schedule_description() {
  if [[ "${PHASE_MODEL}" == "clean-window" ]]; then
    cat <<EOF
- Baseline redistribution schedule: prime, drain, and cooldown allocate LC:BE =
  ${LOW_CORES}:${BE_LOW_CORES} cores; the measured window allocates LC:BE =
  ${HIGH_CORES}:${BE_HIGH_CORES} cores. The LC schedule is ${CORE_SCHEDULE}.
  The BE schedule is ${BE_CORE_SCHEDULE}. This oracle schedule applies only
  to the cgroup and Cloud Hypervisor hotplug baselines.
EOF
  else
    cat <<EOF
- Baseline redistribution schedule: warmup and low allocate LC:BE =
  ${LOW_CORES}:${BE_LOW_CORES} cores; high allocates LC:BE =
  ${MID_CORES}:${BE_MID_CORES} cores; peak allocates LC:BE =
  ${HIGH_CORES}:${BE_HIGH_CORES} cores. The LC schedule is ${CORE_SCHEDULE}.
  The BE schedule is ${BE_CORE_SCHEDULE}. This oracle schedule applies only
  to the cgroup and Cloud Hypervisor hotplug baselines.
EOF
  fi
}

PHASE_SPEC=""
RATE_PHASES=""
CORE_SCHEDULE=""
BE_CORE_SCHEDULE=""
TOTAL_DURATION=0
CYCLE_DURATION=0
MEASURED_DURATION=0

append_csv() {
  local current="$1"
  local item="$2"
  if [[ -n "${current}" ]]; then
    printf '%s,%s' "${current}" "${item}"
  else
    printf '%s' "${item}"
  fi
}

add_phase() {
  local name="$1"
  local duration="$2"
  local rate="$3"
  local measured="$4"
  local lc_cores="$5"
  local be_cores="$6"
  local lc_pressure="$7"
  local start_s="${TOTAL_DURATION}"
  PHASE_SPEC="$(append_csv "${PHASE_SPEC}" "${name}:${duration}:${rate}:${measured}:${lc_cores}:${be_cores}:${lc_pressure}")"
  RATE_PHASES="$(append_csv "${RATE_PHASES}" "${name}:${duration}:${rate}:${measured}")"
  CORE_SCHEDULE="$(append_csv "${CORE_SCHEDULE}" "${start_s}:${lc_cores}")"
  BE_CORE_SCHEDULE="$(append_csv "${BE_CORE_SCHEDULE}" "${start_s}:${be_cores}")"
  TOTAL_DURATION=$((TOTAL_DURATION + duration))
  if [[ "${measured}" == "1" ]]; then
    MEASURED_DURATION=$((MEASURED_DURATION + duration))
  fi
}

if [[ "${PHASE_MODEL}" == "bursty" ]]; then
  CYCLE_DURATION=$((LOW_SEC + HIGH_SEC + PEAK_SEC))
  if [[ -z "${PHASE_ITERATIONS}" ]]; then
    (( MEASURED_SEC % CYCLE_DURATION == 0 )) || die "--measured-sec (${MEASURED_SEC}) must be divisible by one phase cycle (${CYCLE_DURATION}); set --phase-iterations to override"
    PHASE_ITERATIONS=$((MEASURED_SEC / CYCLE_DURATION))
  else
    MEASURED_SEC=$((PHASE_ITERATIONS * CYCLE_DURATION))
  fi

  if (( WARMUP_SEC > 0 )); then
    add_phase "warmup" "${WARMUP_SEC}" "${LOW_RATE}" 0 "${LOW_CORES}" "${BE_LOW_CORES}" 0
  fi
  for iter in $(seq 1 "${PHASE_ITERATIONS}"); do
    add_phase "low${iter}" "${LOW_SEC}" "${LOW_RATE}" 1 "${LOW_CORES}" "${BE_LOW_CORES}" 0
    add_phase "high${iter}" "${HIGH_SEC}" "${HIGH_RATE}" 1 "${MID_CORES}" "${BE_MID_CORES}" 1
    add_phase "peak${iter}" "${PEAK_SEC}" "${PEAK_RATE}" 1 "${HIGH_CORES}" "${BE_HIGH_CORES}" 1
  done
else
  PHASE_ITERATIONS=1
  CYCLE_DURATION="${MEASURED_SEC}"
  WARMUP_SEC=0
  if (( PRIME_SEC > 0 )); then
    add_phase "prime" "${PRIME_SEC}" "${LOW_RATE}" 0 "${LOW_CORES}" "${BE_LOW_CORES}" 0
  fi
  if (( DRAIN_SEC > 0 )); then
    add_phase "drain" "${DRAIN_SEC}" 0 0 "${LOW_CORES}" "${BE_LOW_CORES}" 0
  fi
  add_phase "measure" "${MEASURED_SEC}" "${PEAK_RATE}" 1 "${HIGH_CORES}" "${BE_HIGH_CORES}" 1
  if (( COOLDOWN_SEC > 0 )); then
    add_phase "cooldown" "${COOLDOWN_SEC}" 0 0 "${LOW_CORES}" "${BE_LOW_CORES}" 0
  fi
fi
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
TPCH_DATASET_DIR_VALUE="${TPCH_DATASET_DIR_VALUE:-${REPO_ROOT}/eval/tpch/dataset/sf-${TPCH_SF_VALUE}}"
TPCH_DATASET_JSON="$(json_quote "${TPCH_DATASET_DIR_VALUE}")"
mkdir -p "${OUT_ROOT}"

write_phase_plan() {
  python3 - "${OUT_ROOT}/phase-plan.json" \
    "${PHASE_SPEC}" "${LOW_RATE}" "${HIGH_RATE}" "${PEAK_RATE}" "${PHASE_SEC}" \
    "${MEASURED_SEC}" "${PHASE_ITERATIONS}" "${CYCLE_DURATION}" "${WARMUP_SEC}" \
    "${LOW_SEC}" "${HIGH_SEC}" "${PEAK_SEC}" "${LOW_CORES}" "${MID_CORES}" \
    "${HIGH_CORES}" "${BOOT_VCPUS}" "${BE_LOW_CORES}" "${BE_MID_CORES}" \
    "${BE_HIGH_CORES}" "${MEASURED_DURATION}" \
    "${HF_LC_MAX_VCPUS}" "${HF_BE_MAX_VCPUS}" \
    "${HF_LC_GUARANTEED_CORES}" "${HF_BE_GUARANTEED_CORES}" "$(workload_slug)" \
    "${PHASE_MODEL}" "${PRIME_SEC}" "${DRAIN_SEC}" "${COOLDOWN_SEC}" <<'PY'
import json
import sys
from pathlib import Path

out = Path(sys.argv[1])
phase_spec = sys.argv[2]
low_rate = int(sys.argv[3])
high_rate = int(sys.argv[4])
peak_rate = int(sys.argv[5])
phase_s = int(sys.argv[6])
measured_s = int(sys.argv[7])
phase_iterations = int(sys.argv[8])
cycle_s = int(sys.argv[9])
warmup_s = int(sys.argv[10])
low_s = int(sys.argv[11])
high_s = int(sys.argv[12])
peak_s = int(sys.argv[13])
low_cores = int(sys.argv[14])
mid_cores = int(sys.argv[15])
high_cores = int(sys.argv[16])
boot_vcpus = int(sys.argv[17])
be_low_cores = int(sys.argv[18])
be_mid_cores = int(sys.argv[19])
be_high_cores = int(sys.argv[20])
measured_duration = int(sys.argv[21])
hf_lc_max_vcpus = int(sys.argv[22])
hf_be_max_vcpus = int(sys.argv[23])
hf_lc_guaranteed_cores = int(sys.argv[24])
hf_be_guaranteed_cores = int(sys.argv[25])
workload = sys.argv[26]
phase_model = sys.argv[27]
prime_s = int(sys.argv[28])
drain_s = int(sys.argv[29])
cooldown_s = int(sys.argv[30])

cursor = 0
phases = []
for raw in phase_spec.split(","):
    name, duration_s, rate_rps, measured, lc_cores, be_cores, lc_pressure = raw.split(":")
    duration = int(duration_s)
    rate = int(rate_rps)
    cores = int(lc_cores)
    be_cores = int(be_cores)
    phases.append(
        {
            "name": name,
            "start_s": cursor,
            "duration_s": duration,
            "end_s": cursor + duration,
            "rate_rps": rate,
            "target_cores": cores,
            "lc_target_cores": cores,
            "be_target_cores": be_cores,
            "measured": measured == "1",
            "lc_pressure": lc_pressure == "1",
        }
    )
    cursor += duration
out.write_text(
    json.dumps(
        {
            "suite": "bursty",
            "workload": workload,
            "phase_model": phase_model,
            "total_duration_s": cursor,
            "measured_duration_s": measured_duration,
            "requested_measured_duration_s": measured_s,
            "phase_iterations": phase_iterations,
            "cycle_duration_s": cycle_s,
            "warmup_duration_s": warmup_s,
            "prime_duration_s": prime_s,
            "drain_duration_s": drain_s,
            "cooldown_duration_s": cooldown_s,
            "phase_duration_s": phase_s,
            "low_rate_rps": low_rate,
            "high_rate_rps": high_rate,
            "peak_rate_rps": peak_rate,
            "measure_rate_rps": peak_rate,
            "low_duration_s": low_s,
            "high_duration_s": high_s,
            "peak_duration_s": peak_s,
            "low_cores": low_cores,
            "mid_cores": mid_cores,
            "high_cores": high_cores,
            "peak_cores": high_cores,
            "boot_vcpus": boot_vcpus,
            "baseline_low_lc_cores": low_cores,
            "baseline_mid_lc_cores": mid_cores,
            "baseline_high_lc_cores": mid_cores,
            "baseline_peak_lc_cores": high_cores,
            "be_low_cores": be_low_cores,
            "be_mid_cores": be_mid_cores,
            "be_high_cores": be_high_cores,
            "be_peak_cores": be_high_cores,
            "baseline_low_be_cores": be_low_cores,
            "baseline_mid_be_cores": be_mid_cores,
            "baseline_high_be_cores": be_mid_cores,
            "baseline_peak_be_cores": be_high_cores,
            "hyperflux_lc_max_vcpus": hf_lc_max_vcpus,
            "hyperflux_be_max_vcpus": hf_be_max_vcpus,
            "hyperflux_lc_guaranteed_cores": hf_lc_guaranteed_cores,
            "hyperflux_be_guaranteed_cores": hf_be_guaranteed_cores,
            "phases": phases,
        },
        indent=2,
    )
    + "\n",
    encoding="utf-8",
)
PY
}

write_manifest() {
  cat >"${OUT_ROOT}/run.env" <<EOF
suite=bursty
workload=$(workload_slug)
be_app=${BE_APP}
$(memcached_server_run_env)
fairness_contract=mechanism_comparison_with_best_case_baseline_oracle
rate_policy=all_cases_share_same_driver_rate_phases
baseline_actuation_policy=phase_boundary_oracle_for_cgroup_and_ch_hotplug
baseline_actuation_alignment=strict_after_runner_started_ack_no_early
hyperflux_actuation_policy=demand_driven_fluxion_allocator
cgroup_scope=microvm_vmm_process_only
cgroup_ch_includes_vhost_user_net_backend=0
ch_vhost_backend_scope=exclusive_service_cores
hyperflux_service_cores_outside_vm_envelope=1
hyperflux_network_mode=packet_af_packet
firecracker_network_mode=tap
cloud_hypervisor_network_mode=from_case_name
baseline_boot_vcpus=${BOOT_VCPUS}
baseline_low_lc_cores=${LOW_CORES}
baseline_mid_lc_cores=${MID_CORES}
baseline_high_lc_cores=${MID_CORES}
baseline_peak_lc_cores=${HIGH_CORES}
baseline_low_be_cores=${BE_LOW_CORES}
baseline_mid_be_cores=${BE_MID_CORES}
baseline_high_be_cores=${BE_MID_CORES}
baseline_peak_be_cores=${BE_HIGH_CORES}
hyperflux_lc_max_vcpus=${HF_LC_MAX_VCPUS}
hyperflux_be_max_vcpus=${HF_BE_MAX_VCPUS}
hyperflux_lc_guaranteed_cores=${HF_LC_GUARANTEED_CORES}
hyperflux_be_guaranteed_cores=${HF_BE_GUARANTEED_CORES}
ch_hotplug_boot_vcpus=${BOOT_VCPUS}
ch_hotplug_max_vcpus=${BOOT_VCPUS}
ch_hotplug_net_queues=${CH_QUEUE_COUNT}
ch_hotplug_queue_pairs=$((CH_QUEUE_COUNT / 2))
ch_cgroup_net_queues=${CH_QUEUE_COUNT}
ch_cgroup_queue_pairs=$((CH_QUEUE_COUNT / 2))
ch_queue_policy=boot_vcpus_${BOOT_VCPUS}_with_${CH_QUEUE_COUNT}_vhost_queues
case=${CASE}
cases=$(selected_cases | paste -sd' ' -)
out_root=${OUT_ROOT}
repetitions=${REPETITIONS}
low_rate=${LOW_RATE}
high_rate=${HIGH_RATE}
peak_rate=${PEAK_RATE}
measure_rate=${PEAK_RATE}
phase_model=${PHASE_MODEL}
phase_sec=${PHASE_SEC}
measured_sec=${MEASURED_SEC}
phase_iterations=${PHASE_ITERATIONS}
cycle_sec=${CYCLE_DURATION}
warmup_sec=${WARMUP_SEC}
prime_sec=${PRIME_SEC}
drain_sec=${DRAIN_SEC}
cooldown_sec=${COOLDOWN_SEC}
low_sec=${LOW_SEC}
high_sec=${HIGH_SEC}
burst_sec=${HIGH_SEC}
peak_sec=${PEAK_SEC}
duration=${TOTAL_DURATION}
measured_duration=${MEASURED_DURATION}
rate_phases=${RATE_PHASES}
phase_spec=${PHASE_SPEC}
low_cores=${LOW_CORES}
mid_cores=${MID_CORES}
high_cores=${HIGH_CORES}
peak_cores=${HIGH_CORES}
be_low_cores=${BE_LOW_CORES}
be_mid_cores=${BE_MID_CORES}
be_high_cores=${BE_HIGH_CORES}
be_peak_cores=${BE_HIGH_CORES}
boot_vcpus=${BOOT_VCPUS}
core_schedule=${CORE_SCHEDULE}
lc_core_schedule=${CORE_SCHEDULE}
be_core_schedule=${BE_CORE_SCHEDULE}
baseline_oracle_lc_core_schedule=${CORE_SCHEDULE}
baseline_oracle_be_core_schedule=${BE_CORE_SCHEDULE}
bucket_ms=${BUCKET_MS}
actuation=${ACTUATION}
cgroup_period_us=${CGROUP_PERIOD_US}
strict=${STRICT}
dry_run=${DRY_RUN}
extract_only=${EXTRACT_ONLY}
vm_host_cores=${DEFAULT_VM_HOST_CORES}
service_cores=${DEFAULT_SERVICE_CORES}
hyperflux_allowed_cores=${DEFAULT_HF_ALLOWED_CORES}
hyperflux_bounded_cores=${DEFAULT_HF_BOUNDED_CORES}
hyperflux_control_core=${DEFAULT_HF_CONTROL_CORE}
hyperflux_dataplane_core=${DEFAULT_HF_DATAPLANE_CORE}
driver_cores=${DEFAULT_DRIVER_CORES}
lc_driver_cores=${DEFAULT_LC_DRIVER_CORES}
be_driver_cores=${DEFAULT_BE_DRIVER_CORES}
connections=${CONNECTIONS:-64}
pipeline_window=${PIPELINE_WINDOW:-1}
profile=${PROFILE:-ycsb-b}
keyspace=${KEYSPACE:-100000}
value_bytes=${VALUE_BYTES:-256}
cache_mb=${CACHE_MB:-64}
seed=${SEED:-1}
max_connections=${MAX_CONNECTIONS:-4096}
ch_net_mode=from_case_name
x264_connections=${X264_CONNECTIONS:-4}
x264_width=${X264_WIDTH:-352}
x264_height=${X264_HEIGHT:-288}
x264_frames=${X264_FRAMES:-8}
x264_qp=${X264_QP:-26}
x264_search_range=${X264_SEARCH_RANGE:-16}
x264_seed=${X264_SEED:-1}
tpch_mode=${TPCH_MODE_VALUE}
tpch_sf=${TPCH_SF_VALUE}
tpch_dataset_dir=${TPCH_DATASET_DIR_VALUE}
EOF
}

write_fairness_notes() {
  cat >"${OUT_ROOT}/FAIRNESS.md" <<EOF
# Bursty Memcached Fairness Contract

This result root compares mechanisms under one shared $(workload_label) colocation shape:

- Workload: Memcached latency-critical traffic plus a closed-loop $(be_label) best-effort
$(be_workload_fairness_text)
  Memcached uses the same shared driver, rate phases, keyspace, value size,
  connections, pipeline window, cache size, and random seed in every case.
$(phase_shape_description)
- Core envelope: VM vCPU work is confined to ${DEFAULT_VM_HOST_CORES} by default.
  Firecracker and Cloud Hypervisor baselines boot ${BOOT_VCPUS} vCPUs per VM so
  their provisioned guest shape can stay fixed across phases.
  HyperFlux follows the colocation-sweep placement convention: Fluxion's
  allowed set is ${DEFAULT_HF_ALLOWED_CORES}, it runs on
  ${DEFAULT_HF_CONTROL_CORE} and ${DEFAULT_HF_DATAPLANE_CORE}, and the bounded policy has ${DEFAULT_HF_BOUNDED_CORES}
  total cores, leaving an 8-core managed VM pool after its own two cores.
$(baseline_schedule_description)
- Baseline actuation: cgroup and Cloud Hypervisor hotplug receive a best-case oracle
  at known phase boundaries. The offset-0 allocation is installed before drivers
  start; later actuator sleeps are measured only after runner started-ack files
  are observed, so baseline actuation can be late but is not scheduled early
  relative to phase changes. This removes controller-detection delay from the baselines.
- HyperFlux actuation: Fluxion remains demand driven. It gets the same workload phases
  but is not externally told when the high/peak phases start and does not receive
  the baseline LC:BE phase schedule. HyperFlux boots the LC VM with max
  ${HF_LC_MAX_VCPUS} vCPUs and guaranteed ${HF_LC_GUARANTEED_CORES} cores,
  and the BE VM with max ${HF_BE_MAX_VCPUS} vCPUs and guaranteed
  ${HF_BE_GUARANTEED_CORES} cores. Fluxion reallocates active cores from
  runtime metrics within the VM-core envelope.
- cgroup scope: each VM VMM process gets its own cgroup v2 cpu.max budget. Cloud
  Hypervisor vhost-user-net backends are host-side service processes pinned to
  ${DEFAULT_SERVICE_CORES}; they are not added to VM cgroups and are not
  resized by hotplug.
- cgroup phases: cgroup cases boot ${BOOT_VCPUS} vCPUs, then write cpu.max quotas
  from the shared schedule. With the current period of ${CGROUP_PERIOD_US} us, the
  LC cgroup writes $((LOW_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US} in warmup/low
  phases, $((MID_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US} in high phases, and
  $((HIGH_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US} in peak phases.
  The BE cgroup writes $((BE_LOW_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US}
  in warmup/low phases, $((BE_MID_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US}
  in high phases, and $((BE_HIGH_CORES * CGROUP_PERIOD_US)) ${CGROUP_PERIOD_US}
  in peak phases.
- cgroup period: cgroup cases use cpu.max period ${CGROUP_PERIOD_US} us. This keeps
  the cgroup baseline focused on core-budget actuation rather than the default
  100 ms CFS bandwidth period.
- Cloud Hypervisor hotplug: both LC and BE VMs boot ${BOOT_VCPUS} vCPUs with
  ${CH_QUEUE_COUNT} vhost queues ($((CH_QUEUE_COUNT / 2)) queue pairs), or one TAP queue pair
  in the tap cases. Before either driver starts, the paired actuator resizes LC to
  ${LOW_CORES} vCPUs and BE to ${BE_LOW_CORES} vCPUs. At each phase boundary it applies the shared
  LC:BE schedule (${LOW_CORES}:${BE_LOW_CORES}, ${MID_CORES}:${BE_MID_CORES},
  ${HIGH_CORES}:${BE_HIGH_CORES}), shrinking the donor before growing the recipient.

Interpretation: use this harness for an apples-to-apples workload, guest provisioning,
and host-core-envelope comparison, with explicit mechanism caveats above. The
baseline rows are oracle-driven redistribution rows; HyperFlux remains demand-driven.
EOF
}

ensure_tpch_dataset() {
  if [[ "${BE_APP}" != "tpch" || "${EXTRACT_ONLY}" == "1" || "${DRY_RUN}" == "1" ]]; then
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

write_reproducer() {
  local case_root="$1"
  shift
  local -a env_args=()
  while [[ "$#" -gt 0 && "$1" != "--" ]]; do
    env_args+=("$1")
    shift
  done
  [[ "$#" -gt 0 && "$1" == "--" ]] || die "internal reproducer call missing --"
  shift
  local -a cmd=("$@")

  {
    printf '#!/usr/bin/env bash\n'
    printf 'set -euo pipefail\n'
    printf 'cd %q\n' "${REPO_ROOT}"
    printf 'env'
    local item
    for item in "${env_args[@]}"; do
      printf ' %q' "${item}"
    done
    local word
    for word in "${cmd[@]}"; do
      printf ' %q' "${word}"
    done
    printf '\n'
  } >"${case_root}/reproduce.sh"
  chmod +x "${case_root}/reproduce.sh"
}

run_direct_case() {
  local rep="$1"
  local case_name="$2"
  local script="$3"
  shift 3
  local rep_dir
  rep_dir="$(printf '%02d' "${rep}")"
  local case_root="${OUT_ROOT}/rep-${rep_dir}/${case_name}"
  mkdir -p "${case_root}"

  local -a env_args=("$@")
  env_args+=(
    "MEMCACHED_SERVER=${MEMCACHED_SERVER}"
    "MEMCACHED_SERVER_MODEL=${MEMCACHED_SERVER_MODEL}"
    "OUT_ROOT=${case_root}"
    "RATE_PHASES=${RATE_PHASES}"
    "DURATION=${TOTAL_DURATION}"
    "RATE_RPS=${LOW_RATE}"
    "CONNECTIONS=${CONNECTIONS:-64}"
    "PIPELINE_WINDOW=${PIPELINE_WINDOW:-1}"
    "PROFILE=${PROFILE:-ycsb-b}"
    "KEYSPACE=${KEYSPACE:-100000}"
    "VALUE_BYTES=${VALUE_BYTES:-256}"
    "CACHE_MB=${CACHE_MB:-64}"
    "WARMUP_OPS=${WARMUP_OPS:-0}"
    "SEED=${SEED:-1}"
    "MAX_CONNECTIONS=${MAX_CONNECTIONS:-4096}"
  )
  local -a cmd=("${REPO_ROOT}/${script}")
  write_reproducer "${case_root}" "${env_args[@]}" -- "${cmd[@]}"

  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run case=${case_name} rep=${rep}: wrote ${case_root}/reproduce.sh"
    return 0
  fi

  note "rep=${rep}/${REPETITIONS} case=${case_name}"
  local rc=0
  env "${env_args[@]}" "${cmd[@]}" \
    > >(tee "${case_root}/stdout.log") \
    2> >(tee "${case_root}/stderr.log" >&2) || rc=$?
  return "${rc}"
}

wait_for_file() {
  local path="$1"
  local timeout_s="$2"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    [[ -s "${path}" ]] && return 0
    sleep 0.05
  done
  return 1
}

write_env_file() {
  local path="$1"
  shift
  {
    local item
    for item in "$@"; do
      printf '%s\n' "${item}"
    done
  } >"${path}"
}

wait_for_colocation_ready() {
  local lc_pid="$1"
  local be_pid="$2"
  local lc_ready="$3"
  local be_ready="$4"
  local timeout_s="$5"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    if [[ -s "${lc_ready}" && -s "${be_ready}" ]]; then
      return 0
    fi
    if ! kill -0 "${lc_pid}" >/dev/null 2>&1; then
      return 1
    fi
    if ! kill -0 "${be_pid}" >/dev/null 2>&1; then
      return 1
    fi
    sleep 0.05
  done
  return 1
}

cleanup_cgroups_after_exit() {
  local case_root="$1"
  local cleanup_log_prefix="$2"
  shift 2
  local -a names=("$@")
  local -a cmd=("${SCRIPT_DIR}/scripts/actuate.py" cleanup-cgroups)
  local name
  for name in "${names[@]}"; do
    cmd+=(--cgroup-name "${name}")
  done
  cmd+=(--cleanup-wait-s "${BURSTY_CGROUP_CLEANUP_WAIT_SECONDS:-20}")
  local cleanup_rc=0
  "${cmd[@]}" \
    >"${case_root}/${cleanup_log_prefix}.stdout.log" \
    2>"${case_root}/${cleanup_log_prefix}.stderr.log" || cleanup_rc=$?
  if [[ "${cleanup_rc}" -ne 0 ]]; then
    sed 's/^/[cgroup-cleanup] /' "${case_root}/${cleanup_log_prefix}.stderr.log" >&2 || true
  fi
  return "${cleanup_rc}"
}

write_hyperflux_memcached_config() {
  local scenario_dir="$1"
  local config_dir="${scenario_dir}/memcached-config"
  mkdir -p "${config_dir}"
  cat >"${config_dir}/run.cfg" <<EOF
# Generated by eval/bursty/run.sh for the $(workload_slug) bursty scenario.
cache_mb=${CACHE_MB:-64}
hashpower=${MEMCACHED_HASHPOWER:-16}
item_lock_power=${MEMCACHED_ITEM_LOCK_POWER:-12}
max_connections=${MAX_CONNECTIONS:-4096}
value_bytes=${VALUE_BYTES:-256}
EOF
  printf '%s\n' "${config_dir}"
}

write_hyperflux_be_json() {
  case "${BE_APP}" in
    x264)
      cat <<EOF
    {
      "id": "be",
      "role": "best_effort",
      "vcpus_max": ${HF_BE_MAX_VCPUS},
      "memory_mb": ${BE_MEMORY_MB:-512},
      "guaranteed_cores": ${HF_BE_GUARANTEED_CORES},
      "spinning_vcpus": ${BURSTY_HF_BE_SPINNING_VCPUS:-0},
      "guest_elf": "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux",
      "workload": "x264_be",
      "connections": ${X264_CONNECTIONS:-4},
      "workers": ${HF_BE_MAX_VCPUS},
      "width": ${X264_WIDTH:-352},
      "height": ${X264_HEIGHT:-288},
      "frames": ${X264_FRAMES:-8},
      "qp": ${X264_QP:-26},
      "search_range": ${X264_SEARCH_RANGE:-16},
      "seed": ${X264_SEED:-1},
      "max_connections": ${X264_MAX_CONNECTIONS:-4096}
    }
EOF
      ;;
    tpch)
      cat <<EOF
    {
      "id": "be",
      "role": "best_effort",
      "vcpus_max": ${HF_BE_MAX_VCPUS},
      "memory_mb": ${BE_MEMORY_MB:-1024},
      "guaranteed_cores": ${HF_BE_GUARANTEED_CORES},
      "spinning_vcpus": ${BURSTY_HF_BE_SPINNING_VCPUS:-0},
      "guest_elf": "$(tpch_guest_elf)",
      "workload": "tpch_continuous",
      "mode": "${TPCH_MODE_VALUE}",
      "queries": ["q1"],
      "sf": ${TPCH_SF_VALUE},
      "dataset_dir_override": ${TPCH_DATASET_JSON}
    }
EOF
      ;;
  esac
}

write_hyperflux_colocation_scenario() {
  local scenario_path="$1"
  local scenario_dir
  scenario_dir="$(dirname "${scenario_path}")"
  local config_dir
  config_dir="$(write_hyperflux_memcached_config "${scenario_dir}")"
  local load_phases_json
  load_phases_json="$(python3 - "${PHASE_SPEC}" <<'PY'
import json
import sys

phases = []
for raw in sys.argv[1].split(","):
    name, duration_s, rate_rps, measured, _lc_cores, _be_cores, lc_pressure = raw.split(":")
    phases.append(
        {
            "name": name,
            "duration_s": int(duration_s),
            "rate_qps": int(rate_rps),
            "measured": measured == "1",
            "lc_pressure": lc_pressure == "1",
        }
    )
print(json.dumps(phases, indent=10))
PY
)"
  local be_json
  be_json="$(write_hyperflux_be_json)"
  local scenario_name
  scenario_name="$(hyperflux_scenario_name)"
  cat >"${scenario_path}" <<EOF
{
  "schema_version": 1,
  "name": "${scenario_name}",
  "description": "$(workload_label) HyperFlux elastic allocation, phase_model=${PHASE_MODEL}, $(phase_model_short_description): LC max ${HF_LC_MAX_VCPUS} guarantee ${HF_LC_GUARANTEED_CORES}, BE max ${HF_BE_MAX_VCPUS} guarantee ${HF_BE_GUARANTEED_CORES}",
  "duration_s": ${TOTAL_DURATION},
  "actuation_mode": "${ACTUATION}",
  "lc_pattern": "a",
  "snapshot_root": "${scenario_dir}",
  "vms": [
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": ${HF_LC_MAX_VCPUS},
      "memory_mb": 256,
      "guaranteed_cores": ${HF_LC_GUARANTEED_CORES},
      "spinning_vcpus": ${BURSTY_HF_LC_SPINNING_VCPUS:-0},
      "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux",
      "attached_dirs": [{ "label": "config", "host_path": "${config_dir}" }],
      "workload": "memcached_lc",
      "profile": "${PROFILE:-ycsb-b}",
      "keyspace": ${KEYSPACE:-100000},
      "value_bytes": ${VALUE_BYTES:-256},
      "cache_mb": ${CACHE_MB:-64},
      "driver_concurrency": ${CONNECTIONS:-64},
      "pipeline_window_per_connection": ${PIPELINE_WINDOW:-1},
      "warmup_ops": ${WARMUP_OPS:-0},
      "seed": ${SEED:-1},
      "load": {
        "shape": "phased_step_function",
        "seed": ${SEED:-1},
        "phases": ${load_phases_json}
      }
    },
${be_json}
  ],
  "telemetry": {
    "file_name": "telemetry.jsonl",
    "emit_workload_metrics": true,
    "emit_harvest_events": true
  }
}
EOF
}

run_hyperflux_colocation_case() {
  local rep="$1"
  local case_name="$2"
  local rep_dir
  rep_dir="$(printf '%02d' "${rep}")"
  local case_root="${OUT_ROOT}/rep-${rep_dir}/${case_name}"
  local scenario_path="${case_root}/scenario.json"
  mkdir -p "${case_root}"
  write_hyperflux_colocation_scenario "${scenario_path}"
  local scenario_name
  scenario_name="$(hyperflux_scenario_name)"
  {
    printf 'case=%s\n' "${case_name}"
    printf 'be_app=%s\n' "${BE_APP}"
    printf 'workload=%s\n' "$(workload_slug)"
    printf 'baseline_oracle_lc_core_schedule=%s\n' "${CORE_SCHEDULE}"
    printf 'baseline_oracle_be_core_schedule=%s\n' "${BE_CORE_SCHEDULE}"
    printf 'baseline_oracle_lc_low_cores=%s\n' "${LOW_CORES}"
    printf 'baseline_oracle_lc_mid_cores=%s\n' "${MID_CORES}"
    printf 'baseline_oracle_lc_high_cores=%s\n' "${MID_CORES}"
    printf 'baseline_oracle_lc_peak_cores=%s\n' "${HIGH_CORES}"
    printf 'baseline_oracle_be_low_cores=%s\n' "${BE_LOW_CORES}"
    printf 'baseline_oracle_be_mid_cores=%s\n' "${BE_MID_CORES}"
    printf 'baseline_oracle_be_high_cores=%s\n' "${BE_MID_CORES}"
    printf 'baseline_oracle_be_peak_cores=%s\n' "${BE_HIGH_CORES}"
    printf 'hyperflux_lc_max_vcpus=%s\n' "${HF_LC_MAX_VCPUS}"
    printf 'hyperflux_be_max_vcpus=%s\n' "${HF_BE_MAX_VCPUS}"
    printf 'hyperflux_lc_guaranteed_cores=%s\n' "${HF_LC_GUARANTEED_CORES}"
    printf 'hyperflux_be_guaranteed_cores=%s\n' "${HF_BE_GUARANTEED_CORES}"
    printf 'hyperflux_allowed_cores=%s\n' "${DEFAULT_HF_ALLOWED_CORES}"
    printf 'hyperflux_control_core=%s\n' "${DEFAULT_HF_CONTROL_CORE}"
    printf 'hyperflux_dataplane_core=%s\n' "${DEFAULT_HF_DATAPLANE_CORE}"
    printf 'hyperflux_host_cores=%s\n' "${DEFAULT_DRIVER_CORES}"
    printf 'tpch_mode=%s\n' "${TPCH_MODE_VALUE}"
    printf 'tpch_sf=%s\n' "${TPCH_SF_VALUE}"
    printf 'tpch_dataset_dir=%s\n' "${TPCH_DATASET_DIR_VALUE}"
    printf 'scenario=%s\n' "${scenario_path}"
  } >"${case_root}/colocation.env"
  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run case=${case_name} rep=${rep}: wrote ${scenario_path}"
    return 0
  fi
  note "rep=${rep}/${REPETITIONS} case=${case_name}"
  local rc=0
  TPCH_SF="${TPCH_SF_VALUE}" \
  TPCH_DATASET_DIR="${TPCH_DATASET_DIR_VALUE}" \
  COLOCATION_SCENARIO_CONFIG="${scenario_path}" \
  COLOCATION_SCENARIO_NAME="${scenario_name}" \
  COLOCATION_RUN_MATRIX="${ACTUATION}:a" \
  COLOCATION_ALLOWED_CORES="${DEFAULT_HF_ALLOWED_CORES}" \
  COLOCATION_BOUNDED_CORES="${DEFAULT_HF_BOUNDED_CORES}" \
  COLOCATION_CONTROL_CORE="${DEFAULT_HF_CONTROL_CORE}" \
  COLOCATION_DATAPLANE_CORE="${DEFAULT_HF_DATAPLANE_CORE}" \
  COLOCATION_HOST_CORES="${DEFAULT_DRIVER_CORES}" \
  COLOCATION_SNAPSHOT_ROOT="${case_root}" \
  COLOCATION_SUMMARY_ROOT="${case_root}" \
  COLOCATION_TIMEOUT_SECONDS="${COLOCATION_TIMEOUT_SECONDS:-900}" \
    "${REPO_ROOT}/scripts/run-colocation-scenario.sh" "$(colocation_variant)" \
    > >(tee "${case_root}/stdout.log") \
    2> >(tee "${case_root}/stderr.log" >&2) || rc=$?
  return "${rc}"
}

run_paired_colocation_case() {
  local rep="$1"
  local case_name="$2"
  local vm_kind="$3"
  local actuator_mode="$4"
  local ch_net="${5:-vhost}"
  local rep_dir
  rep_dir="$(printf '%02d' "${rep}")"
  local case_root="${OUT_ROOT}/rep-${rep_dir}/${case_name}"
  [[ "${BE_APP}" == "x264" ]] || die "paired FC/CH colocated cases support --be x264 only"
  local barrier_dir="${case_root}/barrier"
  local lc_root="${case_root}/lc-memcached"
  local be_root="${case_root}/be-x264"
  local lc_ready="${barrier_dir}/lc.ready"
  local be_ready="${barrier_dir}/be.ready"
  local lc_start="${barrier_dir}/lc.start"
  local be_start="${barrier_dir}/be.start"
  local lc_started="${barrier_dir}/lc.started"
  local be_started="${barrier_dir}/be.started"
  local events_file="${case_root}/actuation-events.jsonl"
  local lc_cgroup_name="hyperflux-bursty-${case_name}-lc-rep${rep}-$$"
  local be_cgroup_name="hyperflux-bursty-${case_name}-be-rep${rep}-$$"
  mkdir -p "${barrier_dir}" "${lc_root}" "${be_root}"
  rm -f "${lc_ready}" "${be_ready}" "${lc_start}" "${be_start}" "${lc_started}" "${be_started}" "${events_file}"

  local lc_script be_script
  local -a lc_env be_env
  lc_env=(
    "MEMCACHED_SERVER=${MEMCACHED_SERVER}"
    "MEMCACHED_SERVER_MODEL=${MEMCACHED_SERVER_MODEL}"
    "TAP_NAME=${BURSTY_LC_TAP_NAME:-${vm_kind}lc$(id -u)}"
    "OUT_ROOT=${lc_root}"
    "RATE_PHASES=${RATE_PHASES}"
    "DURATION=${TOTAL_DURATION}"
    "RATE_RPS=${LOW_RATE}"
    "CONNECTIONS=${CONNECTIONS:-64}"
    "PIPELINE_WINDOW=${PIPELINE_WINDOW:-1}"
    "PROFILE=${PROFILE:-ycsb-b}"
    "KEYSPACE=${KEYSPACE:-100000}"
    "VALUE_BYTES=${VALUE_BYTES:-256}"
    "CACHE_MB=${CACHE_MB:-64}"
    "WARMUP_OPS=${WARMUP_OPS:-0}"
    "SEED=${SEED:-1}"
    "MAX_CONNECTIONS=${MAX_CONNECTIONS:-4096}"
    "THREADS=${HIGH_CORES}"
    "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))"
    "DRIVER_AFFINITY_CORES=${DEFAULT_LC_DRIVER_CORES}"
  )
  be_env=(
    "TAP_NAME=${BURSTY_BE_TAP_NAME:-${vm_kind}be$(id -u)}"
    "OUT_ROOT=${be_root}"
    "DURATION=${TOTAL_DURATION}"
    "CONNECTIONS=${X264_CONNECTIONS:-4}"
    "WIDTH=${X264_WIDTH:-352}"
    "HEIGHT=${X264_HEIGHT:-288}"
    "FRAMES=${X264_FRAMES:-8}"
    "QP=${X264_QP:-26}"
    "SEARCH_RANGE=${X264_SEARCH_RANGE:-16}"
    "SEED=${X264_SEED:-1}"
    "WORKERS=${BE_LOW_CORES}"
    "MAX_CONNECTIONS=${X264_MAX_CONNECTIONS:-4096}"
    "GUEST_SERVER_CPUS=0-$((BE_LOW_CORES - 1))"
    "DRIVER_AFFINITY_CORES=${DEFAULT_BE_DRIVER_CORES}"
  )

  case "${vm_kind}" in
    fc)
      lc_script="bench/fc-memcached/run.sh"
      be_script="bench/fc-x264/run.sh"
      lc_env+=(
        "BACKEND_LABEL=firecracker-cgroup-colocated"
        "FC_VCPUS=${BOOT_VCPUS}"
        "FC_CORES=${DEFAULT_VM_HOST_CORES}"
        "FC_READY_FILE=${lc_ready}"
        "FC_START_FILE=${lc_start}"
        "FC_STARTED_FILE=${lc_started}"
        "FC_START_POLL_SEC=0.001"
        "FC_REBUILD_ROOTFS=${FC_REBUILD_ROOTFS:-0}"
      )
      be_env+=(
        "BACKEND_LABEL=firecracker-cgroup-colocated"
        "FC_VCPUS=${BOOT_VCPUS}"
        "FC_CORES=${DEFAULT_VM_HOST_CORES}"
        "FC_READY_FILE=${be_ready}"
        "FC_START_FILE=${be_start}"
        "FC_STARTED_FILE=${be_started}"
        "FC_START_POLL_SEC=0.001"
        "FC_REBUILD_ROOTFS=${FC_REBUILD_ROOTFS:-0}"
      )
      ;;
    ch)
      lc_script="bench/ch-memcached/run.sh"
      be_script="bench/ch-x264/run.sh"
      lc_env+=(
        "BACKEND_LABEL=cloud-hypervisor-${actuator_mode}-colocated-${ch_net}"
        "CH_VCPUS=${BOOT_VCPUS}"
        "CH_MAX_VCPUS=${BOOT_VCPUS}"
        "CH_CORES=${DEFAULT_VM_HOST_CORES}"
        "CH_READY_FILE=${lc_ready}"
        "CH_START_FILE=${lc_start}"
        "CH_STARTED_FILE=${lc_started}"
        "CH_START_POLL_SEC=0.001"
        "CH_REBUILD_ROOTFS=${CH_REBUILD_ROOTFS:-0}"
      )
      be_env+=(
        "BACKEND_LABEL=cloud-hypervisor-${actuator_mode}-colocated-${ch_net}"
        "CH_VCPUS=${BOOT_VCPUS}"
        "CH_MAX_VCPUS=${BOOT_VCPUS}"
        "CH_CORES=${DEFAULT_VM_HOST_CORES}"
        "CH_READY_FILE=${be_ready}"
        "CH_START_FILE=${be_start}"
        "CH_STARTED_FILE=${be_started}"
        "CH_START_POLL_SEC=0.001"
        "CH_REBUILD_ROOTFS=${CH_REBUILD_ROOTFS:-0}"
      )
      local -a net_env
      case "${ch_net}" in
        vhost)
          net_env=(
            "CH_NET_MODE=vhost-user-net"
            "CH_NET_QUEUES=${CH_QUEUE_COUNT}"
            "CH_VHOST_BACKEND_CORES=${DEFAULT_SERVICE_CORES}"
          )
          ;;
        tap) net_env=("CH_NET_MODE=tap" "CH_NET_QUEUES=2") ;;
        *) die "unknown Cloud Hypervisor network ${ch_net}" ;;
      esac
      lc_env+=("${net_env[@]}")
      be_env+=("${net_env[@]}")
      if [[ "${actuator_mode}" == "hotplug" ]]; then
        lc_env+=("CH_ONLINE_HOTPLUG_CPUS=1")
        be_env+=("CH_ONLINE_HOTPLUG_CPUS=1")
      fi
      ;;
    *) die "unknown paired colocation VM kind ${vm_kind}" ;;
  esac

  write_env_file "${case_root}/lc.env" "${lc_env[@]}"
  write_env_file "${case_root}/be.env" "${be_env[@]}"
  {
    printf 'case=%s\n' "${case_name}"
    printf 'vm_kind=%s\n' "${vm_kind}"
    printf 'actuator_mode=%s\n' "${actuator_mode}"
    printf 'lc_core_schedule=%s\n' "${CORE_SCHEDULE}"
    printf 'be_core_schedule=%s\n' "${BE_CORE_SCHEDULE}"
    printf 'lc_result_dir=%s\n' "${lc_root}"
    printf 'be_result_dir=%s\n' "${be_root}"
  } >"${case_root}/colocation.env"

  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run case=${case_name} rep=${rep}: wrote ${case_root}/lc.env and be.env"
    return 0
  fi

  note "rep=${rep}/${REPETITIONS} case=${case_name} booting LC and BE"
  local lc_pid be_pid actuator_pid lc_rc be_rc act_rc
  env "${lc_env[@]}" "${REPO_ROOT}/${lc_script}" \
    > >(tee "${lc_root}/stdout.log") \
    2> >(tee "${lc_root}/stderr.log" >&2) &
  lc_pid=$!
  env "${be_env[@]}" "${REPO_ROOT}/${be_script}" \
    > >(tee "${be_root}/stdout.log") \
    2> >(tee "${be_root}/stderr.log" >&2) &
  be_pid=$!

  if ! wait_for_colocation_ready "${lc_pid}" "${be_pid}" "${lc_ready}" "${be_ready}" "${BURSTY_READY_TIMEOUT_SECONDS:-240}"; then
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
    wait "${lc_pid}" >/dev/null 2>&1 || true
    wait "${be_pid}" >/dev/null 2>&1 || true
    die "case=${case_name} did not reach both ready barriers"
  fi

  local -a act_cmd
  if [[ "${actuator_mode}" == "cgroup" ]]; then
    act_cmd=(
      "${SCRIPT_DIR}/scripts/actuate.py" paired-cgroup
      --events "${events_file}"
      --lc-ready-file "${lc_ready}"
      --lc-run-env "${lc_root}/run.env"
      --lc-start-file "${lc_start}"
      --lc-started-file "${lc_started}"
      --lc-schedule "${CORE_SCHEDULE}"
      --lc-cgroup-name "${lc_cgroup_name}"
      --be-ready-file "${be_ready}"
      --be-run-env "${be_root}/run.env"
      --be-start-file "${be_start}"
      --be-started-file "${be_started}"
      --be-schedule "${BE_CORE_SCHEDULE}"
      --be-cgroup-name "${be_cgroup_name}"
      --period-us "${CGROUP_PERIOD_US}"
      --hold-s "${TOTAL_DURATION}"
      --cleanup-mode reset
    )
    if [[ "${vm_kind}" == "fc" ]]; then
      act_cmd+=(--lc-pid-key firecracker_pid --be-pid-key firecracker_pid)
    else
      act_cmd+=(
        --lc-pid-key cloud_hypervisor_pid
        --be-pid-key cloud_hypervisor_pid
      )
    fi
  else
    act_cmd=(
      "${SCRIPT_DIR}/scripts/actuate.py" paired-hotplug
      --events "${events_file}"
      --lc-run-env "${lc_root}/run.env"
      --lc-start-file "${lc_start}"
      --lc-started-file "${lc_started}"
      --lc-schedule "${CORE_SCHEDULE}"
      --be-run-env "${be_root}/run.env"
      --be-start-file "${be_start}"
      --be-started-file "${be_started}"
      --be-schedule "${BE_CORE_SCHEDULE}"
    )
  fi

  note "case=${case_name} starting paired ${actuator_mode}: LC ${CORE_SCHEDULE}; BE ${BE_CORE_SCHEDULE}"
  "${act_cmd[@]}" >"${case_root}/actuator.stdout.log" 2>"${case_root}/actuator.stderr.log" &
  actuator_pid=$!
  act_rc=0
  wait "${actuator_pid}" || act_rc=$?
  if [[ "${act_rc}" -ne 0 ]]; then
    sed 's/^/[actuator] /' "${case_root}/actuator.stderr.log" >&2 || true
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
  fi
  lc_rc=0
  be_rc=0
  wait "${lc_pid}" || lc_rc=$?
  wait "${be_pid}" || be_rc=$?
  local cleanup_rc=0
  if [[ "${actuator_mode}" == "cgroup" ]]; then
    cleanup_cgroups_after_exit "${case_root}" cgroup-cleanup \
      "${lc_cgroup_name}" "${be_cgroup_name}" || cleanup_rc=$?
  fi
  {
    printf 'lc_exit_code=%s\n' "${lc_rc}"
    printf 'be_exit_code=%s\n' "${be_rc}"
    printf 'actuator_exit_code=%s\n' "${act_rc}"
    printf 'cleanup_exit_code=%s\n' "${cleanup_rc}"
  } >>"${case_root}/colocation.env"
  if [[ "${act_rc}" -ne 0 ]]; then
    return "${act_rc}"
  fi
  if [[ "${lc_rc}" -ne 0 ]]; then
    return "${lc_rc}"
  fi
  if [[ "${be_rc}" -ne 0 ]]; then
    return "${be_rc}"
  fi
  return "${cleanup_rc}"
}

run_barrier_case() {
  local rep="$1"
  local case_name="$2"
  local actuator_mode="$3"
  local script="$4"
  shift 4
  local rep_dir
  rep_dir="$(printf '%02d' "${rep}")"
  local case_root="${OUT_ROOT}/rep-${rep_dir}/${case_name}"
  mkdir -p "${case_root}"
  local ready_file="${case_root}/ready.env"
  local start_file="${case_root}/start.signal"
  local started_file="${case_root}/started.env"
  local events_file="${case_root}/actuation-events.jsonl"
  local cgroup_name="hyperflux-bursty-${case_name}-rep${rep}-$$"

  local -a env_args=("$@")
  env_args+=(
    "MEMCACHED_SERVER=${MEMCACHED_SERVER}"
    "MEMCACHED_SERVER_MODEL=${MEMCACHED_SERVER_MODEL}"
    "OUT_ROOT=${case_root}"
    "RATE_PHASES=${RATE_PHASES}"
    "DURATION=${TOTAL_DURATION}"
    "RATE_RPS=${LOW_RATE}"
    "CONNECTIONS=${CONNECTIONS:-64}"
    "PIPELINE_WINDOW=${PIPELINE_WINDOW:-1}"
    "PROFILE=${PROFILE:-ycsb-b}"
    "KEYSPACE=${KEYSPACE:-100000}"
    "VALUE_BYTES=${VALUE_BYTES:-256}"
    "CACHE_MB=${CACHE_MB:-64}"
    "WARMUP_OPS=${WARMUP_OPS:-0}"
    "SEED=${SEED:-1}"
    "MAX_CONNECTIONS=${MAX_CONNECTIONS:-4096}"
  )

  case "${script}" in
    bench/fc-memcached/run.sh)
      env_args+=(
        "FC_READY_FILE=${ready_file}"
        "FC_START_FILE=${start_file}"
        "FC_STARTED_FILE=${started_file}"
        "FC_START_POLL_SEC=0.001"
      )
      ;;
    bench/ch-memcached/run.sh)
      env_args+=(
        "CH_READY_FILE=${ready_file}"
        "CH_START_FILE=${start_file}"
        "CH_STARTED_FILE=${started_file}"
        "CH_START_POLL_SEC=0.001"
      )
      ;;
    *) die "internal barrier case does not know ready/start vars for ${script}" ;;
  esac

  local -a cmd=("${REPO_ROOT}/${script}")
  write_reproducer "${case_root}" "${env_args[@]}" -- "${cmd[@]}"

  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run case=${case_name} rep=${rep}: wrote ${case_root}/reproduce.sh"
    return 0
  fi

  note "rep=${rep}/${REPETITIONS} case=${case_name} booting delegated runner"
  local rc=0
  env "${env_args[@]}" "${cmd[@]}" \
    > >(tee "${case_root}/stdout.log") \
    2> >(tee "${case_root}/stderr.log" >&2) &
  local runner_pid=$!

  if ! wait_for_file "${ready_file}" "${BURSTY_READY_TIMEOUT_SECONDS:-180}"; then
    kill "${runner_pid}" >/dev/null 2>&1 || true
    wait "${runner_pid}" >/dev/null 2>&1 || true
    die "case=${case_name} did not write ready barrier ${ready_file}"
  fi

  local -a act_cmd=(
    "${SCRIPT_DIR}/scripts/actuate.py"
    "${actuator_mode}"
    --ready-file "${ready_file}"
    --run-env "${case_root}/run.env"
    --events "${events_file}"
    --start-file "${start_file}"
    --started-file "${started_file}"
    --schedule "${CORE_SCHEDULE}"
  )
  case "${actuator_mode}" in
    cgroup)
      act_cmd+=(
        --cgroup-name "${cgroup_name}"
        --period-us "${CGROUP_PERIOD_US}"
        --hold-s "${TOTAL_DURATION}"
        --cleanup-mode reset
      )
      if [[ "${case_name}" == fc-* ]]; then
        act_cmd+=(--pid-key firecracker_pid)
      else
        act_cmd+=(--pid-key cloud_hypervisor_pid)
      fi
      ;;
    hotplug)
      act_cmd+=(--api-socket-key cloud_hypervisor_api_socket)
      ;;
    *) die "unknown actuator mode ${actuator_mode}" ;;
  esac

  note "case=${case_name} starting ${actuator_mode} schedule ${CORE_SCHEDULE}"
  "${act_cmd[@]}" >"${case_root}/actuator.stdout.log" 2>"${case_root}/actuator.stderr.log" &
  local actuator_pid=$!

  wait "${runner_pid}" || rc=$?
  wait "${actuator_pid}" || {
    local act_rc=$?
    sed 's/^/[actuator] /' "${case_root}/actuator.stderr.log" >&2 || true
    if [[ "${rc}" -eq 0 ]]; then
      rc="${act_rc}"
    fi
  }
  if [[ "${actuator_mode}" == "cgroup" ]]; then
    cleanup_cgroups_after_exit "${case_root}" cgroup-cleanup "${cgroup_name}" || {
      local cleanup_rc=$?
      if [[ "${rc}" -eq 0 ]]; then
        rc="${cleanup_rc}"
      fi
    }
  fi
  return "${rc}"
}

run_case() {
  local rep="$1"
  local case_name="$2"
  local rc=0
  case "${case_name}" in
    hyperflux-colocated)
      run_hyperflux_colocation_case "${rep}" "${case_name}" || rc=$?
      ;;
    fc-cgroup-colocated)
      run_paired_colocation_case "${rep}" "${case_name}" fc cgroup || rc=$?
      ;;
    ch-cgroup-vhost-colocated)
      run_paired_colocation_case "${rep}" "${case_name}" ch cgroup || rc=$?
      ;;
    ch-hotplug-vhost-colocated)
      run_paired_colocation_case "${rep}" "${case_name}" ch hotplug || rc=$?
      ;;
    ch-cgroup-tap-colocated)
      run_paired_colocation_case "${rep}" "${case_name}" ch cgroup tap || rc=$?
      ;;
    ch-hotplug-tap-colocated)
      run_paired_colocation_case "${rep}" "${case_name}" ch hotplug tap || rc=$?
      ;;
    hyperflux-elastic)
      run_direct_case "${rep}" "${case_name}" bench/memcached-hyperflux/run.sh \
        "VM_MAX_CORES=${HIGH_CORES}" \
        "VM_GUARANTEED_CORES=${LOW_CORES}" \
        "VM_SPINNING_VCPUS=${BURSTY_HF_SPINNING_VCPUS:-0}" \
        "VM_ALLOWED_CORES=${DEFAULT_VM_HOST_CORES}" \
        "ACTUATION_BACKEND=${ACTUATION}" \
        "FLUXION_ALLOWED_CORES=${DEFAULT_HF_ALLOWED_CORES}" \
        "FLUXION_SERVICE_CORES=${DEFAULT_SERVICE_CORES}" \
        "FLUXION_CONTROL_CORE=${DEFAULT_HF_CONTROL_CORE}" \
        "FLUXION_DATAPLANE_CORE=${DEFAULT_HF_DATAPLANE_CORE}" \
        "HOST_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        || rc=$?
      ;;
    fc-cgroup)
      run_barrier_case "${rep}" "${case_name}" cgroup bench/fc-memcached/run.sh \
        "BACKEND_LABEL=firecracker-cgroup" \
        "FC_VCPUS=${BOOT_VCPUS}" \
        "THREADS=${HIGH_CORES}" \
        "FC_CORES=${DEFAULT_VM_HOST_CORES}" \
        "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))" \
        "DRIVER_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        "FC_REBUILD_ROOTFS=${FC_REBUILD_ROOTFS:-0}" \
        || rc=$?
      ;;
    ch-cgroup-vhost)
      run_barrier_case "${rep}" "${case_name}" cgroup bench/ch-memcached/run.sh \
        "BACKEND_LABEL=cloud-hypervisor-cgroup-vhost" \
        "CH_NET_MODE=vhost-user-net" \
        "CH_VCPUS=${BOOT_VCPUS}" \
        "THREADS=${HIGH_CORES}" \
        "CH_CORES=${DEFAULT_VM_HOST_CORES}" \
        "CH_VHOST_BACKEND_CORES=${DEFAULT_SERVICE_CORES}" \
        "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))" \
        "DRIVER_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        "CH_REBUILD_ROOTFS=${CH_REBUILD_ROOTFS:-0}" \
        "CH_NET_QUEUES=${CH_QUEUE_COUNT}" \
        || rc=$?
      ;;
    ch-hotplug-vhost)
      run_barrier_case "${rep}" "${case_name}" hotplug bench/ch-memcached/run.sh \
        "BACKEND_LABEL=cloud-hypervisor-hotplug-vhost" \
        "CH_NET_MODE=vhost-user-net" \
        "CH_VCPUS=${BOOT_VCPUS}" \
        "CH_MAX_VCPUS=${BOOT_VCPUS}" \
        "THREADS=${HIGH_CORES}" \
        "CH_CORES=${DEFAULT_VM_HOST_CORES}" \
        "CH_VHOST_BACKEND_CORES=${DEFAULT_SERVICE_CORES}" \
        "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))" \
        "DRIVER_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        "CH_REBUILD_ROOTFS=${CH_REBUILD_ROOTFS:-0}" \
        "CH_ONLINE_HOTPLUG_CPUS=1" \
        "CH_NET_QUEUES=${CH_QUEUE_COUNT}" \
        || rc=$?
      ;;
    fc-static8)
      run_direct_case "${rep}" "${case_name}" bench/fc-memcached/run.sh \
        "BACKEND_LABEL=firecracker-static8" \
        "FC_VCPUS=${BOOT_VCPUS}" \
        "THREADS=${HIGH_CORES}" \
        "FC_CORES=${DEFAULT_VM_HOST_CORES}" \
        "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))" \
        "DRIVER_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        "FC_REBUILD_ROOTFS=${FC_REBUILD_ROOTFS:-0}" \
        || rc=$?
      ;;
    ch-static8-vhost)
      run_direct_case "${rep}" "${case_name}" bench/ch-memcached/run.sh \
        "BACKEND_LABEL=cloud-hypervisor-static8-vhost" \
        "CH_NET_MODE=vhost-user-net" \
        "CH_VCPUS=${BOOT_VCPUS}" \
        "THREADS=${HIGH_CORES}" \
        "CH_CORES=${DEFAULT_VM_HOST_CORES}" \
        "CH_VHOST_BACKEND_CORES=${DEFAULT_SERVICE_CORES}" \
        "GUEST_MEMCACHED_CPUS=0-$((HIGH_CORES - 1))" \
        "DRIVER_AFFINITY_CORES=${DEFAULT_DRIVER_CORES}" \
        "CH_REBUILD_ROOTFS=${CH_REBUILD_ROOTFS:-0}" \
        "CH_NET_QUEUES=${CH_QUEUE_COUNT}" \
        || rc=$?
      ;;
    *) die "unknown case ${case_name}" ;;
  esac

  if [[ "${rc}" -ne 0 ]]; then
    if [[ "${STRICT}" == "1" ]]; then
      die "case=${case_name} rep=${rep} failed with exit code ${rc}"
    fi
    note "case=${case_name} rep=${rep} exited ${rc}; continuing because --strict is not set"
  fi
}

if [[ "${EXTRACT_ONLY}" == "0" || ! -f "${OUT_ROOT}/phase-plan.json" ]]; then
  write_phase_plan
fi
if [[ "${EXTRACT_ONLY}" == "0" || ! -f "${OUT_ROOT}/run.env" ]]; then
  write_manifest
fi
if [[ "${EXTRACT_ONLY}" == "0" || ! -f "${OUT_ROOT}/FAIRNESS.md" ]]; then
  write_fairness_notes
fi
ensure_tpch_dataset

if [[ "${EXTRACT_ONLY}" == "0" ]]; then
  for rep in $(seq 1 "${REPETITIONS}"); do
    while IFS= read -r case_name; do
      run_case "${rep}" "${case_name}"
    done < <(selected_cases)
  done
fi

if [[ "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  note "deriving time series"
  "${SCRIPT_DIR}/derive.py" \
    --root "${OUT_ROOT}" \
    --bucket-ms "${BUCKET_MS}" \
    --out "${OUT_ROOT}/timeseries.csv" \
    --phase-out "${OUT_ROOT}/phase-summary.csv" \
    --summary-out "${OUT_ROOT}/summary.csv"
fi

if [[ "${SKIP_PLOT}" == "0" && "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  PLOT_PYTHON="${PLOT_PYTHON:-python3}"
  if ! "${PLOT_PYTHON}" -c "import matplotlib" 2>/dev/null; then
    note "skipping plots: ${PLOT_PYTHON} cannot import matplotlib (set PLOT_PYTHON to one that can)"
  else
    note "plotting p99 time series"
    "${PLOT_PYTHON}" "${SCRIPT_DIR}/plot.py" \
      --timeseries "${OUT_ROOT}/timeseries.csv" \
      --phase-plan "${OUT_ROOT}/phase-plan.json" \
      --out-dir "${OUT_ROOT}/figures"
  fi
fi

note "result root: ${OUT_ROOT}"
