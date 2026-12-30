#!/usr/bin/env bash
# Comparison matrix for Memcached LC and x264 BE across runtimes.

set -euo pipefail

# Campaign scheduling delegates each immutable attempt back to this harness.
if [[ "${1:-}" == "--campaign" ]]; then
  shift
  exec python3 "$(dirname "${BASH_SOURCE[0]}")/../common/repetitions.py" multi-runtime "$@"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../../bench/lib/cpu-affinity.sh
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"
LOG_PREFIX="[multi-runtime]"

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
  eval/multi-runtime/run.sh [options]

Runs the Memcached LC + x264 BE multi-runtime matrix:
  fc-alone
  ch-alone-tap
  ch-alone-vhost-user-net
  hyperflux-alone-nospin
  hyperflux-alone-spin8
  fc-static
  ch-static-tap
  ch-static-vhost-user-net
  hyperflux-colocated
and the Firecracker and Cloud Hypervisor cases again with -ours at the end. They
run the memcached server of the HyperFlux guest instead of stock memcached.

Options:
  --campaign ...          Independent five-run campaign; use --campaign --help
  --case NAME              Case to run, or all [default: all]
  --out-root DIR           Result root [default: eval/multi-runtime/results/<timestamp>]
  --rates LIST             Memcached offered load sweep [default: 5000..55000 step 10000]
  --repetitions N          Repetitions per case [default: 1]
  --prime SEC              Clean-window prime duration [default: 10]
  --prime-rate QPS         Clean-window prime LC rate [default: 10000]
  --drain SEC              Clean-window drain duration [default: 10]
  --measure SEC            Clean-window measured duration [default: 30]
  --cooldown SEC           Clean-window cooldown duration [default: 10]
  --actuation MODE         HyperFlux actuation: kflux|affinity [default: kflux]
  --strict                 Stop each sweep at the first failed rate
  --dry-run                Generate delegated manifests/scenarios without running workloads
  --extract-only           Only regenerate metrics and plots from --out-root
  --skip-extract           Do not run derive.py after sweeps
  --skip-plot              Do not run plot.py after extraction
  --help                   Show this help
EOF
}

ALL_CASES=(
  fc-alone
  ch-alone-tap
  ch-alone-vhost-user-net
  hyperflux-alone-nospin
  hyperflux-alone-spin8
  fc-static
  ch-static-tap
  ch-static-vhost-user-net
  hyperflux-colocated
  fc-alone-ours
  ch-alone-tap-ours
  ch-alone-vhost-user-net-ours
  fc-static-ours
  ch-static-tap-ours
  ch-static-vhost-user-net-ours
)

CASE="all"
OUT_ROOT=""
RATES="5000 15000 25000 35000 45000 55000"
REPETITIONS="1"
PRIME_S="10"
PRIME_RATE_QPS="10000"
DRAIN_S="10"
MEASURE_S="30"
COOLDOWN_S="10"
ACTUATION="kflux"
STRICT=0
DRY_RUN=0
EXTRACT_ONLY=0
SKIP_EXTRACT=0
SKIP_PLOT=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --case) CASE="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --rates) RATES="${2:-}"; shift 2 ;;
    --repetitions) REPETITIONS="${2:-}"; shift 2 ;;
    --prime) PRIME_S="${2:-}"; shift 2 ;;
    --prime-rate) PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --drain) DRAIN_S="${2:-}"; shift 2 ;;
    --measure) MEASURE_S="${2:-}"; shift 2 ;;
    --cooldown) COOLDOWN_S="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --strict) STRICT=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --extract-only) EXTRACT_ONLY=1; shift ;;
    --skip-extract) SKIP_EXTRACT=1; shift ;;
    --skip-plot) SKIP_PLOT=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

case "${ACTUATION}" in
  kflux|affinity) ;;
  *) die "--actuation must be kflux or affinity" ;;
esac
[[ "${REPETITIONS}" =~ ^[1-9][0-9]*$ ]] || die "--repetitions must be a positive integer"
for rate in ${RATES}; do
  [[ "${rate}" =~ ^[1-9][0-9]*$ ]] || die "rate must be a positive integer, got '${rate}'"
done

DEFAULT_VM_HOST_CORES="${MULTI_RUNTIME_VM_HOST_CORES:-3-10}"
DEFAULT_SERVICE_CORES="${MULTI_RUNTIME_SERVICE_CORES:-0,1,2}"
DEFAULT_HF_ALLOWED_CORES="${MULTI_RUNTIME_HF_ALLOWED_CORES:-0,1,3,4,5,6,7,8,9,10}"
DEFAULT_HF_BOUNDED_CORES="${MULTI_RUNTIME_HF_BOUNDED_CORES:-10}"
DEFAULT_HF_CONTROL_CORE="${MULTI_RUNTIME_HF_CONTROL_CORE:-0}"
DEFAULT_HF_DATAPLANE_CORE="${MULTI_RUNTIME_HF_DATAPLANE_CORE:-1}"
DEFAULT_DRIVER_CORES="${MULTI_RUNTIME_DRIVER_CORES:-$(bench_client_cpus_outside MULTI_RUNTIME_DRIVER_CORES 0-10)}"
DEFAULT_CH_NET_QUEUES="${MULTI_RUNTIME_CH_NET_QUEUES:-16}"
DEFAULT_CH_NET_QUEUE_SIZE="${MULTI_RUNTIME_CH_NET_QUEUE_SIZE:-1024}"

contains_case() {
  local needle="$1"
  local item
  for item in "${ALL_CASES[@]}"; do
    [[ "${item}" == "${needle}" ]] && return 0
  done
  return 1
}

selected_cases() {
  if [[ "${CASE}" == "all" ]]; then
    printf '%s\n' "${ALL_CASES[@]}"
    return
  fi
  contains_case "${CASE}" || die "--case must be all or one of: ${ALL_CASES[*]}"
  printf '%s\n' "${CASE}"
}

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
mkdir -p "${OUT_ROOT}"

write_manifest() {
  cat >"${OUT_ROOT}/run.env" <<EOF
suite=multi-runtime
workload=memcached+x264
lc_app=memcached
be_app=x264
case=${CASE}
cases=$(selected_cases | paste -sd' ' -)
out_root=${OUT_ROOT}
rates=${RATES}
repetitions=${REPETITIONS}
phase_model=clean_window
prime_s=${PRIME_S}
prime_rate_qps=${PRIME_RATE_QPS}
drain_s=${DRAIN_S}
measure_s=${MEASURE_S}
cooldown_s=${COOLDOWN_S}
actuation=${ACTUATION}
strict=${STRICT}
dry_run=${DRY_RUN}
extract_only=${EXTRACT_ONLY}
fc_alone_vcpus=${MINI_FC_ALONE_VCPUS:-8}
fc_alone_vcpu_cores=${MINI_FC_ALONE_VCPU_CORES:-${MINI_FC_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}}
fc_alone_service_cores=${MINI_FC_ALONE_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}
fc_alone_driver_cores=${MINI_FC_ALONE_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}
ch_alone_vcpus=${MINI_CH_ALONE_VCPUS:-8}
ch_alone_vcpu_cores=${MINI_CH_ALONE_VCPU_CORES:-${MINI_CH_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}}
ch_alone_service_cores=${MINI_CH_ALONE_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}
ch_alone_driver_cores=${MINI_CH_ALONE_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}
ch_alone_net_queues=${CH_NET_QUEUES:-${DEFAULT_CH_NET_QUEUES}}
ch_alone_net_queue_size=${CH_NET_QUEUE_SIZE:-${DEFAULT_CH_NET_QUEUE_SIZE}}
fc_static_vcpus=${MINI_FC_STATIC_VCPUS:-8}
fc_static_vcpu_cores=${MINI_FC_STATIC_VCPU_CORES:-${MINI_FC_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}}
fc_static_service_cores=${MINI_FC_STATIC_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}
fc_static_driver_cores=${MINI_FC_STATIC_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}
ch_static_vcpus=${MINI_CH_STATIC_VCPUS:-8}
ch_static_vcpu_cores=${MINI_CH_STATIC_VCPU_CORES:-${MINI_CH_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}}
ch_static_service_cores=${MINI_CH_STATIC_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}
ch_static_driver_cores=${MINI_CH_STATIC_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}
ch_static_net_queues=${CH_NET_QUEUES:-${DEFAULT_CH_NET_QUEUES}}
ch_static_net_queue_size=${CH_NET_QUEUE_SIZE:-${DEFAULT_CH_NET_QUEUE_SIZE}}
host_driver_cores=${DEFAULT_DRIVER_CORES}
service_cores=${DEFAULT_SERVICE_CORES}
hyperflux_alone_lc_max_cores=8
hyperflux_alone_lc_guaranteed_cores=8
hyperflux_alone_spin_cases=nospin:0 spin8:8
hyperflux_colocated_lc_max_cores=8
hyperflux_colocated_lc_guaranteed_cores=4
hyperflux_colocated_lc_spinning_vcpus=0
hyperflux_colocated_be_max_cores=8
hyperflux_colocated_be_guaranteed_cores=0
hyperflux_colocated_be_spinning_vcpus=0
hyperflux_allowed_cores=${COLOCATION_ALLOWED_CORES:-${DEFAULT_HF_ALLOWED_CORES}}
hyperflux_bounded_cores=${COLOCATION_BOUNDED_CORES:-${DEFAULT_HF_BOUNDED_CORES}}
hyperflux_control_core=${COLOCATION_CONTROL_CORE:-${DEFAULT_HF_CONTROL_CORE}}
hyperflux_dataplane_core=${COLOCATION_DATAPLANE_CORE:-${DEFAULT_HF_DATAPLANE_CORE}}
memcached_ours_model=${MEMCACHED_SERVER_MODEL:-thread}
memcached_connections=${CONNECTIONS:-64}
memcached_pipeline_window=${PIPELINE_WINDOW:-1}
memcached_profile=${PROFILE:-ycsb-b}
memcached_keyspace=${KEYSPACE:-100000}
memcached_value_bytes=${VALUE_BYTES:-256}
memcached_cache_mb=${CACHE_MB:-64}
memcached_seed=${SEED:-1}
memcached_max_connections=${MAX_CONNECTIONS:-4096}
x264_connections=${X264_CONNECTIONS:-4}
x264_width=${X264_WIDTH:-352}
x264_height=${X264_HEIGHT:-288}
x264_frames=${X264_FRAMES:-8}
x264_qp=${X264_QP:-26}
x264_search_range=${X264_SEARCH_RANGE:-16}
x264_seed=${X264_SEED:-1}
EOF
}

case_args() {
  local case_name="${1%-ours}"
  case "${case_name}" in
    fc-alone)
      printf '%s\n' --mode fc-alone
      ;;
    ch-alone-tap)
      printf '%s\n' --mode ch-alone --ch-net-mode tap
      ;;
    ch-alone-vhost-user-net)
      printf '%s\n' --mode ch-alone --ch-net-mode vhost-user-net
      ;;
    hyperflux-alone-nospin)
      printf '%s\n' --mode hyperflux-alone --hf-lc-max-cores 8 --hf-lc-guaranteed-cores 8 --hf-lc-spinning-vcpus 0
      ;;
    hyperflux-alone-spin8)
      printf '%s\n' --mode hyperflux-alone --hf-lc-max-cores 8 --hf-lc-guaranteed-cores 8 --hf-lc-spinning-vcpus 8
      ;;
    fc-static)
      printf '%s\n' --mode fc-static
      ;;
    ch-static-tap)
      printf '%s\n' --mode ch-static --ch-net-mode tap
      ;;
    ch-static-vhost-user-net)
      printf '%s\n' --mode ch-static --ch-net-mode vhost-user-net
      ;;
    hyperflux-colocated)
      printf '%s\n' --mode hyperflux --hf-lc-max-cores 8 --hf-lc-guaranteed-cores 4 --hf-lc-spinning-vcpus 0 --hf-be-max-cores 8 --hf-be-guaranteed-cores 0 --hf-be-spinning-vcpus 0
      ;;
    *) die "unknown case ${case_name}" ;;
  esac
}

run_case() {
  local rep="$1"
  local case_name="$2"
  local rep_root
  rep_root="${OUT_ROOT}/rep-$(printf '%02d' "${rep}")"
  local case_root="${rep_root}/${case_name}"
  local -a specific_args=()
  mapfile -t specific_args < <(case_args "${case_name}")

  local memcached_server="stock" memcached_server_model="thread"
  if [[ "${case_name}" == *-ours ]]; then
    memcached_server="ours"
    memcached_server_model="${MEMCACHED_SERVER_MODEL:-thread}"
  fi

  mkdir -p "${case_root}"
  note "rep=${rep}/${REPETITIONS} case=${case_name} rates=${RATES}"

  local -a args=(
    "${specific_args[@]}"
    --lc memcached
    --be x264
    --be-phase burst
    --rates "${RATES}"
    --clean-window
    --prime "${PRIME_S}"
    --prime-rate "${PRIME_RATE_QPS}"
    --drain "${DRAIN_S}"
    --measure "${MEASURE_S}"
    --cooldown "${COOLDOWN_S}"
    --actuation "${ACTUATION}"
    --out-root "${case_root}"
  )
  if [[ "${DRY_RUN}" == "1" ]]; then
    args+=(--dry-run)
  fi

  local rc=0
  # Each *_VCPU_CORES default repeats the default of its *_CORES.
  # shellcheck disable=SC2097,SC2098
  MINI_SWEEP_STRICT="${STRICT}" \
  MEMCACHED_SERVER="${memcached_server}" \
  MEMCACHED_SERVER_MODEL="${memcached_server_model}" \
  FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-0}" \
  CH_REBUILD_ROOTFS="${CH_REBUILD_ROOTFS:-0}" \
  MINI_FC_ALONE_VCPUS="${MINI_FC_ALONE_VCPUS:-8}" \
  MINI_FC_ALONE_CORES="${MINI_FC_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}" \
  MINI_FC_ALONE_VCPU_CORES="${MINI_FC_ALONE_VCPU_CORES:-${MINI_FC_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}}" \
  MINI_FC_ALONE_SERVICE_CORES="${MINI_FC_ALONE_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}" \
  MINI_FC_ALONE_DRIVER_CORES="${MINI_FC_ALONE_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}" \
  MINI_CH_ALONE_VCPUS="${MINI_CH_ALONE_VCPUS:-8}" \
  MINI_CH_ALONE_CORES="${MINI_CH_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}" \
  MINI_CH_ALONE_VCPU_CORES="${MINI_CH_ALONE_VCPU_CORES:-${MINI_CH_ALONE_CORES:-${DEFAULT_VM_HOST_CORES}}}" \
  MINI_CH_ALONE_SERVICE_CORES="${MINI_CH_ALONE_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}" \
  MINI_CH_ALONE_DRIVER_CORES="${MINI_CH_ALONE_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}" \
  MINI_FC_STATIC_VCPUS="${MINI_FC_STATIC_VCPUS:-8}" \
  MINI_FC_STATIC_CORES="${MINI_FC_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}" \
  MINI_FC_STATIC_VCPU_CORES="${MINI_FC_STATIC_VCPU_CORES:-${MINI_FC_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}}" \
  MINI_FC_STATIC_SERVICE_CORES="${MINI_FC_STATIC_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}" \
  MINI_FC_STATIC_DRIVER_CORES="${MINI_FC_STATIC_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}" \
  MINI_CH_STATIC_VCPUS="${MINI_CH_STATIC_VCPUS:-8}" \
  MINI_CH_STATIC_CORES="${MINI_CH_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}" \
  MINI_CH_STATIC_VCPU_CORES="${MINI_CH_STATIC_VCPU_CORES:-${MINI_CH_STATIC_CORES:-${DEFAULT_VM_HOST_CORES}}}" \
  MINI_CH_STATIC_SERVICE_CORES="${MINI_CH_STATIC_SERVICE_CORES:-${DEFAULT_SERVICE_CORES}}" \
  MINI_CH_STATIC_DRIVER_CORES="${MINI_CH_STATIC_DRIVER_CORES:-${DEFAULT_DRIVER_CORES}}" \
  CH_NET_QUEUES="${CH_NET_QUEUES:-${DEFAULT_CH_NET_QUEUES}}" \
  CH_NET_QUEUE_SIZE="${CH_NET_QUEUE_SIZE:-${DEFAULT_CH_NET_QUEUE_SIZE}}" \
  COLOCATION_ALLOWED_CORES="${COLOCATION_ALLOWED_CORES:-${DEFAULT_HF_ALLOWED_CORES}}" \
  COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-${DEFAULT_HF_BOUNDED_CORES}}" \
  COLOCATION_CONTROL_CORE="${COLOCATION_CONTROL_CORE:-${DEFAULT_HF_CONTROL_CORE}}" \
  COLOCATION_DATAPLANE_CORE="${COLOCATION_DATAPLANE_CORE:-${DEFAULT_HF_DATAPLANE_CORE}}" \
  COLOCATION_HOST_CORES="${COLOCATION_HOST_CORES:-${DEFAULT_DRIVER_CORES}}" \
  CONNECTIONS="${CONNECTIONS:-64}" \
  PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}" \
  PROFILE="${PROFILE:-ycsb-b}" \
  KEYSPACE="${KEYSPACE:-100000}" \
  VALUE_BYTES="${VALUE_BYTES:-256}" \
  CACHE_MB="${CACHE_MB:-64}" \
  WARMUP_OPS="${WARMUP_OPS:-0}" \
  SEED="${SEED:-1}" \
  MAX_CONNECTIONS="${MAX_CONNECTIONS:-4096}" \
  X264_CONNECTIONS="${X264_CONNECTIONS:-4}" \
  X264_WIDTH="${X264_WIDTH:-352}" \
  X264_HEIGHT="${X264_HEIGHT:-288}" \
  X264_FRAMES="${X264_FRAMES:-8}" \
  X264_QP="${X264_QP:-26}" \
  X264_SEARCH_RANGE="${X264_SEARCH_RANGE:-16}" \
  X264_SEED="${X264_SEED:-1}" \
  X264_MAX_CONNECTIONS="${X264_MAX_CONNECTIONS:-4096}" \
    "${REPO_ROOT}/bench/mini-colocation/sweep-load.sh" "${args[@]}" \
    > >(tee "${case_root}/stdout.log") \
    2> >(tee "${case_root}/stderr.log" >&2) || rc=$?

  if [[ "${rc}" -ne 0 ]]; then
    if [[ "${STRICT}" == "1" ]]; then
      die "case ${case_name} rep=${rep} failed with exit code ${rc}"
    fi
    note "case=${case_name} rep=${rep} exited ${rc}; continuing because --strict is not set"
  fi
}

write_manifest

if [[ "${EXTRACT_ONLY}" == "0" ]]; then
  for rep in $(seq 1 "${REPETITIONS}"); do
    while IFS= read -r case_name; do
      run_case "${rep}" "${case_name}"
    done < <(selected_cases)
  done
fi

if [[ "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  note "deriving metrics"
  "${SCRIPT_DIR}/derive.py" \
    --root "${OUT_ROOT}" \
    --out "${OUT_ROOT}/metrics.csv" \
    --median-out "${OUT_ROOT}/metrics-median.csv" \
    --rates "${RATES}"
fi

if [[ "${SKIP_PLOT}" == "0" && "${SKIP_EXTRACT}" == "0" && "${DRY_RUN}" == "0" ]]; then
  PLOT_PYTHON="${PLOT_PYTHON:-python3}"
  if ! "${PLOT_PYTHON}" -c "import matplotlib, pandas" 2>/dev/null; then
    note "skipping plots: ${PLOT_PYTHON} cannot import matplotlib, pandas (set PLOT_PYTHON to one that can)"
  else
    note "plotting latency trends"
    "${PLOT_PYTHON}" "${SCRIPT_DIR}/plot.py" \
      --csv "${OUT_ROOT}/metrics-median.csv" \
      --out-dir "${OUT_ROOT}/figures" \
      --include-partial
  fi
fi

note "result root: ${OUT_ROOT}"
