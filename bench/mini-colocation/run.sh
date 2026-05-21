#!/usr/bin/env bash
# One-LC/one-BE mini-colocation benchmark dispatcher.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[mini-colocation]"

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
  bench/mini-colocation/run.sh --mode fc-alone|fc-static|hyperflux --lc APP [--be APP] [options]

Apps:
  LC: memcached, webserver; tpch/tcph recognized but blocked until open-loop LC adapter lands
  BE: tpch (tcph alias accepted)

Options:
  --rate QPS             Open-loop LC offered load for fc-alone [default: app-specific]
  --rate-low QPS         HyperFlux low-phase open-loop LC load [default: 5000]
  --rate-high QPS        HyperFlux burst open-loop LC load [default: app-specific]
  --duration SEC         Total duration [default: 30]
  --pre SEC              HyperFlux pre-burst duration [default: duration/3]
  --burst SEC            HyperFlux burst duration [default: duration/3]
  --post SEC             HyperFlux post-burst duration [default: remainder]
  --actuation MODE       HyperFlux actuation, kflux|affinity [default: kflux]
  --out-root DIR         Output root [default: results/mini-colocation/<timestamp>]
  --dry-run              Generate manifests/scenarios but do not run workloads
  --help                 Show this help

Firecracker defaults:
  fc-alone uses 8 LC vCPUs on MINI_FC_ALONE_CORES or 0-7.
  fc-static is scaffolded but currently blocked for be=tpch because this repo
  does not yet have a Firecracker/Linux TPC-H BE runner.

HyperFlux defaults:
  LC guaranteed=4, BE guaranteed=0, both max=8, spinning_vcpus=0.
  LC workloads are open-loop; BE TPC-H uses the closed-loop continuous donor.
  COLOCATION_BOUNDED_CORES defaults to 11 so Fluxion has 8 VM cores after its
  three service reservations.
EOF
}

canonical_app() {
  case "$1" in
    memcached) printf '%s\n' memcached ;;
    webserver) printf '%s\n' webserver ;;
    tpch|tcph) printf '%s\n' tpch ;;
    *) die "unsupported app '$1' (expected memcached, webserver, tpch/tcph)" ;;
  esac
}

MODE=""
LC_APP=""
BE_APP="tpch"
RATE_RPS=""
RATE_LOW_QPS="5000"
RATE_HIGH_QPS=""
DURATION="30"
PRE_S=""
BURST_S=""
POST_S=""
ACTUATION="kflux"
OUT_ROOT=""
DRY_RUN=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --mode)
      MODE="${2:-}"; shift 2 ;;
    --lc)
      LC_APP="$(canonical_app "${2:-}")"; shift 2 ;;
    --be)
      BE_APP="$(canonical_app "${2:-}")"; shift 2 ;;
    --rate)
      RATE_RPS="${2:-}"; shift 2 ;;
    --rate-low)
      RATE_LOW_QPS="${2:-}"; shift 2 ;;
    --rate-high)
      RATE_HIGH_QPS="${2:-}"; shift 2 ;;
    --duration)
      DURATION="${2:-}"; shift 2 ;;
    --pre)
      PRE_S="${2:-}"; shift 2 ;;
    --burst)
      BURST_S="${2:-}"; shift 2 ;;
    --post)
      POST_S="${2:-}"; shift 2 ;;
    --actuation)
      ACTUATION="${2:-}"; shift 2 ;;
    --out-root)
      OUT_ROOT="${2:-}"; shift 2 ;;
    --dry-run)
      DRY_RUN=1; shift ;;
    --help|-h)
      usage; exit 0 ;;
    *)
      die "unknown argument '$1' (use --help)" ;;
  esac
done

[[ -n "${MODE}" ]] || die "--mode is required"
[[ -n "${LC_APP}" ]] || die "--lc is required"
[[ "${BE_APP}" == "tpch" ]] || die "only --be tpch is supported today"
case "${MODE}" in
  fc-alone|fc-static|hyperflux) ;;
  *) die "--mode must be fc-alone, fc-static, or hyperflux" ;;
esac
case "${ACTUATION}" in
  affinity|kflux) ;;
  *) die "--actuation must be affinity or kflux" ;;
esac
[[ "${DURATION}" =~ ^[1-9][0-9]*$ ]] || die "--duration must be a positive integer"

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation/${STAMP}}"
mkdir -p "${OUT_ROOT}"

default_rate_for_lc() {
  case "$1" in
    memcached) printf '%s\n' 32000 ;;
    webserver) printf '%s\n' 32000 ;;
    tpch) printf '%s\n' 1 ;;
  esac
}

RATE_RPS="${RATE_RPS:-$(default_rate_for_lc "${LC_APP}")}"
RATE_HIGH_QPS="${RATE_HIGH_QPS:-${RATE_RPS}}"

write_manifest() {
  local path="$1"
  {
    printf 'mode=%s\n' "${MODE}"
    printf 'lc_app=%s\n' "${LC_APP}"
    printf 'be_app=%s\n' "${BE_APP}"
    printf 'rate_rps=%s\n' "${RATE_RPS}"
    printf 'rate_low_qps=%s\n' "${RATE_LOW_QPS}"
    printf 'rate_high_qps=%s\n' "${RATE_HIGH_QPS}"
    printf 'duration_s=%s\n' "${DURATION}"
    printf 'actuation=%s\n' "${ACTUATION}"
    printf 'out_root=%s\n' "${OUT_ROOT}"
  } >"${path}"
}

run_fc_alone() {
  case "${LC_APP}" in
    memcached)
      local run_dir="${OUT_ROOT}/fc-alone-memcached"
      note "running Firecracker-alone memcached LC: 8 vCPUs, rate=${RATE_RPS}, out=${run_dir}"
      OUT_ROOT="${run_dir}" \
      FC_VCPUS="${MINI_FC_ALONE_VCPUS:-8}" \
      FC_CORES="${MINI_FC_ALONE_CORES:-0-7}" \
      FC_VCPU_CORES="${MINI_FC_ALONE_VCPU_CORES:-${MINI_FC_ALONE_CORES:-0-7}}" \
      FC_SERVICE_CORES="${MINI_FC_ALONE_SERVICE_CORES:-}" \
      RATE_RPS="${RATE_RPS}" \
      DURATION="${DURATION}" \
      CONNECTIONS="${CONNECTIONS:-16}" \
      PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}" \
      PROFILE="${PROFILE:-ycsb-b}" \
      "${REPO_ROOT}/bench/fc-memcached/run.sh"
      ;;
    webserver)
      local run_dir="${OUT_ROOT}/fc-alone-webserver"
      note "running Firecracker-alone webserver LC: 8 vCPUs, rate=${RATE_RPS}, out=${run_dir}"
      OUT_ROOT="${run_dir}" \
      FC_VCPUS="${MINI_FC_ALONE_VCPUS:-8}" \
      FC_CORES="${MINI_FC_ALONE_CORES:-0-7}" \
      FC_VCPU_CORES="${MINI_FC_ALONE_VCPU_CORES:-${MINI_FC_ALONE_CORES:-0-7}}" \
      FC_SERVICE_CORES="${MINI_FC_ALONE_SERVICE_CORES:-}" \
      RATE_RPS="${RATE_RPS}" \
      DURATION="${DURATION}" \
      CONNECTIONS="${CONNECTIONS:-64}" \
      THREADS="${THREADS:-4}" \
      "${REPO_ROOT}/bench/fc-webserver/run.sh"
      ;;
    tpch)
      die "Firecracker-alone tpch LC is not runnable yet: a Linux TPC-H runner such as bench/fc-tpch is missing"
      ;;
  esac
}

run_fc_static() {
  if [[ "${BE_APP}" == "tpch" ]]; then
    die "fc-static with BE=tpch is scaffolded but not runnable yet: this repo has no Firecracker/Linux TPC-H BE runner. Add bench/fc-tpch/run.sh and wire it here."
  fi
}

phase_split() {
  if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" ]]; then
    [[ -n "${PRE_S}" && -n "${BURST_S}" && -n "${POST_S}" ]] \
      || die "--pre, --burst, and --post must be supplied together"
    local total=$((PRE_S + BURST_S + POST_S))
    [[ "${total}" -eq "${DURATION}" ]] || die "--pre + --burst + --post must equal --duration"
    return
  fi
  PRE_S=$((DURATION / 3))
  BURST_S=$((DURATION / 3))
  POST_S=$((DURATION - PRE_S - BURST_S))
  [[ "${PRE_S}" -gt 0 && "${BURST_S}" -gt 0 && "${POST_S}" -gt 0 ]] \
    || die "--duration must be at least 3 seconds for default HyperFlux phase split"
}

scenario_lc_json() {
  case "${LC_APP}" in
    memcached)
      cat <<EOF
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": 8,
      "memory_mb": 256,
      "guaranteed_cores": 4,
      "spinning_vcpus": 0,
      "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux",
      "attached_dirs": [{ "label": "config", "host_path": "configs/memcached/default" }],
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
        "shape": "step_function",
        "rate_low_qps": ${RATE_LOW_QPS},
        "rate_high_qps": ${RATE_HIGH_QPS},
        "t_low_pre_s": ${PRE_S},
        "t_burst_s": ${BURST_S},
        "t_low_post_s": ${POST_S},
        "t_tail_s": 0,
        "seed": ${SEED:-1}
      }
    }
EOF
      ;;
    webserver)
      cat <<EOF
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": 8,
      "memory_mb": 256,
      "guaranteed_cores": 4,
      "spinning_vcpus": 0,
      "guest_elf": "hyperflux/apps/webserver/target/x86_64-unknown-none/release/webserver_hyperflux",
      "attached_dirs": [{ "label": "config", "host_path": "configs/webserver/default" }],
      "workload": "webserver_lc",
      "endpoint": "compute",
      "compute_iters": ${COMPUTE_ITERS:-32000},
      "wrk_threads": ${THREADS:-4},
      "connections": ${CONNECTIONS:-64},
      "warmup_seconds": ${WARMUP_SECONDS:-3},
      "load": {
        "shape": "step_function",
        "rate_low_qps": ${RATE_LOW_QPS},
        "rate_high_qps": ${RATE_HIGH_QPS},
        "t_low_pre_s": ${PRE_S},
        "t_burst_s": ${BURST_S},
        "t_low_post_s": ${POST_S},
        "t_tail_s": 0,
        "seed": ${SEED:-1}
      }
    }
EOF
      ;;
    tpch)
      die "tpch as LC must be host-driven/open-loop. The current tpch_continuous adapter is closed-loop BE-only; add a tpch_lc adapter before running this cell."
      ;;
  esac
}

write_hyperflux_scenario() {
  local scenario_path="$1"
  local scenario_name="$2"
  local snapshot_root="$3"
  local lc_json
  lc_json="$(scenario_lc_json)"
  cat >"${scenario_path}" <<EOF
{
  "schema_version": 1,
  "name": "${scenario_name}",
  "description": "mini-colocation generated scenario: LC=${LC_APP}, BE=tpch, LC guaranteed 4, BE guaranteed 0, both max 8, no spinning",
  "duration_s": ${DURATION},
  "actuation_mode": "${ACTUATION}",
  "lc_pattern": "a",
  "snapshot_root": "${snapshot_root}",
  "vms": [
${lc_json},
    {
      "id": "be",
      "role": "best_effort",
      "vcpus_max": 8,
      "memory_mb": ${BE_MEMORY_MB:-1024},
      "guaranteed_cores": 0,
      "spinning_vcpus": 0,
      "guest_elf": "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1_continuous",
      "workload": "tpch_continuous",
      "mode": "${TPCH_MODE:-query_barrier}",
      "queries": ["q1"],
      "sf": ${TPCH_SF:-0.01},
      "dataset_dir_override": ${TPCH_DATASET_JSON:-null}
    }
  ],
  "telemetry": {
    "file_name": "telemetry.jsonl",
    "emit_workload_metrics": true,
    "emit_harvest_events": true
  }
}
EOF
}

run_hyperflux() {
  phase_split
  local scenario_name="mini-colocation-${LC_APP}-tpch"
  local scenario_dir="${OUT_ROOT}/hyperflux-${LC_APP}-tpch"
  local scenario_path="${scenario_dir}/scenario.json"
  if [[ "${LC_APP}" == "tpch" ]]; then
    die "tpch as LC must use open-loop host-driven load. Closed-loop tpch_continuous is reserved for BE mode."
  fi
  mkdir -p "${scenario_dir}"
  write_hyperflux_scenario "${scenario_path}" "${scenario_name}" "${scenario_dir}"
  note "generated HyperFlux scenario: ${scenario_path}"
  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run complete: ${scenario_path}"
    return 0
  fi
  note "running HyperFlux LC+BE: LC guarantee=4 max=8, BE guarantee=0 max=8, VM core pool=8"

  local rc=0
  COLOCATION_SCENARIO_CONFIG="${scenario_path}" \
  COLOCATION_SCENARIO_NAME="${scenario_name}" \
  COLOCATION_RUN_MATRIX="${ACTUATION}:a" \
  COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-11}" \
  COLOCATION_SNAPSHOT_ROOT="${scenario_dir}" \
  COLOCATION_SUMMARY_ROOT="${scenario_dir}" \
  COLOCATION_TIMEOUT_SECONDS="${COLOCATION_TIMEOUT_SECONDS:-900}" \
    "${REPO_ROOT}/scripts/run-colocation-scenario.sh" short || rc=$?

  if [[ "${rc}" -ne 0 ]]; then
    note "HyperFlux runner exited ${rc}; benchmark artifacts, if any, are under ${scenario_dir}"
    if [[ "${MINI_STRICT:-0}" == "1" ]]; then
      return "${rc}"
    fi
  fi
}

write_manifest "${OUT_ROOT}/run.env"

if [[ "${DRY_RUN}" == "1" && "${MODE}" != "hyperflux" ]]; then
  note "dry-run complete: ${OUT_ROOT}/run.env"
  exit 0
fi

case "${MODE}" in
  fc-alone) run_fc_alone ;;
  fc-static) run_fc_static ;;
  hyperflux) run_hyperflux ;;
esac

note "result root: ${OUT_ROOT}"
