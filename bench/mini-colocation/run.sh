#!/usr/bin/env bash
# One-LC/one-BE mini-colocation benchmark dispatcher.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck source=../lib/cpu-affinity.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"
# shellcheck source=../lib/ch-hugepages.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/ch-hugepages.sh"
# shellcheck source=../lib/memcached-server.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-server.sh"
# shellcheck source=../lib/memcached-driver.sh
# shellcheck disable=SC1091
source "${REPO_ROOT}/bench/lib/memcached-driver.sh"

LOG_PREFIX="[mini-colocation]"
RUNTIME_TRANSFER_TELEMETRY=false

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
  bench/mini-colocation/run.sh --mode fc-alone|ch-alone|fc-static|ch-static|hyperflux-alone|hyperflux --lc APP [--be APP] [options]

Apps:
  LC: memcached, webserver, tpch/tcph
  BE: tpch (tcph alias accepted), x264

Options:
  --rate QPS             Constant LC load for fc-alone; default high-phase load otherwise [default: app-specific]
  --rate-low QPS         Low/pre/post LC load for phased runs [default: 5000]
  --rate-high QPS        Burst/high LC load for phased runs [default: --rate/app default]
  --duration SEC         Total duration [default: 30]
  --warmup SEC           Unmeasured warmup phase before pre/burst/post [default: 0]
  --pre SEC              HyperFlux/fc-static pre-burst duration [default: duration/3]
  --burst SEC            HyperFlux/fc-static burst duration [default: duration/3]
  --post SEC             HyperFlux/fc-static post-burst duration [default: remainder]
  --rate-phases SPEC     Explicit LC phases: name:sec:qps:measured[:lc_pressure],...
                         Overrides --warmup/--pre/--burst/--post and emits
                         phased_step_function load JSON.
  --clean-window         Use prime/drain/measure/cooldown phases instead of pre/burst/post.
                         The drain and cooldown phases send no LC traffic and are unmeasured.
                         In this mode, total duration is prime+drain+measure+cooldown.
  --prime SEC            Clean-window prime duration [default: 10]
  --prime-rate QPS       Clean-window prime LC load [default: 10000]
  --drain SEC            Clean-window zero-rate drain duration [default: 10]
  --measure SEC          Clean-window measured duration [default: 10]
  --cooldown SEC         Clean-window zero-rate cleanup duration [default: 10]
  --be-phase MODE        BE driver schedule: full|burst [default: full]
  --ch-net-mode MODE     Cloud Hypervisor network for ch-alone/ch-static: tap|vhost-user-net [default: tap]
  --actuation MODE       HyperFlux actuation, kflux|affinity [default: kflux]
  --hf-lc-max-cores N    HyperFlux LC max vCPUs [default: 8]
  --hf-lc-guaranteed-cores N
                         HyperFlux LC guaranteed cores [default: 8 for hyperflux-alone, 4 for hyperflux]
  --hf-lc-spinning-vcpus N
                         HyperFlux LC spinning vCPU floor [default: 0]
  --hf-be-max-cores N    HyperFlux BE max vCPUs [default: 8]
  --hf-be-guaranteed-cores N
                         HyperFlux BE guaranteed cores [default: 0]
  --hf-be-spinning-vcpus N
                         HyperFlux BE spinning vCPU floor [default: 0]
  --hf-lc-guest-elf PATH HyperFlux LC guest binary [default: the app's release build]
  --hf-be-guest-elf PATH HyperFlux BE guest binary [default: the app's release build]
  --webserver-telemetry-interval SEC
                         Split measured webserver phases into SEC-second wrk2 bins.
  --out-root DIR         Output root [default: results/mini-colocation/<timestamp>]
  --runtime-transfer-telemetry
                         Collect recipient FluxOS resume evidence [default: off]
  --dry-run              Generate manifests/scenarios but do not run workloads
  --help                 Show this help

Firecracker defaults:
  fc-alone uses 8 LC vCPUs on MINI_FC_ALONE_CORES or 0-7.
  fc-static memcached+x264 launches two Firecracker VMs with the same 8-vCPU
  shape and the same shared core mask, MINI_FC_STATIC_CORES or 0-7.
  Firecracker host drivers default to online CPUs in the same NUMA node as the
  VM app-core mask, excluding app cores and their SMT siblings when available.

Cloud Hypervisor defaults:
  ch-alone uses 8 LC vCPUs on MINI_CH_ALONE_CORES or 0-7.
  ch-static memcached+x264 launches two Cloud Hypervisor VMs with the same
  8-vCPU shape and shared core mask, MINI_CH_STATIC_CORES or 0-7.
  --ch-net-mode tap uses the regular virtio-net TAP path.
  --ch-net-mode vhost-user-net uses Cloud Hypervisor vhost-user-net with shared
  memory and the vendored vhost_user_net backend.

HyperFlux defaults:
  hyperflux-alone launches only the LC VM. By default it reserves all 8 LC
  cores, with spinning_vcpus controlled by --hf-lc-spinning-vcpus.
  LC guaranteed=4, BE guaranteed=0, both max=8, spinning_vcpus=0.
  LC workloads are open-loop; BE TPC-H and x264 use closed-loop donors.
  COLOCATION_BOUNDED_CORES defaults to 10 so Fluxion has 8 VM cores after its
  control and dataplane cores.
EOF
}

canonical_app() {
  case "$1" in
    memcached) printf '%s\n' memcached ;;
    webserver) printf '%s\n' webserver ;;
    tpch|tcph) printf '%s\n' tpch ;;
    x264) printf '%s\n' x264 ;;
    *) die "unsupported app '$1' (expected memcached, webserver, tpch/tcph, x264)" ;;
  esac
}

canonical_ch_net_mode() {
  case "$1" in
    tap|virtio-net|virtio_net) printf '%s\n' tap ;;
    vhost|vhost-net|vhost_net|vhost-user|vhost_user|vhost-user-net|vhost_user_net) printf '%s\n' vhost-user-net ;;
    *) die "unsupported Cloud Hypervisor network mode '$1' (expected tap or vhost-user-net)" ;;
  esac
}

MODE=""
LC_APP=""
BE_APP="tpch"
TPCH_MODE="${TPCH_MODE:-query_barrier}"
RATE_RPS=""
RATE_LOW_QPS="5000"
RATE_HIGH_QPS=""
RATE_LOW_EXPLICIT=0
RATE_HIGH_EXPLICIT=0
DURATION="30"
WARMUP_S="0"
PRE_S=""
BURST_S=""
POST_S=""
RATE_PHASES_SPEC="${RATE_PHASES_SPEC:-}"
CLEAN_WINDOW=0
PRIME_S="10"
PRIME_RATE_QPS=""
DRAIN_S="10"
MEASURE_S="10"
COOLDOWN_S="10"
ACTUATION="kflux"
MINI_EMIT_WORKLOAD_METRICS="${MINI_EMIT_WORKLOAD_METRICS:-true}"
BE_PHASE="full"
CH_NET_MODE="${CH_NET_MODE:-tap}"
HF_LC_MAX_CORES="${HF_LC_MAX_CORES:-8}"
HF_LC_GUARANTEED_CORES="${HF_LC_GUARANTEED_CORES:-}"
HF_LC_SPINNING_VCPUS="${HF_LC_SPINNING_VCPUS:-0}"
HF_BE_MAX_CORES="${HF_BE_MAX_CORES:-8}"
HF_BE_GUARANTEED_CORES="${HF_BE_GUARANTEED_CORES:-0}"
HF_BE_SPINNING_VCPUS="${HF_BE_SPINNING_VCPUS:-0}"
HF_LC_GUEST_ELF="${HF_LC_GUEST_ELF:-}"
HF_BE_GUEST_ELF="${HF_BE_GUEST_ELF:-}"
WEBSERVER_TELEMETRY_INTERVAL_S="${WEBSERVER_TELEMETRY_INTERVAL_S:-}"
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
      RATE_LOW_QPS="${2:-}"; RATE_LOW_EXPLICIT=1; shift 2 ;;
    --rate-high)
      RATE_HIGH_QPS="${2:-}"; RATE_HIGH_EXPLICIT=1; shift 2 ;;
    --duration)
      DURATION="${2:-}"; shift 2 ;;
    --warmup)
      WARMUP_S="${2:-}"; shift 2 ;;
    --pre)
      PRE_S="${2:-}"; shift 2 ;;
    --burst)
      BURST_S="${2:-}"; shift 2 ;;
    --post)
      POST_S="${2:-}"; shift 2 ;;
    --rate-phases)
      RATE_PHASES_SPEC="${2:-}"; shift 2 ;;
    --clean-window)
      CLEAN_WINDOW=1; shift ;;
    --prime)
      PRIME_S="${2:-}"; shift 2 ;;
    --prime-rate)
      PRIME_RATE_QPS="${2:-}"; shift 2 ;;
    --drain)
      DRAIN_S="${2:-}"; shift 2 ;;
    --measure)
      MEASURE_S="${2:-}"; shift 2 ;;
    --cooldown)
      COOLDOWN_S="${2:-}"; shift 2 ;;
    --be-phase)
      BE_PHASE="${2:-}"; shift 2 ;;
    --ch-net-mode)
      CH_NET_MODE="$(canonical_ch_net_mode "${2:-}")"; shift 2 ;;
    --actuation)
      ACTUATION="${2:-}"; shift 2 ;;
    --hf-lc-max-cores)
      HF_LC_MAX_CORES="${2:-}"; shift 2 ;;
    --hf-lc-guaranteed-cores)
      HF_LC_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --hf-lc-spinning-vcpus)
      HF_LC_SPINNING_VCPUS="${2:-}"; shift 2 ;;
    --hf-be-max-cores)
      HF_BE_MAX_CORES="${2:-}"; shift 2 ;;
    --hf-be-guaranteed-cores)
      HF_BE_GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --hf-be-spinning-vcpus)
      HF_BE_SPINNING_VCPUS="${2:-}"; shift 2 ;;
    --hf-lc-guest-elf)
      HF_LC_GUEST_ELF="${2:-}"; shift 2 ;;
    --hf-be-guest-elf)
      HF_BE_GUEST_ELF="${2:-}"; shift 2 ;;
    --runtime-transfer-telemetry)
      RUNTIME_TRANSFER_TELEMETRY=true
      shift
      ;;
    --webserver-telemetry-interval)
      WEBSERVER_TELEMETRY_INTERVAL_S="${2:-}"; shift 2 ;;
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
case "${BE_APP}" in
  tpch|x264) ;;
  *) die "--be must be tpch or x264" ;;
esac
case "${TPCH_MODE}" in
  query_barrier|partition_scan) ;;
  *) die "TPCH_MODE must be query_barrier or partition_scan" ;;
esac
case "${MODE}" in
  fc-alone|ch-alone|fc-static|ch-static|hyperflux-alone|hyperflux) ;;
  *) die "--mode must be fc-alone, ch-alone, fc-static, ch-static, hyperflux-alone, or hyperflux" ;;
esac
CH_NET_MODE="$(canonical_ch_net_mode "${CH_NET_MODE}")"
if [[ "${MODE}" == "ch-alone" && "${LC_APP}" != "memcached" ]]; then
  die "ch-alone supports --lc memcached only"
fi
if [[ "${MODE}" == "ch-static" && ( "${LC_APP}" != "memcached" || "${BE_APP}" != "x264" ) ]]; then
  die "ch-static supports --lc memcached --be x264 only"
fi
case "${ACTUATION}" in
  affinity|kflux) ;;
  *) die "--actuation must be affinity or kflux" ;;
esac
case "${MINI_EMIT_WORKLOAD_METRICS}" in
  true|false) ;;
  *) die "MINI_EMIT_WORKLOAD_METRICS must be true or false" ;;
esac
case "${BE_PHASE}" in
  full|burst) ;;
  *) die "--be-phase must be full or burst" ;;
esac
[[ "${DURATION}" =~ ^[1-9][0-9]*$ ]] || die "--duration must be a positive integer"
[[ "${WARMUP_S}" =~ ^[0-9]+$ ]] || die "--warmup must be a non-negative integer"
for hyperflux_numeric in \
  HF_LC_MAX_CORES \
  HF_LC_SPINNING_VCPUS \
  HF_BE_MAX_CORES \
  HF_BE_GUARANTEED_CORES \
  HF_BE_SPINNING_VCPUS
do
  [[ "${!hyperflux_numeric}" =~ ^[0-9]+$ ]] || die "${hyperflux_numeric} must be a non-negative integer"
done
if [[ -n "${HF_LC_GUARANTEED_CORES}" ]]; then
  [[ "${HF_LC_GUARANTEED_CORES}" =~ ^[0-9]+$ ]] || die "HF_LC_GUARANTEED_CORES must be a non-negative integer"
fi
if [[ -n "${WEBSERVER_TELEMETRY_INTERVAL_S}" ]]; then
  [[ "${WEBSERVER_TELEMETRY_INTERVAL_S}" =~ ^[1-9][0-9]*$ ]] \
    || die "--webserver-telemetry-interval must be a positive integer"
fi
if [[ -n "${RATE_PHASES_SPEC}" && "${CLEAN_WINDOW}" == "1" ]]; then
  die "--rate-phases cannot be combined with --clean-window"
fi
[[ "${HF_LC_MAX_CORES}" -gt 0 ]] || die "--hf-lc-max-cores must be > 0"
[[ "${HF_BE_MAX_CORES}" -gt 0 ]] || die "--hf-be-max-cores must be > 0"
case "${CLEAN_WINDOW}" in
  0|1) ;;
  *) die "--clean-window internal flag must be 0 or 1" ;;
esac
if [[ "${CLEAN_WINDOW}" == "1" ]]; then
  [[ "${PRIME_S}" =~ ^[1-9][0-9]*$ ]] || die "--prime must be a positive integer"
  [[ "${DRAIN_S}" =~ ^[1-9][0-9]*$ ]] || die "--drain must be a positive integer"
  [[ "${MEASURE_S}" =~ ^[1-9][0-9]*$ ]] || die "--measure must be a positive integer"
  [[ "${COOLDOWN_S}" =~ ^[1-9][0-9]*$ ]] || die "--cooldown must be a positive integer"
fi

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/mini-colocation/${STAMP}}"
mkdir -p "${OUT_ROOT}"

default_rate_for_lc() {
  case "$1" in
    memcached) printf '%s\n' 32000 ;;
    webserver) printf '%s\n' 32000 ;;
    tpch) printf '%s\n' 50 ;;
  esac
}

is_memcached_family() {
  [[ "$1" == "memcached" ]]
}

memcached_driver_connections() {
  printf '%s\n' "${MEMCACHED_CONNECTIONS:-${LC_CONNECTIONS:-${CONNECTIONS:-64}}}"
}

memcached_pipeline_window() {
  printf '%s\n' "${MEMCACHED_PIPELINE_WINDOW:-${PIPELINE_WINDOW:-1}}"
}

memcached_threads_for_vcpus() {
  local vcpus="$1"
  printf '%s\n' "${MEMCACHED_THREADS:-${THREADS:-${vcpus}}}"
}

memcached_max_connections() {
  printf '%s\n' "${MEMCACHED_MAX_CONNECTIONS:-${MAX_CONNECTIONS:-4096}}"
}

x264_workers_for_vcpus() {
  local vcpus="$1"
  printf '%s\n' "${X264_WORKERS:-${vcpus}}"
}

tpch_lc_connections() {
  printf '%s\n' "${TPCH_LC_CONNECTIONS:-${LC_CONNECTIONS:-${CONNECTIONS:-4}}}"
}

hf_lc_guaranteed_cores() {
  if [[ -n "${HF_LC_GUARANTEED_CORES}" ]]; then
    printf '%s\n' "${HF_LC_GUARANTEED_CORES}"
  elif [[ "${MODE}" == "hyperflux-alone" ]]; then
    printf '%s\n' "${HF_LC_MAX_CORES}"
  else
    printf '%s\n' 4
  fi
}

webserver_driver_warmup_seconds() {
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    printf '%s\n' "${WARMUP_SECONDS:-0}"
  else
    printf '%s\n' "${WARMUP_SECONDS:-3}"
  fi
}

phase_model_name() {
  if [[ -n "${RATE_PHASES_SPEC}" ]]; then
    printf 'custom_phased\n'
    return
  fi
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    printf 'clean_window\n'
  else
    printf 'legacy_step\n'
  fi
}

rate_phases_total_duration() {
  python3 - "${RATE_PHASES_SPEC}" <<'PY'
import sys

spec = sys.argv[1]
total = 0
for raw in [part.strip() for part in spec.split(",") if part.strip()]:
    fields = raw.split(":")
    if len(fields) not in (4, 5):
        raise SystemExit(f"invalid --rate-phases item {raw!r}; expected name:sec:qps:measured[:lc_pressure]")
    name, duration, rate, measured = fields[:4]
    if not name:
        raise SystemExit("phase name must be nonempty")
    if not duration.isdigit() or int(duration) <= 0:
        raise SystemExit(f"phase {name!r} duration must be positive integer seconds")
    if not rate.isdigit():
        raise SystemExit(f"phase {name!r} qps must be a non-negative integer")
    if measured.lower() not in ("0", "1", "true", "false"):
        raise SystemExit(f"phase {name!r} measured must be true/false/1/0")
    if len(fields) == 5 and fields[4].lower() not in ("0", "1", "true", "false"):
        raise SystemExit(f"phase {name!r} lc_pressure must be true/false/1/0")
    total += int(duration)
print(total)
PY
}

rate_phases_json() {
  python3 - "${RATE_PHASES_SPEC}" "${SEED:-1}" <<'PY'
import json
import sys

spec = sys.argv[1]
seed = int(sys.argv[2])

def parse_bool(raw: str) -> bool:
    return raw.lower() in ("1", "true")

phases = []
for raw in [part.strip() for part in spec.split(",") if part.strip()]:
    fields = raw.split(":")
    if len(fields) not in (4, 5):
        raise SystemExit(f"invalid --rate-phases item {raw!r}; expected name:sec:qps:measured[:lc_pressure]")
    name, duration, rate, measured = fields[:4]
    measured_bool = parse_bool(measured)
    pressure_bool = parse_bool(fields[4]) if len(fields) == 5 else measured_bool
    phases.append(
        {
            "name": name,
            "duration_s": int(duration),
            "rate_qps": int(rate),
            "measured": measured_bool,
            "lc_pressure": pressure_bool,
        }
    )
print(json.dumps({"shape": "phased_step_function", "seed": seed, "phases": phases}, indent=8))
PY
}

RATE_RPS="${RATE_RPS:-$(default_rate_for_lc "${LC_APP}")}"
RATE_HIGH_QPS="${RATE_HIGH_QPS:-${RATE_RPS}}"
PRIME_RATE_QPS="${PRIME_RATE_QPS:-10000}"
[[ "${PRIME_RATE_QPS}" =~ ^[1-9][0-9]*$ ]] || die "--prime-rate must be a positive integer"

write_manifest() {
  local path="$1"
  {
    printf 'mode=%s\n' "${MODE}"
    printf 'lc_app=%s\n' "${LC_APP}"
    printf 'be_app=%s\n' "${BE_APP}"
    printf 'rate_rps=%s\n' "${RATE_RPS}"
    printf 'rate_low_qps=%s\n' "$(effective_rate_low_for_mode)"
    printf 'rate_high_qps=%s\n' "$(effective_rate_high_for_mode)"
    printf 'duration_s=%s\n' "${DURATION}"
    printf 'phase_model=%s\n' "$(phase_model_name)"
    if [[ "${CLEAN_WINDOW}" == "1" ]]; then
      printf 'prime_s=%s\n' "${PRIME_S}"
      printf 'prime_rate_qps=%s\n' "${PRIME_RATE_QPS}"
      printf 'drain_s=%s\n' "${DRAIN_S}"
      printf 'measure_s=%s\n' "${MEASURE_S}"
      printf 'cooldown_s=%s\n' "${COOLDOWN_S}"
    fi
    printf 'warmup_s=%s\n' "${WARMUP_S}"
    printf 'pre_s=%s\n' "${PRE_S}"
    printf 'burst_s=%s\n' "${BURST_S}"
    printf 'post_s=%s\n' "${POST_S}"
    printf 'lc_rate_phases=%s\n' "$(lc_rate_phases_for_mode)"
    if [[ -n "${RATE_PHASES_SPEC}" ]]; then
      printf 'custom_rate_phases=%s\n' "${RATE_PHASES_SPEC}"
    fi
    printf 'be_phase=%s\n' "${BE_PHASE}"
    printf 'actuation=%s\n' "${ACTUATION}"
    printf 'out_root=%s\n' "${OUT_ROOT}"
    if is_memcached_family "${LC_APP}"; then
      printf 'memcached_connections=%s\n' "$(memcached_driver_connections)"
      printf 'memcached_pipeline_window=%s\n' "$(memcached_pipeline_window)"
      printf 'memcached_profile=%s\n' "${PROFILE:-ycsb-b}"
      printf 'memcached_keyspace=%s\n' "${KEYSPACE:-100000}"
      printf 'memcached_value_bytes=%s\n' "${VALUE_BYTES:-256}"
      printf 'memcached_cache_mb=%s\n' "${CACHE_MB:-64}"
      printf 'memcached_warmup_ops=%s\n' "${WARMUP_OPS:-0}"
      printf 'memcached_seed=%s\n' "${SEED:-1}"
      printf 'memcached_max_connections=%s\n' "$(memcached_max_connections)"
      if [[ "${MODE}" == hyperflux* ]]; then
        printf 'memcached_server=ours\n'
      else
        memcached_server_run_env
      fi
      if [[ "${MODE}" == "ch-alone" || "${MODE}" == "ch-static" ]]; then
        printf 'memcached_server_timing=%s\n' "${SERVER_TIMING:-${CH_MEMCACHED_SERVER_TIMING:-1}}"
        printf 'memcached_server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE:-${CH_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
      else
        printf 'memcached_server_timing=%s\n' "${SERVER_TIMING:-${FC_MEMCACHED_SERVER_TIMING:-1}}"
        printf 'memcached_server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE:-${FC_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
      fi
      printf 'memcached_server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ:-1000000}"
      if [[ "${MODE}" == "fc-alone" ]]; then
        printf 'memcached_threads=%s\n' "$(memcached_threads_for_vcpus "${MINI_FC_ALONE_VCPUS:-8}")"
      elif [[ "${MODE}" == "ch-alone" ]]; then
        printf 'memcached_threads=%s\n' "$(memcached_threads_for_vcpus "${MINI_CH_ALONE_VCPUS:-8}")"
      elif [[ "${MODE}" == "fc-static" ]]; then
        printf 'memcached_threads=%s\n' "$(memcached_threads_for_vcpus "${MINI_FC_STATIC_VCPUS:-8}")"
      elif [[ "${MODE}" == "ch-static" ]]; then
        printf 'memcached_threads=%s\n' "$(memcached_threads_for_vcpus "${MINI_CH_STATIC_VCPUS:-8}")"
      fi
    fi
    if [[ "${MODE}" == "fc-alone" ]]; then
      local fc_alone_cores fc_alone_vcpu_cores fc_alone_driver_cores
      fc_alone_cores="${MINI_FC_ALONE_CORES:-0-7}"
      fc_alone_vcpu_cores="${MINI_FC_ALONE_VCPU_CORES:-${fc_alone_cores}}"
      fc_alone_driver_cores="$(bench_resolve_driver_cores MINI_FC_ALONE_DRIVER_CORES "${fc_alone_vcpu_cores}")"
      printf 'fc_alone_vcpus=%s\n' "${MINI_FC_ALONE_VCPUS:-8}"
      printf 'fc_alone_cores=%s\n' "${fc_alone_cores}"
      printf 'fc_alone_vcpu_cores=%s\n' "${fc_alone_vcpu_cores}"
      printf 'fc_alone_service_cores=%s\n' "${MINI_FC_ALONE_SERVICE_CORES:-disabled}"
      printf 'fc_alone_driver_cores=%s\n' "${fc_alone_driver_cores:-disabled}"
    fi
    if [[ "${MODE}" == "ch-alone" ]]; then
      local ch_alone_cores ch_alone_vcpu_cores ch_alone_driver_cores
      ch_alone_cores="${MINI_CH_ALONE_CORES:-0-7}"
      ch_alone_vcpu_cores="${MINI_CH_ALONE_VCPU_CORES:-${ch_alone_cores}}"
      ch_alone_driver_cores="$(bench_resolve_driver_cores MINI_CH_ALONE_DRIVER_CORES "${ch_alone_vcpu_cores}")"
      printf 'ch_alone_vcpus=%s\n' "${MINI_CH_ALONE_VCPUS:-8}"
      printf 'ch_alone_cores=%s\n' "${ch_alone_cores}"
      printf 'ch_alone_vcpu_cores=%s\n' "${ch_alone_vcpu_cores}"
      printf 'ch_alone_service_cores=%s\n' "${MINI_CH_ALONE_SERVICE_CORES:-disabled}"
      printf 'ch_alone_driver_cores=%s\n' "${ch_alone_driver_cores:-disabled}"
      printf 'ch_net_mode=%s\n' "${CH_NET_MODE}"
      printf 'ch_net_queues=%s\n' "${CH_NET_QUEUES:-default}"
      printf 'ch_net_queue_size=%s\n' "${CH_NET_QUEUE_SIZE:-default}"
    fi
    if [[ "${MODE}" == "fc-static" ]]; then
      local fc_static_cores fc_static_vcpu_cores
      local fc_static_driver_masks_text
      local -a fc_static_driver_masks=()
      fc_static_cores="${MINI_FC_STATIC_CORES:-0-7}"
      fc_static_vcpu_cores="${MINI_FC_STATIC_VCPU_CORES:-${fc_static_cores}}"
      fc_static_driver_masks_text="$(resolve_fc_static_driver_masks "${fc_static_vcpu_cores}")"
      mapfile -t fc_static_driver_masks <<<"${fc_static_driver_masks_text}"
      printf 'fc_static_vcpus=%s\n' "${MINI_FC_STATIC_VCPUS:-8}"
      printf 'fc_static_cores=%s\n' "${fc_static_cores}"
      printf 'fc_static_vcpu_cores=%s\n' "${fc_static_vcpu_cores}"
      printf 'fc_static_service_cores=%s\n' "${MINI_FC_STATIC_SERVICE_CORES:-disabled}"
      printf 'fc_static_driver_cores=%s\n' "${fc_static_driver_masks[0]:-disabled}"
      printf 'fc_static_lc_driver_cores=%s\n' "${fc_static_driver_masks[1]:-disabled}"
      printf 'fc_static_be_driver_cores=%s\n' "${fc_static_driver_masks[2]:-disabled}"
      printf 'fc_static_ready_timeout_seconds=%s\n' "${MINI_FC_STATIC_READY_TIMEOUT_SECONDS:-180}"
      printf 'fc_static_start_timeout_seconds=%s\n' "${MINI_FC_STATIC_START_TIMEOUT_SECONDS:-240}"
    fi
    if [[ "${MODE}" == "ch-static" ]]; then
      local ch_static_cores ch_static_vcpu_cores
      local ch_static_driver_masks_text
      local -a ch_static_driver_masks=()
      ch_static_cores="${MINI_CH_STATIC_CORES:-0-7}"
      ch_static_vcpu_cores="${MINI_CH_STATIC_VCPU_CORES:-${ch_static_cores}}"
      ch_static_driver_masks_text="$(resolve_ch_static_driver_masks "${ch_static_vcpu_cores}")"
      mapfile -t ch_static_driver_masks <<<"${ch_static_driver_masks_text}"
      printf 'ch_static_vcpus=%s\n' "${MINI_CH_STATIC_VCPUS:-8}"
      printf 'ch_static_cores=%s\n' "${ch_static_cores}"
      printf 'ch_static_vcpu_cores=%s\n' "${ch_static_vcpu_cores}"
      printf 'ch_static_service_cores=%s\n' "${MINI_CH_STATIC_SERVICE_CORES:-disabled}"
      printf 'ch_static_driver_cores=%s\n' "${ch_static_driver_masks[0]:-disabled}"
      printf 'ch_static_lc_driver_cores=%s\n' "${ch_static_driver_masks[1]:-disabled}"
      printf 'ch_static_be_driver_cores=%s\n' "${ch_static_driver_masks[2]:-disabled}"
      printf 'ch_static_ready_timeout_seconds=%s\n' "${MINI_CH_STATIC_READY_TIMEOUT_SECONDS:-180}"
      printf 'ch_static_start_timeout_seconds=%s\n' "${MINI_CH_STATIC_START_TIMEOUT_SECONDS:-240}"
      printf 'ch_net_mode=%s\n' "${CH_NET_MODE}"
      printf 'ch_net_queues=%s\n' "${CH_NET_QUEUES:-default}"
      printf 'ch_net_queue_size=%s\n' "${CH_NET_QUEUE_SIZE:-default}"
    fi
    if [[ "${BE_APP}" == "x264" ]]; then
      printf 'x264_connections=%s\n' "${X264_CONNECTIONS:-4}"
      if [[ "${MODE}" == "fc-static" ]]; then
        printf 'x264_workers=%s\n' "$(x264_workers_for_vcpus "${MINI_FC_STATIC_VCPUS:-8}")"
      elif [[ "${MODE}" == "ch-static" ]]; then
        printf 'x264_workers=%s\n' "$(x264_workers_for_vcpus "${MINI_CH_STATIC_VCPUS:-8}")"
      else
        printf 'x264_workers=%s\n' "$(x264_workers_for_vcpus 8)"
      fi
      printf 'x264_width=%s\n' "${X264_WIDTH:-352}"
      printf 'x264_height=%s\n' "${X264_HEIGHT:-288}"
      printf 'x264_frames=%s\n' "${X264_FRAMES:-8}"
      printf 'x264_qp=%s\n' "${X264_QP:-26}"
      printf 'x264_search_range=%s\n' "${X264_SEARCH_RANGE:-16}"
      printf 'x264_seed=%s\n' "${X264_SEED:-1}"
      printf 'x264_max_connections=%s\n' "${X264_MAX_CONNECTIONS:-4096}"
    fi
    if [[ "${BE_APP}" == "tpch" && "${MODE}" == "hyperflux" ]]; then
      printf 'tpch_be_mode=%s\n' "${TPCH_MODE}"
    fi
    if [[ "${LC_APP}" == "tpch" ]]; then
      printf 'tpch_lc_query=%s\n' "${TPCH_LC_QUERY:-q1}"
      printf 'tpch_lc_sf=%s\n' "${TPCH_SF:-0.1}"
      printf 'tpch_lc_dataset_dir=%s\n' "${TPCH_DATASET_DIR:-}"
      printf 'tpch_lc_connections=%s\n' "$(tpch_lc_connections)"
    fi
    if [[ "${LC_APP}" == "webserver" && -n "${WEBSERVER_TELEMETRY_INTERVAL_S}" ]]; then
      printf 'webserver_telemetry_interval_s=%s\n' "${WEBSERVER_TELEMETRY_INTERVAL_S}"
    fi
    if [[ "${MODE}" == "hyperflux" || "${MODE}" == "hyperflux-alone" ]]; then
      printf 'hf_lc_max_cores=%s\n' "${HF_LC_MAX_CORES}"
      printf 'hf_lc_guaranteed_cores=%s\n' "$(hf_lc_guaranteed_cores)"
      printf 'hf_lc_spinning_vcpus=%s\n' "${HF_LC_SPINNING_VCPUS}"
      if [[ "${MODE}" == "hyperflux" ]]; then
        printf 'hf_be_max_cores=%s\n' "${HF_BE_MAX_CORES}"
        printf 'hf_be_guaranteed_cores=%s\n' "${HF_BE_GUARANTEED_CORES}"
        printf 'hf_be_spinning_vcpus=%s\n' "${HF_BE_SPINNING_VCPUS}"
      fi
    fi
  } >"${path}"
}

phase_split() {
  if [[ -n "${RATE_PHASES_SPEC}" ]]; then
    if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" || "${WARMUP_S}" != "0" ]]; then
      die "--rate-phases cannot be combined with --warmup/--pre/--burst/--post"
    fi
    DURATION="$(rate_phases_total_duration)"
    return
  fi
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" || "${WARMUP_S}" != "0" ]]; then
      die "--clean-window cannot be combined with --warmup/--pre/--burst/--post"
    fi
    DURATION=$((PRIME_S + DRAIN_S + MEASURE_S + COOLDOWN_S))
    return
  fi
  if [[ -n "${PRE_S}" || -n "${BURST_S}" || -n "${POST_S}" ]]; then
    [[ -n "${PRE_S}" && -n "${BURST_S}" && -n "${POST_S}" ]] \
      || die "--pre, --burst, and --post must be supplied together"
    local total=$((WARMUP_S + PRE_S + BURST_S + POST_S))
    [[ "${total}" -eq "${DURATION}" ]] || die "--warmup + --pre + --burst + --post must equal --duration"
    return
  fi
  local measured_duration=$((DURATION - WARMUP_S))
  [[ "${measured_duration}" -ge 3 ]] || die "--duration - --warmup must be at least 3 seconds for default phase split"
  PRE_S=$((measured_duration / 3))
  BURST_S=$((measured_duration / 3))
  POST_S=$((measured_duration - PRE_S - BURST_S))
  [[ "${PRE_S}" -gt 0 && "${BURST_S}" -gt 0 && "${POST_S}" -gt 0 ]] \
    || die "--duration must be at least 3 seconds for default phase split"
}

clean_measure_rate_for_mode() {
  if [[ ( "${MODE}" == "fc-alone" || "${MODE}" == "ch-alone" ) && "${RATE_LOW_EXPLICIT}" -eq 0 && "${RATE_HIGH_EXPLICIT}" -eq 0 ]]; then
    printf '%s\n' "${RATE_RPS}"
  else
    printf '%s\n' "${RATE_HIGH_QPS}"
  fi
}

clean_lc_rate_phases_spec() {
  local measure_qps="${1:-$(clean_measure_rate_for_mode)}"
  printf 'prime:%s:%s:false,drain:%s:0:false,measure:%s:%s:true,cooldown:%s:0:false\n' \
    "${PRIME_S}" "${PRIME_RATE_QPS}" \
    "${DRAIN_S}" \
    "${MEASURE_S}" "${measure_qps}" \
    "${COOLDOWN_S}"
}

lc_rate_phases_spec() {
  local low_qps="${1:-${RATE_LOW_QPS}}"
  local high_qps="${2:-${RATE_HIGH_QPS}}"
  if [[ -n "${RATE_PHASES_SPEC}" ]]; then
    printf '%s\n' "${RATE_PHASES_SPEC}"
    return
  fi
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    clean_lc_rate_phases_spec "${high_qps}"
    return
  fi
  local phases=""
  if [[ "${WARMUP_S}" -gt 0 ]]; then
    phases="warmup:${WARMUP_S}:${low_qps}:false"
  fi
  if [[ -n "${phases}" ]]; then
    phases+=","
  fi
  phases+="pre:${PRE_S}:${low_qps}:true,burst:${BURST_S}:${high_qps}:true,post:${POST_S}:${low_qps}:true"
  printf '%s\n' "${phases}"
}

fc_alone_lc_rate_phases_spec() {
  if [[ -n "${RATE_PHASES_SPEC}" ]]; then
    printf '%s\n' "${RATE_PHASES_SPEC}"
    return
  fi
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    clean_lc_rate_phases_spec "$(clean_measure_rate_for_mode)"
    return
  fi
  if [[ "${RATE_LOW_EXPLICIT}" -eq 1 || "${RATE_HIGH_EXPLICIT}" -eq 1 ]]; then
    lc_rate_phases_spec "${RATE_LOW_QPS}" "${RATE_HIGH_QPS}"
  else
    lc_rate_phases_spec "${RATE_RPS}" "${RATE_RPS}"
  fi
}

effective_rate_low_for_mode() {
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    printf '%s\n' "${PRIME_RATE_QPS}"
    return
  fi
  if [[ ( "${MODE}" == "fc-alone" || "${MODE}" == "ch-alone" ) && "${RATE_LOW_EXPLICIT}" -eq 0 && "${RATE_HIGH_EXPLICIT}" -eq 0 ]]; then
    printf '%s\n' "${RATE_RPS}"
  else
    printf '%s\n' "${RATE_LOW_QPS}"
  fi
}

effective_rate_high_for_mode() {
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    clean_measure_rate_for_mode
    return
  fi
  if [[ ( "${MODE}" == "fc-alone" || "${MODE}" == "ch-alone" ) && "${RATE_LOW_EXPLICIT}" -eq 0 && "${RATE_HIGH_EXPLICIT}" -eq 0 ]]; then
    printf '%s\n' "${RATE_RPS}"
  else
    printf '%s\n' "${RATE_HIGH_QPS}"
  fi
}

lc_rate_phases_for_mode() {
  if [[ "${MODE}" == "fc-alone" || "${MODE}" == "ch-alone" ]]; then
    fc_alone_lc_rate_phases_spec
  else
    lc_rate_phases_spec
  fi
}

be_active_start_s() {
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    printf '%s\n' "$((PRIME_S + DRAIN_S))"
    return
  fi
  printf '%s\n' "$((WARMUP_S + PRE_S))"
}

be_active_duration_s() {
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    printf '%s\n' "${MEASURE_S}"
  else
    printf '%s\n' "${BURST_S}"
  fi
}

guest_cpu_range() {
  local vcpus="$1"
  [[ "${vcpus}" =~ ^[1-9][0-9]*$ ]] || die "vCPU count must be a positive integer, got '${vcpus}'"
  if [[ "${vcpus}" -eq 1 ]]; then
    printf '0\n'
  else
    printf '0-%s\n' "$((vcpus - 1))"
  fi
}

resolve_fc_static_driver_masks() {
  local app_cores="$1"
  local driver_pool lc_driver_cores be_driver_cores
  local -a split_masks=()
  driver_pool="$(bench_resolve_driver_cores MINI_FC_STATIC_DRIVER_CORES "${app_cores}")"

  if [[ -n "${driver_pool}" ]]; then
    mapfile -t split_masks < <(bench_split_core_mask_by_physical_core "${driver_pool}")
    lc_driver_cores="${split_masks[0]:-}"
    be_driver_cores="${split_masks[1]:-}"
  else
    lc_driver_cores=""
    be_driver_cores=""
  fi

  if [[ -v MINI_FC_STATIC_LC_DRIVER_CORES ]]; then
    lc_driver_cores="$(bench_resolve_driver_cores MINI_FC_STATIC_LC_DRIVER_CORES "${app_cores}")"
  fi
  if [[ -v MINI_FC_STATIC_BE_DRIVER_CORES ]]; then
    be_driver_cores="$(bench_resolve_driver_cores MINI_FC_STATIC_BE_DRIVER_CORES "${app_cores}")"
  fi

  if [[ -n "${driver_pool}" && ( -z "${lc_driver_cores}" || -z "${be_driver_cores}" ) ]]; then
    die "fc-static driver pool '${driver_pool}' must contain at least two physical core groups; widen MINI_FC_STATIC_DRIVER_CORES or set MINI_FC_STATIC_LC_DRIVER_CORES/MINI_FC_STATIC_BE_DRIVER_CORES"
  fi
  if [[ -n "${lc_driver_cores}" && -n "${be_driver_cores}" ]] \
    && bench_core_masks_share_physical_core "${lc_driver_cores}" "${be_driver_cores}"; then
    die "fc-static LC and BE driver core masks share a physical core: lc=${lc_driver_cores}, be=${be_driver_cores}"
  fi

  printf '%s\n%s\n%s\n' "${driver_pool}" "${lc_driver_cores}" "${be_driver_cores}"
}

resolve_ch_static_driver_masks() {
  local app_cores="$1"
  local driver_pool lc_driver_cores be_driver_cores
  local -a split_masks=()
  driver_pool="$(bench_resolve_driver_cores MINI_CH_STATIC_DRIVER_CORES "${app_cores}")"

  if [[ -n "${driver_pool}" ]]; then
    mapfile -t split_masks < <(bench_split_core_mask_by_physical_core "${driver_pool}")
    lc_driver_cores="${split_masks[0]:-}"
    be_driver_cores="${split_masks[1]:-}"
  else
    lc_driver_cores=""
    be_driver_cores=""
  fi

  if [[ -v MINI_CH_STATIC_LC_DRIVER_CORES ]]; then
    lc_driver_cores="$(bench_resolve_driver_cores MINI_CH_STATIC_LC_DRIVER_CORES "${app_cores}")"
  fi
  if [[ -v MINI_CH_STATIC_BE_DRIVER_CORES ]]; then
    be_driver_cores="$(bench_resolve_driver_cores MINI_CH_STATIC_BE_DRIVER_CORES "${app_cores}")"
  fi

  if [[ -n "${driver_pool}" && ( -z "${lc_driver_cores}" || -z "${be_driver_cores}" ) ]]; then
    die "ch-static driver pool '${driver_pool}' must contain at least two physical core groups; widen MINI_CH_STATIC_DRIVER_CORES or set MINI_CH_STATIC_LC_DRIVER_CORES/MINI_CH_STATIC_BE_DRIVER_CORES"
  fi
  if [[ -n "${lc_driver_cores}" && -n "${be_driver_cores}" ]] \
    && bench_core_masks_share_physical_core "${lc_driver_cores}" "${be_driver_cores}"; then
    die "ch-static LC and BE driver core masks share a physical core: lc=${lc_driver_cores}, be=${be_driver_cores}"
  fi

  printf '%s\n%s\n%s\n' "${driver_pool}" "${lc_driver_cores}" "${be_driver_cores}"
}

process_running() {
  local pid="$1"
  local state
  state="$(ps -p "${pid}" -o stat= 2>/dev/null | tr -d '[:space:]' || true)"
  [[ -n "${state}" && "${state}" != Z* ]]
}

wait_for_static_ready() {
  local lc_pid="$1"
  local be_pid="$2"
  local lc_ready="$3"
  local be_ready="$4"
  local timeout_s="$5"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    if [[ -e "${lc_ready}" && -e "${be_ready}" ]]; then
      return 0
    fi
    if [[ ! -e "${lc_ready}" ]] && ! process_running "${lc_pid}"; then
      wait "${lc_pid}" || true
      note "LC Firecracker runner exited before readiness; see its result directory"
      return 1
    fi
    if [[ ! -e "${be_ready}" ]] && ! process_running "${be_pid}"; then
      wait "${be_pid}" || true
      note "BE Firecracker runner exited before readiness; see its result directory"
      return 1
    fi
    sleep 0.1
  done
  note "timed out waiting ${timeout_s}s for both Firecracker VMs to become ready"
  return 1
}

write_fc_static_env() {
  local path="$1"
  local run_dir="$2"
  local shared_vcpus="$3"
  local shared_cores="$4"
  local shared_vcpu_cores="$5"
  local guest_cpus="$6"
  local lc_rate_phases="$7"
  local driver_pool="$8"
  local lc_driver_cores="$9"
  local be_driver_cores="${10}"
  local lc_connections="${11}"
  local lc_pipeline_window="${12}"
  local lc_threads="${13}"
  local be_connections="${14}"
  local be_workers="${15}"
  {
    printf 'mode=fc-static\n'
    printf 'lc_app=%s\n' "${LC_APP}"
    printf 'be_app=%s\n' "${BE_APP}"
    printf 'out_root=%s\n' "${run_dir}"
    printf 'shared_semantics=%s\n' "both Firecracker VMs use the same FC_CORES and FC_VCPU_CORES mask"
    printf 'shared_vcpus_per_vm=%s\n' "${shared_vcpus}"
    printf 'shared_firecracker_cores=%s\n' "${shared_cores}"
    printf 'shared_firecracker_vcpu_cores=%s\n' "${shared_vcpu_cores}"
    printf 'shared_firecracker_service_cores=%s\n' "${MINI_FC_STATIC_SERVICE_CORES:-disabled}"
    printf 'driver_affinity_cores=%s\n' "${driver_pool:-disabled}"
    printf 'lc_driver_affinity_cores=%s\n' "${lc_driver_cores:-disabled}"
    printf 'be_driver_affinity_cores=%s\n' "${be_driver_cores:-disabled}"
    printf 'guest_cpus=%s\n' "${guest_cpus}"
    printf 'phase_model=%s\n' "$(phase_model_name)"
    printf 'lc_rate_low_qps=%s\n' "$(effective_rate_low_for_mode)"
    printf 'lc_rate_high_qps=%s\n' "$(effective_rate_high_for_mode)"
    printf 'lc_rate_phases=%s\n' "${lc_rate_phases}"
    printf 'lc_connections=%s\n' "${lc_connections}"
    printf 'lc_pipeline_window=%s\n' "${lc_pipeline_window}"
    printf 'lc_threads=%s\n' "${lc_threads}"
    printf 'lc_max_connections=%s\n' "$(memcached_max_connections)"
    printf 'lc_server_timing=%s\n' "${SERVER_TIMING:-${FC_MEMCACHED_SERVER_TIMING:-1}}"
    printf 'lc_server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE:-${FC_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
    printf 'lc_server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ:-1000000}"
    printf 'be_connections=%s\n' "${be_connections}"
    printf 'be_workers=%s\n' "${be_workers}"
    printf 'duration_s=%s\n' "${DURATION}"
    printf 'lc_result_dir=%s\n' "${run_dir}/lc-memcached"
    printf 'be_result_dir=%s\n' "${run_dir}/be-x264"
  } >"${path}"
}

write_ch_static_env() {
  local path="$1"
  local run_dir="$2"
  local shared_vcpus="$3"
  local shared_cores="$4"
  local shared_vcpu_cores="$5"
  local guest_cpus="$6"
  local lc_rate_phases="$7"
  local driver_pool="$8"
  local lc_driver_cores="$9"
  local be_driver_cores="${10}"
  local lc_connections="${11}"
  local lc_pipeline_window="${12}"
  local lc_threads="${13}"
  local be_connections="${14}"
  local be_workers="${15}"
  {
    printf 'mode=ch-static\n'
    printf 'lc_app=%s\n' "${LC_APP}"
    printf 'be_app=%s\n' "${BE_APP}"
    printf 'out_root=%s\n' "${run_dir}"
    printf 'ch_net_mode=%s\n' "${CH_NET_MODE}"
    printf 'ch_net_queues=%s\n' "${CH_NET_QUEUES:-default}"
    printf 'ch_net_queue_size=%s\n' "${CH_NET_QUEUE_SIZE:-default}"
    printf 'shared_semantics=%s\n' "both Cloud Hypervisor VMs use the same CH_CORES and CH_VCPU_CORES mask"
    printf 'shared_vcpus_per_vm=%s\n' "${shared_vcpus}"
    printf 'shared_cloud_hypervisor_cores=%s\n' "${shared_cores}"
    printf 'shared_cloud_hypervisor_vcpu_cores=%s\n' "${shared_vcpu_cores}"
    printf 'shared_cloud_hypervisor_service_cores=%s\n' "${MINI_CH_STATIC_SERVICE_CORES:-disabled}"
    printf 'driver_affinity_cores=%s\n' "${driver_pool:-disabled}"
    printf 'lc_driver_affinity_cores=%s\n' "${lc_driver_cores:-disabled}"
    printf 'be_driver_affinity_cores=%s\n' "${be_driver_cores:-disabled}"
    printf 'guest_cpus=%s\n' "${guest_cpus}"
    printf 'phase_model=%s\n' "$(phase_model_name)"
    printf 'lc_rate_low_qps=%s\n' "$(effective_rate_low_for_mode)"
    printf 'lc_rate_high_qps=%s\n' "$(effective_rate_high_for_mode)"
    printf 'lc_rate_phases=%s\n' "${lc_rate_phases}"
    printf 'lc_connections=%s\n' "${lc_connections}"
    printf 'lc_pipeline_window=%s\n' "${lc_pipeline_window}"
    printf 'lc_threads=%s\n' "${lc_threads}"
    printf 'lc_max_connections=%s\n' "$(memcached_max_connections)"
    printf 'lc_server_timing=%s\n' "${SERVER_TIMING:-${CH_MEMCACHED_SERVER_TIMING:-1}}"
    printf 'lc_server_timing_rx_source=%s\n' "${SERVER_TIMING_RX_SOURCE:-${CH_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
    printf 'lc_server_timing_tsc_khz=%s\n' "${SERVER_TIMING_TSC_KHZ:-1000000}"
    printf 'be_connections=%s\n' "${be_connections}"
    printf 'be_workers=%s\n' "${be_workers}"
    printf 'duration_s=%s\n' "${DURATION}"
    printf 'lc_result_dir=%s\n' "${run_dir}/lc-memcached"
    printf 'be_result_dir=%s\n' "${run_dir}/be-x264"
  } >"${path}"
}

write_hyperflux_memcached_config() {
  local scenario_dir="$1"
  local config_dir="${scenario_dir}/memcached-config"
  mkdir -p "${config_dir}"
  cat >"${config_dir}/run.cfg" <<EOF
# Generated by bench/mini-colocation/run.sh for this scenario.
cache_mb=${CACHE_MB:-64}
hashpower=${MEMCACHED_HASHPOWER:-16}
item_lock_power=${MEMCACHED_ITEM_LOCK_POWER:-12}
max_connections=$(memcached_max_connections)
value_bytes=${VALUE_BYTES:-256}
EOF
  printf '%s\n' "${config_dir}"
}

run_fc_alone() {
  case "${LC_APP}" in
    memcached)
      local run_dir="${OUT_ROOT}/fc-alone-${LC_APP}"
      local fc_vcpus="${MINI_FC_ALONE_VCPUS:-8}"
      local fc_cores="${MINI_FC_ALONE_CORES:-0-7}"
      local fc_vcpu_cores="${MINI_FC_ALONE_VCPU_CORES:-${fc_cores}}"
      local lc_connections lc_pipeline_window lc_threads lc_max_connections
      local driver_cores
      local lc_rate_phases
      lc_connections="$(memcached_driver_connections)"
      lc_pipeline_window="$(memcached_pipeline_window)"
      lc_threads="$(memcached_threads_for_vcpus "${fc_vcpus}")"
      lc_max_connections="$(memcached_max_connections)"
      driver_cores="$(bench_resolve_driver_cores MINI_FC_ALONE_DRIVER_CORES "${fc_vcpu_cores}")"
      lc_rate_phases="$(fc_alone_lc_rate_phases_spec)"
      note "running Firecracker-alone ${LC_APP} LC: ${fc_vcpus} vCPUs, app_cores=${fc_vcpu_cores}, driver_cores=${driver_cores:-disabled}, connections=${lc_connections}, pipeline=${lc_pipeline_window}, threads=${lc_threads}, phases=${lc_rate_phases}, out=${run_dir}"
      OUT_ROOT="${run_dir}" \
      FC_VCPUS="${fc_vcpus}" \
      FC_CORES="${fc_cores}" \
      FC_VCPU_CORES="${fc_vcpu_cores}" \
      FC_SERVICE_CORES="${MINI_FC_ALONE_SERVICE_CORES:-}" \
      DRIVER_AFFINITY_CORES="${driver_cores}" \
      RATE_RPS="${RATE_RPS}" \
      RATE_PHASES="${lc_rate_phases}" \
      DURATION="${DURATION}" \
      CONNECTIONS="${lc_connections}" \
      PIPELINE_WINDOW="${lc_pipeline_window}" \
      PROFILE="${PROFILE:-ycsb-b}" \
      KEYSPACE="${KEYSPACE:-100000}" \
      VALUE_BYTES="${VALUE_BYTES:-256}" \
      CACHE_MB="${CACHE_MB:-64}" \
      WARMUP_OPS="${WARMUP_OPS:-0}" \
      SEED="${SEED:-1}" \
      THREADS="${lc_threads}" \
      MAX_CONNECTIONS="${lc_max_connections}" \
      "${REPO_ROOT}/bench/fc-memcached/run.sh"
      ;;
    webserver)
      local run_dir="${OUT_ROOT}/fc-alone-webserver"
      local fc_vcpus="${MINI_FC_ALONE_VCPUS:-8}"
      local fc_cores="${MINI_FC_ALONE_CORES:-0-7}"
      local fc_vcpu_cores="${MINI_FC_ALONE_VCPU_CORES:-${fc_cores}}"
      local driver_cores
      local lc_rate_phases
      driver_cores="$(bench_resolve_driver_cores MINI_FC_ALONE_DRIVER_CORES "${fc_vcpu_cores}")"
      lc_rate_phases="$(fc_alone_lc_rate_phases_spec)"
      note "running Firecracker-alone webserver LC: ${fc_vcpus} vCPUs, app_cores=${fc_vcpu_cores}, driver_cores=${driver_cores:-disabled}, phases=${lc_rate_phases}, out=${run_dir}"
      OUT_ROOT="${run_dir}" \
      FC_VCPUS="${fc_vcpus}" \
      FC_CORES="${fc_cores}" \
      FC_VCPU_CORES="${fc_vcpu_cores}" \
      FC_SERVICE_CORES="${MINI_FC_ALONE_SERVICE_CORES:-}" \
      DRIVER_AFFINITY_CORES="${driver_cores}" \
      RATE_RPS="${RATE_RPS}" \
      RATE_PHASES="${lc_rate_phases}" \
      DURATION="${DURATION}" \
      WARMUP_SECONDS="$(webserver_driver_warmup_seconds)" \
      CONNECTIONS="${CONNECTIONS:-64}" \
      THREADS="${THREADS:-4}" \
      "${REPO_ROOT}/bench/fc-webserver/run.sh"
      ;;
    tpch)
      die "fc-alone does not support --lc tpch; use bench/tpch-open-loop/sweep.sh"
      ;;
  esac
}

run_ch_alone() {
  case "${LC_APP}" in
    memcached)
      local run_dir="${OUT_ROOT}/ch-alone-${LC_APP}-${CH_NET_MODE}"
      local ch_vcpus="${MINI_CH_ALONE_VCPUS:-8}"
      local ch_cores="${MINI_CH_ALONE_CORES:-0-7}"
      local ch_vcpu_cores="${MINI_CH_ALONE_VCPU_CORES:-${ch_cores}}"
      local lc_connections lc_pipeline_window lc_threads lc_max_connections
      local driver_cores
      local lc_rate_phases
      lc_connections="$(memcached_driver_connections)"
      lc_pipeline_window="$(memcached_pipeline_window)"
      lc_threads="$(memcached_threads_for_vcpus "${ch_vcpus}")"
      lc_max_connections="$(memcached_max_connections)"
      driver_cores="$(bench_resolve_driver_cores MINI_CH_ALONE_DRIVER_CORES "${ch_vcpu_cores}")"
      lc_rate_phases="$(fc_alone_lc_rate_phases_spec)"
      note "running Cloud-Hypervisor-alone ${LC_APP} LC: net=${CH_NET_MODE}, ${ch_vcpus} vCPUs, app_cores=${ch_vcpu_cores}, driver_cores=${driver_cores:-disabled}, connections=${lc_connections}, pipeline=${lc_pipeline_window}, threads=${lc_threads}, phases=${lc_rate_phases}, out=${run_dir}"
      OUT_ROOT="${run_dir}" \
      CH_NET_MODE="${CH_NET_MODE}" \
      CH_VCPUS="${ch_vcpus}" \
      CH_CORES="${ch_cores}" \
      CH_VCPU_CORES="${ch_vcpu_cores}" \
      CH_SERVICE_CORES="${MINI_CH_ALONE_SERVICE_CORES:-}" \
      CH_NET_QUEUES="${CH_NET_QUEUES:-}" \
      CH_NET_QUEUE_SIZE="${CH_NET_QUEUE_SIZE:-}" \
      DRIVER_AFFINITY_CORES="${driver_cores}" \
      RATE_RPS="${RATE_RPS}" \
      RATE_PHASES="${lc_rate_phases}" \
      DURATION="${DURATION}" \
      CONNECTIONS="${lc_connections}" \
      PIPELINE_WINDOW="${lc_pipeline_window}" \
      PROFILE="${PROFILE:-ycsb-b}" \
      KEYSPACE="${KEYSPACE:-100000}" \
      VALUE_BYTES="${VALUE_BYTES:-256}" \
      CACHE_MB="${CACHE_MB:-64}" \
      WARMUP_OPS="${WARMUP_OPS:-0}" \
      SEED="${SEED:-1}" \
      THREADS="${lc_threads}" \
      MAX_CONNECTIONS="${lc_max_connections}" \
      "${REPO_ROOT}/bench/ch-memcached/run.sh"
      ;;
    webserver)
      die "ch-alone does not support --lc webserver"
      ;;
    tpch)
      die "ch-alone does not support --lc tpch"
      ;;
  esac
}

run_fc_static() {
  case "${BE_APP}" in
    tpch)
      die "fc-static does not support --be tpch"
      ;;
    x264) ;;
  esac

  if ! is_memcached_family "${LC_APP}"; then
    die "fc-static supports --lc memcached only"
  fi

  phase_split

  local run_dir="${OUT_ROOT}/fc-static-${LC_APP}-${BE_APP}"
  local barrier_dir="${run_dir}/barrier"
  local lc_ready="${barrier_dir}/lc.ready"
  local be_ready="${barrier_dir}/be.ready"
  local lc_start_file="${barrier_dir}/lc.start"
  local be_start_file="${barrier_dir}/be.start"
  local lc_started_file="${barrier_dir}/lc.started"
  local shared_vcpus="${MINI_FC_STATIC_VCPUS:-8}"
  local shared_cores="${MINI_FC_STATIC_CORES:-0-7}"
  local shared_vcpu_cores="${MINI_FC_STATIC_VCPU_CORES:-${shared_cores}}"
  local guest_cpus="${MINI_FC_STATIC_GUEST_CPUS:-$(guest_cpu_range "${shared_vcpus}")}"
  local driver_pool lc_driver_cores be_driver_cores
  local driver_masks_text
  local -a driver_masks=()
  local lc_rate_phases
  lc_rate_phases="$(lc_rate_phases_spec)"
  local ready_timeout="${MINI_FC_STATIC_READY_TIMEOUT_SECONDS:-180}"
  local lc_connections lc_pipeline_window lc_threads lc_max_connections
  lc_connections="$(memcached_driver_connections)"
  lc_pipeline_window="$(memcached_pipeline_window)"
  lc_threads="$(memcached_threads_for_vcpus "${shared_vcpus}")"
  lc_max_connections="$(memcached_max_connections)"
  local be_connections="${X264_CONNECTIONS:-4}"
  local be_workers
  be_workers="$(x264_workers_for_vcpus "${shared_vcpus}")"
  local lc_memory_mb="${MINI_FC_STATIC_LC_MEMORY_MB:-512}"
  local be_memory_mb="${MINI_FC_STATIC_BE_MEMORY_MB:-512}"
  local be_duration="${DURATION}"
  driver_masks_text="$(resolve_fc_static_driver_masks "${shared_vcpu_cores}")"
  mapfile -t driver_masks <<<"${driver_masks_text}"
  driver_pool="${driver_masks[0]:-}"
  lc_driver_cores="${driver_masks[1]:-}"
  be_driver_cores="${driver_masks[2]:-}"

  [[ "${shared_vcpus}" =~ ^[1-9][0-9]*$ ]] || die "MINI_FC_STATIC_VCPUS must be a positive integer"
  [[ "${ready_timeout}" =~ ^[1-9][0-9]*$ ]] || die "MINI_FC_STATIC_READY_TIMEOUT_SECONDS must be a positive integer"

  mkdir -p "${barrier_dir}"
  rm -f "${lc_ready}" "${be_ready}" "${lc_start_file}" "${be_start_file}" "${lc_started_file}"
  if [[ "${BE_PHASE}" == "burst" ]]; then
    be_duration="$(be_active_duration_s)"
  fi
  write_fc_static_env "${run_dir}/fc-static.env" "${run_dir}" "${shared_vcpus}" "${shared_cores}" "${shared_vcpu_cores}" "${guest_cpus}" "${lc_rate_phases}" "${driver_pool}" "${lc_driver_cores}" "${be_driver_cores}" "${lc_connections}" "${lc_pipeline_window}" "${lc_threads}" "${be_connections}" "${be_workers}"

  note "fc-static shared allocation: LC and BE each get ${shared_vcpus} vCPUs pinned over the same cores ${shared_vcpu_cores}"
  note "fc-static driver affinity pool: ${driver_pool:-disabled}"
  note "fc-static LC driver affinity: ${lc_driver_cores:-disabled}"
  note "fc-static BE driver affinity: ${be_driver_cores:-disabled}"
  note "LC ${LC_APP} phases: ${lc_rate_phases}"
  note "LC ${LC_APP} driver connections=${lc_connections}, pipeline=${lc_pipeline_window}, threads=${lc_threads}, max_connections=${lc_max_connections}"
  note "BE x264 closed-loop connections=${be_connections}, workers=${be_workers}, phase=${BE_PHASE}, duration=${be_duration}s"

  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run complete: ${run_dir}/fc-static.env"
    return 0
  fi

  local lc_pid be_pid lc_rc be_rc
  env \
    OUT_ROOT="${run_dir}/lc-memcached" \
    FC_VCPUS="${shared_vcpus}" \
    FC_MEMORY_MB="${lc_memory_mb}" \
    FC_CORES="${shared_cores}" \
    FC_VCPU_CORES="${shared_vcpu_cores}" \
    FC_SERVICE_CORES="${MINI_FC_STATIC_SERVICE_CORES:-}" \
    DRIVER_AFFINITY_CORES="${lc_driver_cores}" \
    FC_READY_FILE="${lc_ready}" \
    FC_START_FILE="${lc_start_file}" \
    FC_STARTED_FILE="${lc_started_file}" \
    FC_START_TIMEOUT_SECONDS="${MINI_FC_STATIC_START_TIMEOUT_SECONDS:-240}" \
    RATE_RPS="${RATE_HIGH_QPS}" \
    RATE_PHASES="${lc_rate_phases}" \
    DURATION="${DURATION}" \
    CONNECTIONS="${lc_connections}" \
    PIPELINE_WINDOW="${lc_pipeline_window}" \
    PROFILE="${PROFILE:-ycsb-b}" \
    KEYSPACE="${KEYSPACE:-100000}" \
    VALUE_BYTES="${VALUE_BYTES:-256}" \
    CACHE_MB="${CACHE_MB:-64}" \
    WARMUP_OPS="${WARMUP_OPS:-0}" \
    SEED="${SEED:-1}" \
    GUEST_MEMCACHED_CPUS="${guest_cpus}" \
    THREADS="${lc_threads}" \
    MAX_CONNECTIONS="${lc_max_connections}" \
    "${REPO_ROOT}/bench/fc-memcached/run.sh" &
  lc_pid=$!

  env \
    OUT_ROOT="${run_dir}/be-x264" \
    TAP_NAME="${MINI_FC_STATIC_BE_TAP_NAME:-fcbe$(id -u)}" \
    FC_VCPUS="${shared_vcpus}" \
    FC_MEMORY_MB="${be_memory_mb}" \
    FC_CORES="${shared_cores}" \
    FC_VCPU_CORES="${shared_vcpu_cores}" \
    FC_SERVICE_CORES="${MINI_FC_STATIC_SERVICE_CORES:-}" \
    DRIVER_AFFINITY_CORES="${be_driver_cores}" \
    FC_READY_FILE="${be_ready}" \
    FC_START_FILE="${be_start_file}" \
    FC_START_TIMEOUT_SECONDS="${MINI_FC_STATIC_START_TIMEOUT_SECONDS:-240}" \
    DURATION="${be_duration}" \
    CONNECTIONS="${be_connections}" \
    WIDTH="${X264_WIDTH:-352}" \
    HEIGHT="${X264_HEIGHT:-288}" \
    FRAMES="${X264_FRAMES:-8}" \
    QP="${X264_QP:-26}" \
    SEARCH_RANGE="${X264_SEARCH_RANGE:-16}" \
    SEED="${X264_SEED:-1}" \
    WORKERS="${be_workers}" \
    MAX_CONNECTIONS="${X264_MAX_CONNECTIONS:-4096}" \
    GUEST_SERVER_CPUS="${guest_cpus}" \
    "${REPO_ROOT}/bench/fc-x264/run.sh" &
  be_pid=$!

  if ! wait_for_static_ready "${lc_pid}" "${be_pid}" "${lc_ready}" "${be_ready}" "${ready_timeout}"; then
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
    wait "${lc_pid}" >/dev/null 2>&1 || true
    wait "${be_pid}" >/dev/null 2>&1 || true
    return 1
  fi

  date +%s >"${lc_start_file}"
  note "released Firecracker static LC start barrier: ${lc_start_file}"
  # The LC driver loads its keys before its first phase. Count the BE's delay from
  # that phase, so that both loads run during the measured window.
  if ! memcached_wait_workload_start "${lc_started_file}" "${lc_pid}" "${MINI_LC_LOAD_TIMEOUT_SECONDS:-120}"; then
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
    wait "${lc_pid}" >/dev/null 2>&1 || true
    wait "${be_pid}" >/dev/null 2>&1 || true
    return 1
  fi
  if [[ "${BE_PHASE}" == "burst" ]]; then
    sleep "$(be_active_start_s)"
  fi
  date +%s >"${be_start_file}"
  note "released Firecracker static BE start barrier: ${be_start_file}"

  lc_rc=0
  be_rc=0
  wait "${lc_pid}" || lc_rc=$?
  wait "${be_pid}" || be_rc=$?
  {
    printf 'lc_exit_code=%s\n' "${lc_rc}"
    printf 'be_exit_code=%s\n' "${be_rc}"
  } >>"${run_dir}/fc-static.env"

  if [[ "${lc_rc}" -ne 0 || "${be_rc}" -ne 0 ]]; then
    die "fc-static run failed: lc_exit=${lc_rc}, be_exit=${be_rc}; see ${run_dir}"
  fi
}

run_ch_static() {
  case "${BE_APP}" in
    tpch)
      die "ch-static does not support --be tpch"
      ;;
    x264) ;;
  esac

  if ! is_memcached_family "${LC_APP}"; then
    die "ch-static supports --lc memcached only"
  fi

  phase_split

  local run_dir="${OUT_ROOT}/ch-static-${LC_APP}-${BE_APP}-${CH_NET_MODE}"
  local barrier_dir="${run_dir}/barrier"
  local lc_ready="${barrier_dir}/lc.ready"
  local be_ready="${barrier_dir}/be.ready"
  local lc_start_file="${barrier_dir}/lc.start"
  local be_start_file="${barrier_dir}/be.start"
  local lc_started_file="${barrier_dir}/lc.started"
  local shared_vcpus="${MINI_CH_STATIC_VCPUS:-8}"
  local shared_cores="${MINI_CH_STATIC_CORES:-0-7}"
  local shared_vcpu_cores="${MINI_CH_STATIC_VCPU_CORES:-${shared_cores}}"
  local guest_cpus="${MINI_CH_STATIC_GUEST_CPUS:-$(guest_cpu_range "${shared_vcpus}")}"
  local driver_pool lc_driver_cores be_driver_cores
  local driver_masks_text
  local -a driver_masks=()
  local lc_rate_phases
  lc_rate_phases="$(lc_rate_phases_spec)"
  local ready_timeout="${MINI_CH_STATIC_READY_TIMEOUT_SECONDS:-180}"
  local lc_connections lc_pipeline_window lc_threads lc_max_connections
  lc_connections="$(memcached_driver_connections)"
  lc_pipeline_window="$(memcached_pipeline_window)"
  lc_threads="$(memcached_threads_for_vcpus "${shared_vcpus}")"
  lc_max_connections="$(memcached_max_connections)"
  local be_connections="${X264_CONNECTIONS:-4}"
  local be_workers
  be_workers="$(x264_workers_for_vcpus "${shared_vcpus}")"
  local lc_memory_mb="${MINI_CH_STATIC_LC_MEMORY_MB:-512}"
  local be_memory_mb="${MINI_CH_STATIC_BE_MEMORY_MB:-512}"
  local be_duration="${DURATION}"
  driver_masks_text="$(resolve_ch_static_driver_masks "${shared_vcpu_cores}")"
  mapfile -t driver_masks <<<"${driver_masks_text}"
  driver_pool="${driver_masks[0]:-}"
  lc_driver_cores="${driver_masks[1]:-}"
  be_driver_cores="${driver_masks[2]:-}"

  [[ "${shared_vcpus}" =~ ^[1-9][0-9]*$ ]] || die "MINI_CH_STATIC_VCPUS must be a positive integer"
  [[ "${ready_timeout}" =~ ^[1-9][0-9]*$ ]] || die "MINI_CH_STATIC_READY_TIMEOUT_SECONDS must be a positive integer"

  mkdir -p "${barrier_dir}"
  rm -f "${lc_ready}" "${be_ready}" "${lc_start_file}" "${be_start_file}" "${lc_started_file}"
  if [[ "${BE_PHASE}" == "burst" ]]; then
    be_duration="$(be_active_duration_s)"
  fi
  write_ch_static_env "${run_dir}/ch-static.env" "${run_dir}" "${shared_vcpus}" "${shared_cores}" "${shared_vcpu_cores}" "${guest_cpus}" "${lc_rate_phases}" "${driver_pool}" "${lc_driver_cores}" "${be_driver_cores}" "${lc_connections}" "${lc_pipeline_window}" "${lc_threads}" "${be_connections}" "${be_workers}"

  note "ch-static shared allocation: LC and BE each get ${shared_vcpus} vCPUs pinned over the same cores ${shared_vcpu_cores}, net=${CH_NET_MODE}"
  note "ch-static driver affinity pool: ${driver_pool:-disabled}"
  note "ch-static LC driver affinity: ${lc_driver_cores:-disabled}"
  note "ch-static BE driver affinity: ${be_driver_cores:-disabled}"
  note "LC ${LC_APP} phases: ${lc_rate_phases}"
  note "LC ${LC_APP} driver connections=${lc_connections}, pipeline=${lc_pipeline_window}, threads=${lc_threads}, max_connections=${lc_max_connections}"
  note "BE x264 closed-loop connections=${be_connections}, workers=${be_workers}, phase=${BE_PHASE}, duration=${be_duration}s"

  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run complete: ${run_dir}/ch-static.env"
    return 0
  fi

  if [[ "${CH_NET_MODE}" == "vhost-user-net" && "${CH_VHOST_HUGEPAGES:-0}" == "1" ]]; then
    ch_require_hugepages "$((lc_memory_mb + be_memory_mb))" || return 1
  fi

  local lc_pid be_pid lc_rc be_rc
  env \
    OUT_ROOT="${run_dir}/lc-memcached" \
    CH_NET_MODE="${CH_NET_MODE}" \
    CH_VCPUS="${shared_vcpus}" \
    CH_MEMORY_MB="${lc_memory_mb}" \
    CH_CORES="${shared_cores}" \
    CH_VCPU_CORES="${shared_vcpu_cores}" \
    CH_SERVICE_CORES="${MINI_CH_STATIC_SERVICE_CORES:-}" \
    CH_NET_QUEUES="${CH_NET_QUEUES:-}" \
    CH_NET_QUEUE_SIZE="${CH_NET_QUEUE_SIZE:-}" \
    TAP_NAME="${MINI_CH_STATIC_LC_TAP_NAME:-chlc$(id -u)}" \
    HOST_IP="${MINI_CH_STATIC_LC_HOST_IP:-172.31.252.1}" \
    GUEST_IP="${MINI_CH_STATIC_LC_GUEST_IP:-172.31.252.2}" \
    GUEST_MAC="${MINI_CH_STATIC_LC_GUEST_MAC:-06:00:ac:1f:fc:12}" \
    DRIVER_AFFINITY_CORES="${lc_driver_cores}" \
    CH_READY_FILE="${lc_ready}" \
    CH_START_FILE="${lc_start_file}" \
    CH_STARTED_FILE="${lc_started_file}" \
    CH_START_TIMEOUT_SECONDS="${MINI_CH_STATIC_START_TIMEOUT_SECONDS:-240}" \
    RATE_RPS="${RATE_HIGH_QPS}" \
    RATE_PHASES="${lc_rate_phases}" \
    DURATION="${DURATION}" \
    CONNECTIONS="${lc_connections}" \
    PIPELINE_WINDOW="${lc_pipeline_window}" \
    PROFILE="${PROFILE:-ycsb-b}" \
    KEYSPACE="${KEYSPACE:-100000}" \
    VALUE_BYTES="${VALUE_BYTES:-256}" \
    CACHE_MB="${CACHE_MB:-64}" \
    WARMUP_OPS="${WARMUP_OPS:-0}" \
    SEED="${SEED:-1}" \
    GUEST_MEMCACHED_CPUS="${guest_cpus}" \
    THREADS="${lc_threads}" \
    MAX_CONNECTIONS="${lc_max_connections}" \
    BACKEND_LABEL="${CH_STATIC_BACKEND_LABEL:-cloud-hypervisor-static-${CH_NET_MODE}}" \
    "${REPO_ROOT}/bench/ch-memcached/run.sh" &
  lc_pid=$!

  env \
    OUT_ROOT="${run_dir}/be-x264" \
    CH_NET_MODE="${CH_NET_MODE}" \
    CH_VCPUS="${shared_vcpus}" \
    CH_MEMORY_MB="${be_memory_mb}" \
    CH_CORES="${shared_cores}" \
    CH_VCPU_CORES="${shared_vcpu_cores}" \
    CH_SERVICE_CORES="${MINI_CH_STATIC_SERVICE_CORES:-}" \
    CH_NET_QUEUES="${CH_NET_QUEUES:-}" \
    CH_NET_QUEUE_SIZE="${CH_NET_QUEUE_SIZE:-}" \
    TAP_NAME="${MINI_CH_STATIC_BE_TAP_NAME:-chbe$(id -u)}" \
    HOST_IP="${MINI_CH_STATIC_BE_HOST_IP:-172.31.254.1}" \
    GUEST_IP="${MINI_CH_STATIC_BE_GUEST_IP:-172.31.254.2}" \
    GUEST_MAC="${MINI_CH_STATIC_BE_GUEST_MAC:-06:00:ac:1f:fe:12}" \
    DRIVER_AFFINITY_CORES="${be_driver_cores}" \
    CH_READY_FILE="${be_ready}" \
    CH_START_FILE="${be_start_file}" \
    CH_START_TIMEOUT_SECONDS="${MINI_CH_STATIC_START_TIMEOUT_SECONDS:-240}" \
    DURATION="${be_duration}" \
    CONNECTIONS="${be_connections}" \
    WIDTH="${X264_WIDTH:-352}" \
    HEIGHT="${X264_HEIGHT:-288}" \
    FRAMES="${X264_FRAMES:-8}" \
    QP="${X264_QP:-26}" \
    SEARCH_RANGE="${X264_SEARCH_RANGE:-16}" \
    SEED="${X264_SEED:-1}" \
    WORKERS="${be_workers}" \
    MAX_CONNECTIONS="${X264_MAX_CONNECTIONS:-4096}" \
    GUEST_SERVER_CPUS="${guest_cpus}" \
    BACKEND_LABEL="${CH_STATIC_BACKEND_LABEL:-cloud-hypervisor-static-${CH_NET_MODE}}" \
    "${REPO_ROOT}/bench/ch-x264/run.sh" &
  be_pid=$!

  if ! wait_for_static_ready "${lc_pid}" "${be_pid}" "${lc_ready}" "${be_ready}" "${ready_timeout}"; then
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
    wait "${lc_pid}" >/dev/null 2>&1 || true
    wait "${be_pid}" >/dev/null 2>&1 || true
    return 1
  fi

  date +%s >"${lc_start_file}"
  note "released Cloud Hypervisor static LC start barrier: ${lc_start_file}"
  # The LC driver loads its keys before its first phase. Count the BE's delay from
  # that phase, so that both loads run during the measured window.
  if ! memcached_wait_workload_start "${lc_started_file}" "${lc_pid}" "${MINI_LC_LOAD_TIMEOUT_SECONDS:-120}"; then
    kill "${lc_pid}" "${be_pid}" >/dev/null 2>&1 || true
    wait "${lc_pid}" >/dev/null 2>&1 || true
    wait "${be_pid}" >/dev/null 2>&1 || true
    return 1
  fi
  if [[ "${BE_PHASE}" == "burst" ]]; then
    sleep "$(be_active_start_s)"
  fi
  date +%s >"${be_start_file}"
  note "released Cloud Hypervisor static BE start barrier: ${be_start_file}"

  lc_rc=0
  be_rc=0
  wait "${lc_pid}" || lc_rc=$?
  wait "${be_pid}" || be_rc=$?
  {
    printf 'lc_exit_code=%s\n' "${lc_rc}"
    printf 'be_exit_code=%s\n' "${be_rc}"
  } >>"${run_dir}/ch-static.env"

  if [[ "${lc_rc}" -ne 0 || "${be_rc}" -ne 0 ]]; then
    die "ch-static run failed: lc_exit=${lc_rc}, be_exit=${be_rc}; see ${run_dir}"
  fi
}

webserver_telemetry_json() {
  if [[ -n "${WEBSERVER_TELEMETRY_INTERVAL_S}" ]]; then
    printf ',\n      "telemetry_interval_s": %s' "${WEBSERVER_TELEMETRY_INTERVAL_S}"
  fi
}

scenario_lc_json() {
  case "${LC_APP}" in
    memcached)
      cat <<EOF
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": ${HF_LC_MAX_CORES},
      "memory_mb": 256,
      "guaranteed_cores": $(hf_lc_guaranteed_cores),
      "spinning_vcpus": ${HF_LC_SPINNING_VCPUS},
      "guest_elf": "${HF_LC_GUEST_ELF:-hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux}",
      "attached_dirs": [{ "label": "config", "host_path": "${HYPERFLUX_MEMCACHED_CONFIG_DIR:-configs/memcached/default}" }],
      "workload": "memcached_lc",
      "profile": "${PROFILE:-ycsb-b}",
      "keyspace": ${KEYSPACE:-100000},
      "value_bytes": ${VALUE_BYTES:-256},
      "cache_mb": ${CACHE_MB:-64},
      "driver_concurrency": $(memcached_driver_connections),
      "pipeline_window_per_connection": $(memcached_pipeline_window),
      "warmup_ops": ${WARMUP_OPS:-0},
      "seed": ${SEED:-1},
      "load": $(scenario_load_json)
    }
EOF
      ;;
    webserver)
      cat <<EOF
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": ${HF_LC_MAX_CORES},
      "memory_mb": 256,
      "guaranteed_cores": $(hf_lc_guaranteed_cores),
      "spinning_vcpus": ${HF_LC_SPINNING_VCPUS},
      "guest_elf": "${HF_LC_GUEST_ELF:-hyperflux/apps/webserver/target/x86_64-unknown-none/release/webserver_hyperflux}",
      "attached_dirs": [{ "label": "config", "host_path": "configs/webserver/default" }],
      "workload": "webserver_lc",
      "endpoint": "compute",
      "compute_iters": ${COMPUTE_ITERS:-32000},
      "wrk_threads": ${THREADS:-4},
      "connections": ${CONNECTIONS:-64},
      "warmup_seconds": $(webserver_driver_warmup_seconds),
      "load": $(scenario_load_json)$(webserver_telemetry_json)
    }
EOF
      ;;
    tpch)
      cat <<EOF
    {
      "id": "lc",
      "role": "latency_critical",
      "vcpus_max": ${HF_LC_MAX_CORES},
      "memory_mb": ${LC_MEMORY_MB:-1024},
      "guaranteed_cores": $(hf_lc_guaranteed_cores),
      "spinning_vcpus": ${HF_LC_SPINNING_VCPUS},
      "guest_elf": "${HF_LC_GUEST_ELF:-hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1}",
      "workload": "tpch_lc",
      "query": "${TPCH_LC_QUERY:-q1}",
      "sf": ${TPCH_SF:-0.1},
      "dataset_dir_override": ${TPCH_DATASET_JSON:-null},
      "connections": $(tpch_lc_connections),
      "seed": ${SEED:-1},
      "load": $(scenario_load_json)
    }
EOF
      ;;
  esac
}

scenario_load_json() {
  if [[ -n "${RATE_PHASES_SPEC}" ]]; then
    rate_phases_json
    return
  fi
  if [[ "${CLEAN_WINDOW}" == "1" ]]; then
    cat <<EOF
{
        "shape": "phased_step_function",
        "seed": ${SEED:-1},
        "phases": [
          { "name": "prime", "duration_s": ${PRIME_S}, "rate_qps": ${PRIME_RATE_QPS}, "measured": false, "lc_pressure": false },
          { "name": "drain", "duration_s": ${DRAIN_S}, "rate_qps": 0, "measured": false, "lc_pressure": false },
          { "name": "measure", "duration_s": ${MEASURE_S}, "rate_qps": $(clean_measure_rate_for_mode), "measured": true, "lc_pressure": true },
          { "name": "cooldown", "duration_s": ${COOLDOWN_S}, "rate_qps": 0, "measured": false, "lc_pressure": false }
        ]
      }
EOF
    return
  fi
  if [[ "${RATE_LOW_QPS}" == "${RATE_HIGH_QPS}" ]]; then
    local warmup_phase=""
    if [[ "${WARMUP_S}" -gt 0 ]]; then
      warmup_phase="{ \"name\": \"warmup\", \"duration_s\": ${WARMUP_S}, \"rate_qps\": ${RATE_LOW_QPS}, \"measured\": false, \"lc_pressure\": false },"
    fi
    cat <<EOF
{
        "shape": "phased_step_function",
        "seed": ${SEED:-1},
        "phases": [
          ${warmup_phase}
          { "name": "pre", "duration_s": ${PRE_S}, "rate_qps": ${RATE_LOW_QPS}, "measured": true, "lc_pressure": false },
          { "name": "burst", "duration_s": ${BURST_S}, "rate_qps": ${RATE_HIGH_QPS}, "measured": true, "lc_pressure": true },
          { "name": "post", "duration_s": ${POST_S}, "rate_qps": ${RATE_LOW_QPS}, "measured": true, "lc_pressure": false }
        ]
      }
EOF
  else
    cat <<EOF
{
        "shape": "step_function",
        "rate_low_qps": ${RATE_LOW_QPS},
        "rate_high_qps": ${RATE_HIGH_QPS},
        "t_low_pre_s": ${PRE_S},
        "t_burst_s": ${BURST_S},
        "t_low_post_s": ${POST_S},
        "t_tail_s": 0,
        "seed": ${SEED:-1}
      }
EOF
  fi
}

# The BE guest that implements TPCH_MODE. The scenario names it explicitly and the
# colocation script builds it, so both must come from here.
tpch_be_bin() {
  case "${TPCH_MODE}" in
    query_barrier) printf '%s\n' tpch_q1_continuous_query ;;
    partition_scan) printf '%s\n' tpch_q1_continuous ;;
  esac
}

scenario_be_json() {
  case "${BE_APP}" in
    tpch)
      cat <<EOF
    {
      "id": "be",
      "role": "best_effort",
      "vcpus_max": ${HF_BE_MAX_CORES},
      "memory_mb": ${BE_MEMORY_MB:-1024},
      "guaranteed_cores": ${HF_BE_GUARANTEED_CORES},
      "spinning_vcpus": ${HF_BE_SPINNING_VCPUS},
      "guest_elf": "${HF_BE_GUEST_ELF:-hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/$(tpch_be_bin)}",
      "workload": "tpch_continuous",
      "mode": "${TPCH_MODE}",
      "queries": ["q1"],
      "sf": ${TPCH_SF:-0.1},
      "dataset_dir_override": ${TPCH_DATASET_JSON:-null}
    }
EOF
      ;;
    x264)
      cat <<EOF
    {
      "id": "be",
      "role": "best_effort",
      "vcpus_max": ${HF_BE_MAX_CORES},
      "memory_mb": ${BE_MEMORY_MB:-512},
      "guaranteed_cores": ${HF_BE_GUARANTEED_CORES},
      "spinning_vcpus": ${HF_BE_SPINNING_VCPUS},
      "guest_elf": "${HF_BE_GUEST_ELF:-hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux}",
      "workload": "x264_be",
      "connections": ${X264_CONNECTIONS:-4},
      "workers": $(x264_workers_for_vcpus "${HF_BE_MAX_CORES}"),
      "width": ${X264_WIDTH:-352},
      "height": ${X264_HEIGHT:-288},
      "frames": ${X264_FRAMES:-8},
      "qp": ${X264_QP:-26},
      "search_range": ${X264_SEARCH_RANGE:-16},
      "seed": ${X264_SEED:-1},
      "max_connections": ${X264_MAX_CONNECTIONS:-4096}$(scenario_be_phase_json)
    }
EOF
      ;;
  esac
}

scenario_be_phase_json() {
  if [[ "${BE_PHASE}" == "burst" ]]; then
    printf ',\n      "active_start_s": %s,\n      "active_duration_s": %s' "$(be_active_start_s)" "$(be_active_duration_s)"
  fi
}

write_hyperflux_scenario() {
  local scenario_path="$1"
  local scenario_name="$2"
  local snapshot_root="$3"
  local include_be="${4:-1}"
  local lc_json be_json
  local HYPERFLUX_MEMCACHED_CONFIG_DIR=""
  if is_memcached_family "${LC_APP}"; then
    HYPERFLUX_MEMCACHED_CONFIG_DIR="$(write_hyperflux_memcached_config "$(dirname "${scenario_path}")")"
  fi
  lc_json="$(scenario_lc_json)"
  if [[ "${include_be}" == "1" ]]; then
    be_json="$(scenario_be_json)"
  fi
  cat >"${scenario_path}" <<EOF
{
  "schema_version": 1,
  "name": "${scenario_name}",
  "description": "mini-colocation generated scenario: mode=${MODE}, LC=${LC_APP}, BE=${BE_APP}, LC max ${HF_LC_MAX_CORES}, LC guaranteed $(hf_lc_guaranteed_cores), LC spinning ${HF_LC_SPINNING_VCPUS}",
  "duration_s": ${DURATION},
  "actuation_mode": "${ACTUATION}",
  "lc_pattern": "a",
  "snapshot_root": "${snapshot_root}",
  "vms": [
${lc_json}$(if [[ "${include_be}" == "1" ]]; then printf ',\n%s' "${be_json}"; fi)
  ],
  "telemetry": {
    "file_name": "telemetry.jsonl",
    "emit_workload_metrics": ${MINI_EMIT_WORKLOAD_METRICS},
    "emit_harvest_events": true,
    "emit_runtime_transfers": ${RUNTIME_TRANSFER_TELEMETRY}
  }
}
EOF
}

run_hyperflux() {
  phase_split
  local scenario_name="mini-colocation-${LC_APP}-${BE_APP}"
  local scenario_dir="${OUT_ROOT}/hyperflux-${LC_APP}-${BE_APP}"
  local scenario_path="${scenario_dir}/scenario.json"
  mkdir -p "${scenario_dir}"
  write_hyperflux_scenario "${scenario_path}" "${scenario_name}" "${scenario_dir}" 1
  note "generated HyperFlux scenario: ${scenario_path}"
  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run complete: ${scenario_path}"
    return 0
  fi
  note "running HyperFlux LC+BE: LC guarantee=$(hf_lc_guaranteed_cores) max=${HF_LC_MAX_CORES} spin=${HF_LC_SPINNING_VCPUS}, BE guarantee=${HF_BE_GUARANTEED_CORES} max=${HF_BE_MAX_CORES} spin=${HF_BE_SPINNING_VCPUS}, VM core pool=8"

  local rc=0
  COLOCATION_SCENARIO_CONFIG="${scenario_path}" \
  COLOCATION_SCENARIO_NAME="${scenario_name}" \
  COLOCATION_RUN_MATRIX="${ACTUATION}:a" \
  COLOCATION_TPCH_Q1_BIN="$(tpch_be_bin)" \
  COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-10}" \
  COLOCATION_SNAPSHOT_ROOT="${scenario_dir}" \
  COLOCATION_SUMMARY_ROOT="${scenario_dir}" \
  COLOCATION_TIMEOUT_SECONDS="${COLOCATION_TIMEOUT_SECONDS:-900}" \
    "${REPO_ROOT}/scripts/run-colocation-scenario.sh" short || rc=$?

  if [[ "${rc}" -ne 0 ]]; then
    note "HyperFlux runner exited ${rc}; benchmark artifacts, if any, are under ${scenario_dir}"
    return "${rc}"
  fi
}

run_hyperflux_alone() {
  phase_split

  local scenario_name="mini-colocation-${LC_APP}-alone"
  local scenario_dir="${OUT_ROOT}/hyperflux-alone-${LC_APP}"
  local scenario_path="${scenario_dir}/scenario.json"
  mkdir -p "${scenario_dir}"
  write_hyperflux_scenario "${scenario_path}" "${scenario_name}" "${scenario_dir}" 0
  note "generated HyperFlux-alone scenario: ${scenario_path}"
  if [[ "${DRY_RUN}" == "1" ]]; then
    note "dry-run complete: ${scenario_path}"
    return 0
  fi
  note "running HyperFlux LC alone: LC guarantee=$(hf_lc_guaranteed_cores) max=${HF_LC_MAX_CORES} spin=${HF_LC_SPINNING_VCPUS}, VM core pool=8"

  local rc=0
  COLOCATION_SCENARIO_CONFIG="${scenario_path}" \
  COLOCATION_SCENARIO_NAME="${scenario_name}" \
  COLOCATION_RUN_MATRIX="${ACTUATION}:a" \
  COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-10}" \
  COLOCATION_SNAPSHOT_ROOT="${scenario_dir}" \
  COLOCATION_SUMMARY_ROOT="${scenario_dir}" \
  COLOCATION_TIMEOUT_SECONDS="${COLOCATION_TIMEOUT_SECONDS:-900}" \
    "${REPO_ROOT}/scripts/run-colocation-scenario.sh" short || rc=$?

  if [[ "${rc}" -ne 0 ]]; then
    note "HyperFlux-alone runner exited ${rc}; benchmark artifacts, if any, are under ${scenario_dir}"
    return "${rc}"
  fi
}

phase_split
write_manifest "${OUT_ROOT}/run.env"

if [[ "${DRY_RUN}" == "1" && ( "${MODE}" == "fc-alone" || "${MODE}" == "ch-alone" ) ]]; then
  note "dry-run complete: ${OUT_ROOT}/run.env"
  exit 0
fi

case "${MODE}" in
  fc-alone) run_fc_alone ;;
  ch-alone) run_ch_alone ;;
  fc-static) run_fc_static ;;
  ch-static) run_ch_static ;;
  hyperflux-alone) run_hyperflux_alone ;;
  hyperflux) run_hyperflux ;;
esac

note "result root: ${OUT_ROOT}"
