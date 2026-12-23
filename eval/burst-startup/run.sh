#!/usr/bin/env bash
# Measure a 5k HyperFlux hello-world one-shot startup burst and plot the CDF.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_PREFIX="[burst-startup]"

# shellcheck source=../../bench/lib/common.sh
source "${REPO_ROOT}/bench/lib/common.sh"
# shellcheck source=../../bench/lib/cpu-affinity.sh
source "${REPO_ROOT}/bench/lib/cpu-affinity.sh"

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
  eval/burst-startup/run.sh [options]

Options:
  --samples N             Measured VM starts for the CDF [default: 5000]
  --mode MODE             serial|concurrent [default: concurrent]
  --warmup N              Accepted warm samples discarded before CDF [default: 0 in concurrent, 50 in serial]
  --pool-prime N          Pre-measurement create/boot/destroy cycles [default: 0 in concurrent, 8 in serial]
  --concurrency N         kFlux dispatcher width; latency still starts at common issue time [default: 100]
  --client-thread-stack-kb N
                          Python client thread stack; 0 keeps Python default [default: 256]
  --cold-waiter-timeout-ms N
                          kFlux cold waiter readiness timeout for Fluxion [default: 10000]
  --accept-startup-mode M any|canonical-warm samples accepted into CDF [default: any]
  --vcpus N               vCPUs per hello VM [default: 1]
  --memory-mb N           Guest memory per VM [default: 32]
  --guaranteed-cores N    Guaranteed core floor per VM [default: 0 in concurrent, 1 in serial]
  --spinning-vcpus N      Guest spin floor per VM [default: 0]
  --service-cores LIST    Fluxion/helper core mask [default: 0,1,2]
  --control-core N        Fluxion control core [default: first service core]
  --dataplane-core N      Fluxion dataplane core [default: second service core]
  --net-core N            Core Fluxion keeps free of VMs [default: third service core]
  --vm-cores LIST         Physical core set for HyperFlux vCPUs [default: 3-10]
  --driver-cores LIST     Core set for the Python/hf-ctl driver [default: 11-last]
  --out-root DIR          Result directory [default: eval/burst-startup/results/<timestamp>]
  --boot-timeout SEC      Per-VM issue-to-ready timeout [default: 120]
  --poll-interval SEC     Metrics poll interval [default: 0.002]
  --command-timeout SEC   Per Fluxion JSON command timeout [default: 120]
  --fluxion-nofile N      Open-file limit for Fluxion/KVM burst [default: 1048576]
  --actuation MODE        HyperFlux actuation backend; only kflux is supported here [default: kflux]
  --socket PATH           Fluxion Unix socket [default: OUT_ROOT/fluxion.sock]
  --skip-build            Reuse existing fluxion, hf-ctl, and guest binaries
  --skip-setup            Reuse an existing Fluxion+kFlux setup
  --dry-run               Write manifest only; do not build, setup, or measure
  --help                  Show this help
EOF
}

first_core() {
  local list="$1"
  local first="${list%%,*}"
  first="${first%%-*}"
  printf '%s\n' "${first}"
}

nth_core() {
  local list="$1"
  local index="$2"
  python3 - "$list" "$index" <<'PY'
import sys

spec = sys.argv[1]
index = int(sys.argv[2])
cores = []
for part in spec.split(","):
    part = part.strip()
    if not part:
        continue
    if "-" in part:
        start, end = part.split("-", 1)
        cores.extend(range(int(start), int(end) + 1))
    else:
        cores.append(int(part))
if not cores:
    raise SystemExit(1)
print(cores[min(index, len(cores) - 1)])
PY
}

default_vm_cores() {
  local cpus="$1"
  if (( cpus >= 16 )); then
    local driver_count=$((cpus / 4))
    if (( driver_count < 4 )); then
      driver_count=4
    fi
    local vm_end=$((cpus - driver_count - 1))
    if (( vm_end < 3 )); then
      vm_end=3
    fi
    printf '3-%d\n' "${vm_end}"
  elif (( cpus >= 11 )); then
    printf '3-%d\n' "$((cpus - 5))"
  elif (( cpus >= 4 )); then
    printf '3-%d\n' "$((cpus - 1))"
  elif (( cpus >= 2 )); then
    printf '1\n'
  else
    printf '0\n'
  fi
}

default_driver_cores() {
  local cpus="$1"
  if (( cpus >= 16 )); then
    local driver_count=$((cpus / 4))
    if (( driver_count < 4 )); then
      driver_count=4
    fi
    printf '%d-%d\n' "$((cpus - driver_count))" "$((cpus - 1))"
  elif (( cpus >= 12 )); then
    printf '%d-%d\n' "$((cpus - 4))" "$((cpus - 1))"
  elif (( cpus >= 4 )); then
    printf '3-%d\n' "$((cpus - 1))"
  else
    printf '%s\n' "$(default_vm_cores "${cpus}")"
  fi
}

CPU_COUNT="$(nproc)"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"

SAMPLES="${BURST_STARTUP_SAMPLES:-5000}"
WARMUP="${BURST_STARTUP_WARMUP:-}"
POOL_PRIME="${BURST_STARTUP_POOL_PRIME:-}"
MODE="${BURST_STARTUP_MODE:-concurrent}"
CONCURRENCY="${BURST_STARTUP_CONCURRENCY:-}"
CLIENT_THREAD_STACK_KB="${BURST_STARTUP_CLIENT_THREAD_STACK_KB:-256}"
KFLUX_COLD_WAITER_TIMEOUT_MS="${BURST_STARTUP_KFLUX_COLD_WAITER_TIMEOUT_MS:-10000}"
ACCEPT_STARTUP_MODE="${BURST_STARTUP_ACCEPT_STARTUP_MODE:-any}"
VCPUS="${BURST_STARTUP_VCPUS:-1}"
MEMORY_MB="${BURST_STARTUP_MEMORY_MB:-32}"
GUARANTEED_CORES="${BURST_STARTUP_GUARANTEED_CORES:-}"
SPINNING_VCPUS="${BURST_STARTUP_SPINNING_VCPUS:-0}"
SERVICE_CORES="${BURST_STARTUP_SERVICE_CORES:-0,1,2}"
VM_CORES="${BURST_STARTUP_VM_CORES:-$(default_vm_cores "${CPU_COUNT}")}"
DRIVER_CORES="${BURST_STARTUP_DRIVER_CORES:-$(default_driver_cores "${CPU_COUNT}")}"
CONTROL_CORE="${BURST_STARTUP_CONTROL_CORE:-}"
DATAPLANE_CORE="${BURST_STARTUP_DATAPLANE_CORE:-}"
NET_CORE="${BURST_STARTUP_NET_CORE:-}"
OUT_ROOT=""
BOOT_TIMEOUT_S="${BURST_STARTUP_BOOT_TIMEOUT_S:-}"
POLL_INTERVAL_S="${BURST_STARTUP_POLL_INTERVAL_S:-0.002}"
COMMAND_TIMEOUT_S="${BURST_STARTUP_COMMAND_TIMEOUT_S:-120}"
FLUXION_NOFILE="${BURST_STARTUP_FLUXION_NOFILE:-1048576}"
ACTUATION="${BURST_STARTUP_ACTUATION:-kflux}"
FLUXION_SOCKET_ARG=""
SKIP_BUILD=0
SKIP_SETUP=0
DRY_RUN=0

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --samples) SAMPLES="${2:-}"; shift 2 ;;
    --warmup) WARMUP="${2:-}"; shift 2 ;;
    --pool-prime) POOL_PRIME="${2:-}"; shift 2 ;;
    --mode) MODE="${2:-}"; shift 2 ;;
    --concurrency) CONCURRENCY="${2:-}"; shift 2 ;;
    --client-thread-stack-kb) CLIENT_THREAD_STACK_KB="${2:-}"; shift 2 ;;
    --cold-waiter-timeout-ms) KFLUX_COLD_WAITER_TIMEOUT_MS="${2:-}"; shift 2 ;;
    --accept-startup-mode) ACCEPT_STARTUP_MODE="${2:-}"; shift 2 ;;
    --vcpus) VCPUS="${2:-}"; shift 2 ;;
    --memory-mb) MEMORY_MB="${2:-}"; shift 2 ;;
    --guaranteed-cores) GUARANTEED_CORES="${2:-}"; shift 2 ;;
    --spinning-vcpus) SPINNING_VCPUS="${2:-}"; shift 2 ;;
    --service-cores) SERVICE_CORES="${2:-}"; shift 2 ;;
    --control-core) CONTROL_CORE="${2:-}"; shift 2 ;;
    --dataplane-core) DATAPLANE_CORE="${2:-}"; shift 2 ;;
    --net-core) NET_CORE="${2:-}"; shift 2 ;;
    --vm-cores) VM_CORES="${2:-}"; shift 2 ;;
    --driver-cores) DRIVER_CORES="${2:-}"; shift 2 ;;
    --out-root) OUT_ROOT="${2:-}"; shift 2 ;;
    --boot-timeout) BOOT_TIMEOUT_S="${2:-}"; shift 2 ;;
    --poll-interval) POLL_INTERVAL_S="${2:-}"; shift 2 ;;
    --command-timeout) COMMAND_TIMEOUT_S="${2:-}"; shift 2 ;;
    --fluxion-nofile) FLUXION_NOFILE="${2:-}"; shift 2 ;;
    --actuation) ACTUATION="${2:-}"; shift 2 ;;
    --socket) FLUXION_SOCKET_ARG="${2:-}"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --skip-setup) SKIP_SETUP=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) die "unknown argument '$1' (use --help)" ;;
  esac
done

case "${MODE}" in
  serial|concurrent) ;;
  *) die "--mode must be serial or concurrent" ;;
esac
case "${ACCEPT_STARTUP_MODE}" in
  any|canonical-warm) ;;
  *) die "--accept-startup-mode must be any or canonical-warm" ;;
esac
CONCURRENCY="${CONCURRENCY:-100}"
if (( CONCURRENCY > SAMPLES )); then
  CONCURRENCY="${SAMPLES}"
fi
if [[ -z "${WARMUP}" ]]; then
  if [[ "${MODE}" == "concurrent" ]]; then
    WARMUP=0
  else
    WARMUP=50
  fi
fi
if [[ -z "${POOL_PRIME}" ]]; then
  if [[ "${MODE}" == "concurrent" ]]; then
    POOL_PRIME=0
  else
    POOL_PRIME=8
  fi
fi
if [[ -z "${GUARANTEED_CORES}" ]]; then
  if [[ "${MODE}" == "concurrent" ]]; then
    GUARANTEED_CORES=0
  else
    GUARANTEED_CORES=1
  fi
fi
if [[ -z "${BOOT_TIMEOUT_S}" ]]; then
  BOOT_TIMEOUT_S=120
fi

for value in "${SAMPLES}" "${WARMUP}" "${POOL_PRIME}" "${VCPUS}" "${MEMORY_MB}" \
  "${GUARANTEED_CORES}" "${SPINNING_VCPUS}" "${CONCURRENCY}" "${CLIENT_THREAD_STACK_KB}" \
  "${FLUXION_NOFILE}" "${KFLUX_COLD_WAITER_TIMEOUT_MS}"; do
  [[ "${value}" =~ ^[0-9]+$ ]] || die "numeric options must be integers; got '${value}'"
done
(( SAMPLES > 0 )) || die "--samples must be positive"
(( CONCURRENCY > 0 )) || die "--concurrency must be positive"
(( VCPUS > 0 )) || die "--vcpus must be positive"
(( MEMORY_MB > 0 )) || die "--memory-mb must be positive"
case "${ACTUATION}" in
  kflux) ;;
  *) die "burst-startup is kFlux-only; --actuation must be kflux" ;;
esac

bench_require_client_cpus --driver-cores "${DRIVER_CORES}"
CONTROL_CORE="${CONTROL_CORE:-$(nth_core "${SERVICE_CORES}" 0)}"
DATAPLANE_CORE="${DATAPLANE_CORE:-$(nth_core "${SERVICE_CORES}" 1)}"
NET_CORE="${NET_CORE:-$(nth_core "${SERVICE_CORES}" 2)}"
OUT_ROOT="${OUT_ROOT:-${SCRIPT_DIR}/results/${STAMP}}"
FLUXION_SOCKET="${FLUXION_SOCKET_ARG:-${OUT_ROOT}/fluxion.sock}"
BENCH_CARGO_TARGET_DIR="${BENCH_CARGO_TARGET_DIR:-${REPO_ROOT}/hyperflux/target/bench-burst-startup}"
export FLUXION_SOCKET BENCH_CARGO_TARGET_DIR

HF_CTL="${HF_CTL:-$(bench_hfctl_bin)}"
FLUXION_BIN="$(bench_fluxion_bin)"
PROBE_BINARY="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/startup_latency_probe/target/x86_64-unknown-none/release/startup_latency_probe"

mkdir -p "${OUT_ROOT}"

write_run_env() {
  cat >"${OUT_ROOT}/run.env" <<EOF
suite=burst-startup
mode=${MODE}
samples=${SAMPLES}
warmup=${WARMUP}
pool_prime=${POOL_PRIME}
concurrency=${CONCURRENCY}
client_thread_stack_kb=${CLIENT_THREAD_STACK_KB}
kflux_cold_waiter_timeout_ms=${KFLUX_COLD_WAITER_TIMEOUT_MS}
accept_startup_mode=${ACCEPT_STARTUP_MODE}
vcpus=${VCPUS}
memory_mb=${MEMORY_MB}
guaranteed_cores=${GUARANTEED_CORES}
spinning_vcpus=${SPINNING_VCPUS}
actuation=${ACTUATION}
service_cores=${SERVICE_CORES}
control_core=${CONTROL_CORE}
dataplane_core=${DATAPLANE_CORE}
net_core=${NET_CORE}
vm_cores=${VM_CORES}
driver_cores=${DRIVER_CORES}
boot_timeout_s=${BOOT_TIMEOUT_S}
poll_interval_s=${POLL_INTERVAL_S}
command_timeout_s=${COMMAND_TIMEOUT_S}
fluxion_nofile=${FLUXION_NOFILE}
socket=${FLUXION_SOCKET}
out_root=${OUT_ROOT}
bench_cargo_target_dir=${BENCH_CARGO_TARGET_DIR}
hf_ctl=${HF_CTL}
probe_binary=${PROBE_BINARY}
skip_build=${SKIP_BUILD}
skip_setup=${SKIP_SETUP}
dry_run=${DRY_RUN}
warm_pool_expected=enabled
feature_flags=lazy-mem-default
startup_admission_profile=1
fluxion_vcpu_thread_stack_kb=${FLUXION_VCPU_THREAD_STACK_KB:-256}
EOF
}

write_run_env

if [[ "${DRY_RUN}" -eq 1 ]]; then
  note "dry-run wrote ${OUT_ROOT}/run.env"
  exit 0
fi

trap bench_cleanup EXIT

if [[ "${SKIP_BUILD}" -ne 1 ]]; then
  note "building Fluxion, hf-ctl, and startup probe"
  build_cargo_binary fluxion
  build_cargo_binary hf-ctl
  build_guest_binary startup_latency_probe
else
  note "skipping build"
fi

[[ -x "${HF_CTL}" ]] || die "hf-ctl not executable at ${HF_CTL}"
[[ -x "${FLUXION_BIN}" ]] || die "fluxion not executable at ${FLUXION_BIN}"
[[ -f "${PROBE_BINARY}" ]] || die "startup probe not found at ${PROBE_BINARY}"

if [[ "${SKIP_SETUP}" -ne 1 ]]; then
  note "setting up kFlux and Fluxion for warm-pool burst startup"
  unset HF_DISABLE_WARM_POOL || true
  export FLUXION_VCPU_THREAD_STACK_KB="${FLUXION_VCPU_THREAD_STACK_KB:-256}"
  export FLUXION_COLD_KFLUX_WAITER_TIMEOUT_MS="${KFLUX_COLD_WAITER_TIMEOUT_MS}"
  export BENCH_EXPECT_WARM_POOL=enabled
  export FLUXION_STARTUP_ADMISSION_PROFILE=1
  ensure_kflux

  rm -f "${FLUXION_SOCKET}"
  fluxion_log="${OUT_ROOT}/fluxion.log"
  fluxion_cmd=(
    "${FLUXION_BIN}"
    --socket "${FLUXION_SOCKET}"
    --actuation-backend "${ACTUATION}"
    --allowed-cores "${VM_CORES}"
    --control-core "${CONTROL_CORE}"
    --dataplane-core "${DATAPLANE_CORE}"
    --net-core "${NET_CORE}"
  )
  if command -v taskset >/dev/null 2>&1 && [[ -n "${SERVICE_CORES}" ]]; then
    fluxion_cmd=(taskset -c "${SERVICE_CORES}" "${fluxion_cmd[@]}")
  fi
  if command -v prlimit >/dev/null 2>&1 && [[ "${FLUXION_NOFILE}" -gt 0 ]]; then
    fluxion_cmd=(prlimit --nofile="${FLUXION_NOFILE}:${FLUXION_NOFILE}" "${fluxion_cmd[@]}")
  fi

  note "starting Fluxion: ${fluxion_cmd[*]}"
  sudo --preserve-env=HF_DISABLE_WARM_POOL,FLUXION_VCPU_THREAD_STACK_KB,FLUXION_COLD_KFLUX_WAITER_TIMEOUT_MS,FLUXION_STARTUP_ADMISSION_PROFILE,RUST_LOG \
    "${fluxion_cmd[@]}" >"${fluxion_log}" 2>&1 &
  BENCH_FLUXION_PID=$!

  retries=100
  while [[ "${retries}" -gt 0 ]]; do
    if _fluxion_is_alive "${FLUXION_SOCKET}"; then
      ensure_fluxion_mode_matches "${FLUXION_SOCKET}" "${HF_CTL}"
      note "Fluxion ready on ${FLUXION_SOCKET}"
      break
    fi
    if ! kill -0 "${BENCH_FLUXION_PID}" 2>/dev/null; then
      tail -200 "${fluxion_log}" >&2 || true
      die "Fluxion exited before socket was ready"
    fi
    sleep 0.1
    retries=$((retries - 1))
  done
  [[ "${retries}" -gt 0 ]] || {
    tail -200 "${fluxion_log}" >&2 || true
    die "Fluxion did not become ready on ${FLUXION_SOCKET}"
  }
else
  note "skipping setup; validating existing kFlux and warm-pool Fluxion"
  unset HF_DISABLE_WARM_POOL || true
  export FLUXION_VCPU_THREAD_STACK_KB="${FLUXION_VCPU_THREAD_STACK_KB:-256}"
  export FLUXION_COLD_KFLUX_WAITER_TIMEOUT_MS="${KFLUX_COLD_WAITER_TIMEOUT_MS}"
  export BENCH_EXPECT_WARM_POOL=enabled
  require_kflux
  require_fluxion
fi

driver_cmd=(
  python3 "${SCRIPT_DIR}/scripts/run-burst.py"
  --hf-ctl "${HF_CTL}"
  --socket "${FLUXION_SOCKET}"
  --elf "${PROBE_BINARY}"
  --out-dir "${OUT_ROOT}"
  --samples "${SAMPLES}"
  --warmup "${WARMUP}"
  --pool-prime "${POOL_PRIME}"
  --mode "${MODE}"
  --concurrency "${CONCURRENCY}"
  --client-thread-stack-kb "${CLIENT_THREAD_STACK_KB}"
  --accept-startup-mode "${ACCEPT_STARTUP_MODE}"
  --vcpus "${VCPUS}"
  --memory-mb "${MEMORY_MB}"
  --guaranteed-cores "${GUARANTEED_CORES}"
  --spinning-vcpus "${SPINNING_VCPUS}"
  --allowed-cores "${VM_CORES}"
  --boot-timeout "${BOOT_TIMEOUT_S}"
  --poll-interval "${POLL_INTERVAL_S}"
  --command-timeout "${COMMAND_TIMEOUT_S}"
)
if command -v taskset >/dev/null 2>&1 && [[ -n "${DRIVER_CORES}" ]]; then
  driver_cmd=(taskset -c "${DRIVER_CORES}" "${driver_cmd[@]}")
fi

note "running ${SAMPLES} measured VM starts after ${WARMUP} warmup samples (mode=${MODE}, concurrency=${CONCURRENCY})"
"${driver_cmd[@]}"

note "plotting CDF"
python3 "${SCRIPT_DIR}/scripts/plot-cdf.py" \
  --samples "${OUT_ROOT}/samples.csv" \
  --out-dir "${OUT_ROOT}" \
  --title "HyperFlux hello one-shot issue-to-ready startup (${SAMPLES} VMs)" \
  --x-label "Issue-to-ready latency (us)"

note "done: ${OUT_ROOT}"
