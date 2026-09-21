#!/usr/bin/env bash
# Measure HyperFlux vCPU schedule/deschedule latency through Fluxion.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/../lib/common.sh"

# shellcheck disable=SC2034 # consumed by sourced hotplug-common.sh helpers
HOTPLUG_LOG_PREFIX="[core-realloc][hyperflux]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"

trap bench_cleanup EXIT

ITERATIONS="${ITERATIONS:-100}"
WARMUP_ITERATIONS="${WARMUP_ITERATIONS:-5}"
VCPUS="${VCPUS:-1}"
TARGET_VCPU="${TARGET_VCPU:-0}"
SPINNING_VCPUS="${SPINNING_VCPUS:-1}"
MEMORY_MB="${MEMORY_MB:-64}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-10}"
SETTLE_US="${SETTLE_US:-0}"
PROGRESS_EVERY="${PROGRESS_EVERY:-50}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
ACTUATION_BACKEND="${ACTUATION_BACKEND:-kflux}"
WORKLOAD="${WORKLOAD:-non-yielding}"
BENCH_CARGO_TARGET_DIR="${BENCH_CARGO_TARGET_DIR:-${REPO_ROOT}/hyperflux/target/bench-core-realloc-hyperflux}"

case "${WORKLOAD}" in
  yielding) GUEST_EXAMPLE=park_timing_probe ;;
  non-yielding)
    GUEST_EXAMPLE=forced_preempt_probe
    # One busy worker cannot establish a non-yielding workload on extra vCPUs.
    [[ "${VCPUS}" == 1 && "${TARGET_VCPU}" == 0 ]] || \
      hotplug_die "non-yielding requires VCPUS=1 TARGET_VCPU=0"
    ;;
  *) hotplug_die "WORKLOAD must be yielding or non-yielding" ;;
esac

case "${ACTUATION_BACKEND}" in
  affinity|kflux)
    ;;
  *)
    hotplug_die "ACTUATION_BACKEND must be kflux or affinity"
    ;;
esac

if [[ -z "${LOAD_KFLUX+x}" ]]; then
  if [[ "${ACTUATION_BACKEND}" == "affinity" ]]; then
    LOAD_KFLUX=0
  else
    LOAD_KFLUX=1
  fi
fi

RUN_TS="$(date -u +%Y%m%dT%H%M%SZ)"
BACKEND_LABEL="${BACKEND_LABEL:-hyperflux-${ACTUATION_BACKEND}-${WORKLOAD}}"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/core-realloc/${BACKEND_LABEL}-${RUN_TS}}"
FLUXION_SOCKET="${FLUXION_SOCKET:-${OUT_ROOT}/fluxion.sock}"
HF_CTL="${HF_CTL:-$(bench_hfctl_bin)}"
PROBE_BINARY="${PROBE_BINARY:-${REPO_ROOT}/hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/${GUEST_EXAMPLE}}"
SAMPLES_CSV="${OUT_ROOT}/samples.csv"
SUMMARY_CSV="${OUT_ROOT}/summary.csv"

hotplug_require_cmd python3 "install python3"
mkdir -p "${OUT_ROOT}"

write_run_env() {
  {
    printf 'backend=%s\n' "${BACKEND_LABEL}"
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'fluxion_socket=%s\n' "${FLUXION_SOCKET}"
    printf 'actuation_backend=%s\n' "${ACTUATION_BACKEND}"
    printf 'load_kflux=%s\n' "${LOAD_KFLUX}"
    printf 'probe_binary=%s\n' "${PROBE_BINARY}"
    printf 'workload=%s\n' "${WORKLOAD}"
    printf 'guest_example=%s\n' "${GUEST_EXAMPLE}"
    printf 'measurement_contract=host-schedule-deschedule-v1\n'
    printf 'iterations=%s\n' "${ITERATIONS}"
    printf 'warmup_iterations=%s\n' "${WARMUP_ITERATIONS}"
    printf 'vcpus=%s\n' "${VCPUS}"
    printf 'target_vcpu=%s\n' "${TARGET_VCPU}"
    printf 'spinning_vcpus=%s\n' "${SPINNING_VCPUS}"
    printf 'memory_mb=%s\n' "${MEMORY_MB}"
    printf 'timeout_seconds=%s\n' "${TIMEOUT_SECONDS}"
    printf 'settle_us=%s\n' "${SETTLE_US}"
    printf 'progress_every=%s\n' "${PROGRESS_EVERY}"
    printf 'timing_source=fluxion_dataplane_host_tsc_fence\n'
    printf 'socket_roundtrip_excluded=1\n'
    printf 'operation_mapping=remove:deschedule,add:schedule\n'
    printf 'bench_cargo_target_dir=%s\n' "${BENCH_CARGO_TARGET_DIR}"
    printf 'git_commit=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo unknown)"
    printf 'hostname=%s\n' "$(hostname)"
    printf 'kernel=%s\n' "$(uname -r)"
    printf 'date_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [[ -n "${FLUXION_ALLOWED_CORES:-}" ]]; then
      printf 'fluxion_allowed_cores=%s\n' "${FLUXION_ALLOWED_CORES}"
    fi
    if [[ -n "${BOOT_CORE:-}" ]]; then
      printf 'boot_core=%s\n' "${BOOT_CORE}"
    fi
    if [[ -n "${WAKE_CORE:-}" ]]; then
      printf 'wake_core=%s\n' "${WAKE_CORE}"
    fi
  } >"${OUT_ROOT}/run.env"
}

if [[ "${SKIP_BUILD}" != "1" ]]; then
  hotplug_note "building Fluxion, hf-ctl, and ${GUEST_EXAMPLE}"
  build_cargo_binary fluxion
  build_cargo_binary hf-ctl
  build_guest_binary "${GUEST_EXAMPLE}"
else
  hotplug_note "skipping build (SKIP_BUILD=1)"
fi

[[ -x "${HF_CTL}" ]] || hotplug_die "hf-ctl not found at ${HF_CTL}; run without SKIP_BUILD=1 or set HF_CTL"
[[ -r "${PROBE_BINARY}" ]] || hotplug_die "${GUEST_EXAMPLE} not found at ${PROBE_BINARY}; run without SKIP_BUILD=1 or set PROBE_BINARY"

export HF_DISABLE_WARM_POOL=1
export BENCH_EXPECT_WARM_POOL=disabled
export FLUXION_ACTUATION_BACKEND="${ACTUATION_BACKEND}"

if [[ "${SKIP_SETUP}" != "1" ]]; then
  hotplug_note "setting up Fluxion infrastructure (backend=${ACTUATION_BACKEND})"
  if [[ "${LOAD_KFLUX}" == "1" ]]; then
    ensure_kflux
  fi
  ensure_fluxion
else
  hotplug_note "skipping setup (SKIP_SETUP=1)"
  if [[ "${ACTUATION_BACKEND}" == "kflux" ]]; then
    require_kflux
  fi
  require_fluxion
fi

write_run_env

client_args=(
  --socket "${FLUXION_SOCKET}"
  --probe "${PROBE_BINARY}"
  --workload "${WORKLOAD}"
  --out-root "${OUT_ROOT}"
  --backend "${BACKEND_LABEL}"
  --iterations "${ITERATIONS}"
  --warmup-iterations "${WARMUP_ITERATIONS}"
  --vcpus "${VCPUS}"
  --memory-mb "${MEMORY_MB}"
  --spinning-vcpus "${SPINNING_VCPUS}"
  --target-vcpu "${TARGET_VCPU}"
  --timeout-seconds "${TIMEOUT_SECONDS}"
  --settle-us "${SETTLE_US}"
  --progress-every "${PROGRESS_EVERY}"
)

if [[ -n "${BOOT_CORE:-}" ]]; then
  client_args+=(--boot-core "${BOOT_CORE}")
fi
if [[ -n "${WAKE_CORE:-}" ]]; then
  client_args+=(--wake-core "${WAKE_CORE}")
fi
if [[ "${KEEP_VM:-0}" == "1" ]]; then
  client_args+=(--keep-vm)
fi

hotplug_note "running ${WORKLOAD} schedule/deschedule loop: iterations=${ITERATIONS} warmup=${WARMUP_ITERATIONS}"
python3 "${SCRIPT_DIR}/scripts/hyperflux-core-alloc-client.py" "${client_args[@]}"

python3 "${SCRIPT_DIR}/scripts/summarize-hotplug.py" "${SAMPLES_CSV}" >"${SUMMARY_CSV}"
hotplug_note "samples: ${SAMPLES_CSV}"
hotplug_note "summary: ${SUMMARY_CSV}"
sed 's/^/[core-realloc][hyperflux][summary] /' "${SUMMARY_CSV}" >&2
