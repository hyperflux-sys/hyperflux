#!/usr/bin/env bash
# uthread-spawn/run.sh — Measure uThread spawn latency under cold/warm_fast/warm_slow tcache states
# Usage: bash bench/uthread-spawn/run.sh
# Environment variables:
#   MEASUREMENT_COUNT=1000 (for documentation only; probe uses compiled-in count)
#   MEMORY_MB=32
#   SKIP_BUILD=0
#   SKIP_SETUP=0

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../lib/common.sh
source "${SCRIPT_DIR}/../lib/common.sh"

HF_CTL="$(bench_hfctl_bin)"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
RESULTS_DIR="${REPO_ROOT}/results/uthread-spawn/${TIMESTAMP}"
VCPUS=1
MEMORY_MB="${MEMORY_MB:-32}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
CONFIGS=("cold" "warm_fast" "warm_slow")

mkdir -p "${RESULTS_DIR}"

# Log everything
exec > >(tee "${RESULTS_DIR}/run.log") 2>&1

trap bench_cleanup EXIT

# Phase 1: Build
if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
    echo "[bench] Building fluxion and hf-ctl..."
    build_cargo_binary fluxion
    build_cargo_binary hf-ctl
    echo "[bench] Building probe binaries..."
    for config in "${CONFIGS[@]}"; do
        (cd "${REPO_ROOT}/hyperflux/hyperflux-guest-apps/uthread_spawn_probe_${config}" && cargo build --release 2>&1) || {
            echo "[bench][error] Failed to build uthread_spawn_probe_${config}" >&2
            exit 1
        }
    done
fi

# Phase 2: Setup
if [[ "${SKIP_SETUP:-0}" != "1" ]]; then
    ensure_kflux
    ensure_fluxion
fi

# Pre-flight: rdtsc passthrough check
require_rdtsc_passthrough || {
    echo "[bench][error] rdtsc passthrough check failed. Aborting." >&2
    exit 1
}

# Environment warnings (informational only)
GOVERNOR=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "unknown")
if [[ "${GOVERNOR}" != "performance" ]]; then
    echo "[bench][warn] CPU governor is '${GOVERNOR}' (not 'performance'). Results may be noisy."
fi
NO_TURBO=$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo "unknown")
if [[ "${NO_TURBO}" == "0" ]]; then
    echo "[bench][warn] Turbo boost is enabled. Consider 'echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo' for stability."
fi

wait_for_spawn_probes() {
    local vm_id="$1"
    local max_wait=1200
    local elapsed=0
    while [[ ${elapsed} -lt ${max_wait} ]]; do
        local json
        json=$("${HF_CTL}" --socket "${FLUXION_SOCKET}" bench-metrics --vm "${vm_id}" 2>&1 | tail -n +2) || true
        if [[ -n "${json}" ]]; then
            local count
            count=$(echo "${json}" | jq '.vcpus[0].probes | map(select(.probe_id >= 32768 and .probe_id <= 32785)) | length' 2>/dev/null || echo "0")
            if [[ "${count}" -ge 16 ]]; then
                echo "${json}"
                return 0
            fi
        fi
        sleep 0.1
        elapsed=$((elapsed + 1))
    done
    echo "[bench][error] Timed out waiting for probe completion (vm_id=${vm_id})" >&2
    return 1
}

declare -A RAW_JSON
for config in "${CONFIGS[@]}"; do
    echo "[bench] Running config: ${config}"
    PROBE="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/uthread_spawn_probe_${config}/target/x86_64-unknown-none/release/uthread_spawn_probe_${config}"

    raw_out=$("${HF_CTL}" --socket "${FLUXION_SOCKET}" create --max-cores "${VCPUS}" --memory "${MEMORY_MB}" --autostart 2>&1)
    vm_id=$(echo "${raw_out}" | grep -oP '\d+' | head -1)

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot --vm "${vm_id}" --elf "${PROBE}" >/dev/null 2>&1

    metrics_json=$(wait_for_spawn_probes "${vm_id}")
    echo "${metrics_json}" > "${RESULTS_DIR}/raw_${config}.json"
    RAW_JSON[${config}]="${metrics_json}"

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || true
    echo "[bench] Config ${config} done."
done

# Phase 4: Aggregate
echo "[bench] Aggregating results..."
HEADER="config,metric,min,p50,p90,p99,max,baseline_overhead"
echo "${HEADER}" > "${RESULTS_DIR}/aggregated.csv"

# Probe ID mapping (decimal)
# BASELINE=32768
# CALL: MIN=32769, P50=32770, P90=32771, P99=32772, MAX=32773
# TO_ENTRY: MIN=32774, P50=32775, P90=32776, P99=32777, MAX=32778
# JOIN_RT: MIN=32779, P50=32780, P90=32781, P99=32782, MAX=32783

extract_probe_value() {
    local json="$1"
    local probe_id="$2"
    echo "${json}" | jq --argjson pid "${probe_id}" '.vcpus[0].probes | map(select(.probe_id == $pid)) | .[0].guest_tsc // 0'
}

METRICS=("spawn_call" "spawn_to_entry" "spawn_join_roundtrip")
declare -A METRIC_IDS_MIN=([spawn_call]=32769 [spawn_to_entry]=32774 [spawn_join_roundtrip]=32779)
declare -A METRIC_IDS_P50=([spawn_call]=32770 [spawn_to_entry]=32775 [spawn_join_roundtrip]=32780)
declare -A METRIC_IDS_P90=([spawn_call]=32771 [spawn_to_entry]=32776 [spawn_join_roundtrip]=32781)
declare -A METRIC_IDS_P99=([spawn_call]=32772 [spawn_to_entry]=32777 [spawn_join_roundtrip]=32782)
declare -A METRIC_IDS_MAX=([spawn_call]=32773 [spawn_to_entry]=32778 [spawn_join_roundtrip]=32783)

declare -A BASELINE_OVERHEAD_BY_CONFIG

for config in "${CONFIGS[@]}"; do
    json="${RAW_JSON[${config}]}"
    baseline=$(extract_probe_value "${json}" 32768)
    BASELINE_OVERHEAD_BY_CONFIG[${config}]="${baseline}"
    for metric in "${METRICS[@]}"; do
        min=$(extract_probe_value "${json}" "${METRIC_IDS_MIN[${metric}]}")
        p50=$(extract_probe_value "${json}" "${METRIC_IDS_P50[${metric}]}")
        p90=$(extract_probe_value "${json}" "${METRIC_IDS_P90[${metric}]}")
        p99=$(extract_probe_value "${json}" "${METRIC_IDS_P99[${metric}]}")
        max=$(extract_probe_value "${json}" "${METRIC_IDS_MAX[${metric}]}")
        echo "${config},${metric},${min},${p50},${p90},${p99},${max},${baseline}" >> "${RESULTS_DIR}/aggregated.csv"
    done
done

# Metadata
{
    echo "VCPUS=${VCPUS}"
    echo "MEMORY_MB=${MEMORY_MB}"
    echo "GIT_COMMIT=$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo 'unknown')"
    echo "HOSTNAME=$(hostname)"
    echo "KERNEL=$(uname -r)"
    echo "DATE_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "GOVERNOR=${GOVERNOR:-unknown}"
    echo "NO_TURBO=${NO_TURBO:-unknown}"
} > "${RESULTS_DIR}/metadata.env"

# Phase 5: Sanity validation
echo "[bench] Running sanity checks..."
SANITY_PASS=0

# Helper: get value from csv
csv_val() {
    local config="$1" metric="$2" col="$3"
    grep "^${config},${metric}," "${RESULTS_DIR}/aggregated.csv" | cut -d',' -f"${col}"
}
# CSV columns: config=1,metric=2,min=3,p50=4,p90=5,p99=6,max=7,baseline=8

for config in "${CONFIGS[@]}"; do
    for metric in "${METRICS[@]}"; do
        min=$(csv_val "${config}" "${metric}" 3)
        p50=$(csv_val "${config}" "${metric}" 4)
        p90=$(csv_val "${config}" "${metric}" 5)
        p99=$(csv_val "${config}" "${metric}" 6)
        max=$(csv_val "${config}" "${metric}" 7)

        # Monotonicity check
        if [[ ${min} -le ${p50} ]] && [[ ${p50} -le ${p90} ]] && [[ ${p90} -le ${p99} ]] && [[ ${p99} -le ${max} ]]; then
            :
        else
            echo "[bench][warn] MONOTONICITY VIOLATION: ${config}.${metric} min=${min} p50=${p50} p90=${p90} p99=${p99} max=${max}" >&2
            SANITY_PASS=2
        fi

        # Sanity bound: 0 < p50 < 1_000_000
        if [[ ${p50} -le 0 ]] || [[ ${p50} -ge 1000000 ]]; then
            echo "[bench][warn] SANITY BOUND VIOLATION: ${config}.${metric} p50=${p50} not in (0, 1_000_000)" >&2
            SANITY_PASS=2
        fi
    done
done

# Config ordering check
for metric in "${METRICS[@]}"; do
    cold_p50=$(csv_val "cold" "${metric}" 4)
    slow_p50=$(csv_val "warm_slow" "${metric}" 4)
    fast_p50=$(csv_val "warm_fast" "${metric}" 4)
    if [[ ${cold_p50} -ge ${slow_p50} ]] && [[ ${slow_p50} -ge ${fast_p50} ]]; then
        :
    else
        echo "[bench][warn] CONFIG ORDERING VIOLATION: ${metric} cold=${cold_p50} warm_slow=${slow_p50} warm_fast=${fast_p50}" >&2
        SANITY_PASS=2
    fi
done

# Phase 6: Print summary
echo "[bench] Results in ${RESULTS_DIR}"
echo "[bench] aggregated.csv:"
cat "${RESULTS_DIR}/aggregated.csv"

echo "[bench] Sanity check: $([ ${SANITY_PASS} -eq 0 ] && echo PASS || echo WARN)"

exit ${SANITY_PASS}
