#!/usr/bin/env bash
# thread-spawn/hyperflux/run.sh — Measure HyperFlux uThread spawn latency.
# Usage: bash bench/thread-spawn/hyperflux/run.sh
# Environment variables:
#   MEMORY_MB=32
#   SKIP_BUILD=0
#   SKIP_SETUP=0

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=bench/lib/common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/../../lib/common.sh"

HF_CTL="$(bench_hfctl_bin)"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
RESULTS_DIR="${REPO_ROOT}/results/thread-spawn/hyperflux/${TIMESTAMP}"
VCPUS=1
MEMORY_MB="${MEMORY_MB:-32}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
PROBE_NAME="uthread_spawn_probe"
PROBE_PATH="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/${PROBE_NAME}/target/x86_64-unknown-none/release/${PROBE_NAME}"

METRICS=("spawn_call" "spawn_to_entry" "spawn_join_roundtrip")
SPAWN_KINDS=("joinable" "detached")
FIRST_N_COUNT=32

PROBE_BASELINE=32768
PROBE_STATE_FAIL=32784
PROBE_NO_RDTSCP=32785
PROBE_DONE=32786
PROBE_TCACHE_INITIAL=32787
PROBE_TCACHE_AFTER_PREP=32788
PROBE_TCACHE_AFTER_WARMUP=32789
PROBE_TCACHE_AFTER_MEASURE=32790

declare -A METRIC_IDS_MIN=([spawn_call]=32769 [spawn_to_entry]=32774 [spawn_join_roundtrip]=32779)
declare -A METRIC_IDS_P50=([spawn_call]=32770 [spawn_to_entry]=32775 [spawn_join_roundtrip]=32780)
declare -A METRIC_IDS_P90=([spawn_call]=32771 [spawn_to_entry]=32776 [spawn_join_roundtrip]=32781)
declare -A METRIC_IDS_P99=([spawn_call]=32772 [spawn_to_entry]=32777 [spawn_join_roundtrip]=32782)
declare -A METRIC_IDS_MAX=([spawn_call]=32773 [spawn_to_entry]=32778 [spawn_join_roundtrip]=32783)
declare -A FIRST_N_BASE=([spawn_call]=32800 [spawn_to_entry]=32832 [spawn_join_roundtrip]=32864)

mkdir -p "${RESULTS_DIR}"

# Log everything.
exec > >(tee "${RESULTS_DIR}/run.log") 2>&1

trap bench_cleanup EXIT

if [[ "${SKIP_BUILD}" != "1" ]]; then
    echo "[bench] Building fluxion and hf-ctl..."
    build_cargo_binary fluxion
    build_cargo_binary hf-ctl
    echo "[bench] Building ${PROBE_NAME}..."
    build_guest_binary "${PROBE_NAME}"
fi

if [[ "${SKIP_SETUP}" != "1" ]]; then
    ensure_kflux
    ensure_fluxion
fi

require_rdtsc_passthrough || {
    echo "[bench][error] rdtsc passthrough check failed. Aborting." >&2
    exit 1
}
TSC_KHZ="$(detect_tsc_khz)"
HOST_TSC_FREQ_HZ="$((TSC_KHZ * 1000))"

GOVERNOR=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo "unknown")
if [[ "${GOVERNOR}" != "performance" ]]; then
    echo "[bench][warn] CPU governor is '${GOVERNOR}' (not 'performance'). Results may be noisy."
fi
NO_TURBO=$(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo "unknown")
if [[ "${NO_TURBO}" == "0" ]]; then
    echo "[bench][warn] Turbo boost is enabled. Consider 'echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo' for stability."
fi

extract_probe_value() {
    local json="$1"
    local probe_id="$2"
    echo "${json}" | jq --argjson pid "${probe_id}" '.vcpus[0].probes | map(select(.probe_id == $pid)) | .[0].guest_tsc // 0'
}

wait_for_spawn_done() {
    local vm_id="$1"
    local max_wait=1200
    local elapsed=0
    while [[ ${elapsed} -lt ${max_wait} ]]; do
        local json
        json=$("${HF_CTL}" --socket "${FLUXION_SOCKET}" bench-metrics --vm "${vm_id}" 2>&1 | tail -n +2) || true
        if [[ -n "${json}" ]]; then
            local done_flag
            done_flag=$(echo "${json}" | jq --argjson pid "${PROBE_DONE}" 'any(.vcpus[0].probes[]?; .probe_id == $pid)' 2>/dev/null || echo "false")
            if [[ "${done_flag}" == "true" ]]; then
                echo "${json}"
                return 0
            fi
        fi
        sleep 0.1
        elapsed=$((elapsed + 1))
    done
    echo "[bench][error] Timed out waiting for spawn probe completion (vm_id=${vm_id})" >&2
    return 1
}

check_probe_errors() {
    local label="$1"
    local json="$2"
    local no_rdtscp state_fail
    no_rdtscp=$(extract_probe_value "${json}" "${PROBE_NO_RDTSCP}")
    state_fail=$(extract_probe_value "${json}" "${PROBE_STATE_FAIL}")
    if [[ "${no_rdtscp}" != "0" ]]; then
        echo "[bench][error] ${label}: guest does not report RDTSCP support" >&2
        exit 1
    fi
    if [[ "${state_fail}" != "0" ]]; then
        echo "[bench][error] ${label}: guest failed tcache state assertion" >&2
        exit 1
    fi
}

declare -A RAW_JSON
declare -A RUN_CONFIG
declare -A RUN_METRIC
declare -A RUN_KIND
RUN_LABELS=()

run_probe() {
    local kind="$1"
    local mode="$2"
    local metric="$3"
    local config="$4"
    local label="$5"

    echo "[bench] Running ${label}: spawn_kind=${kind} mode=${mode} metric=${metric}"
    local raw_out vm_id metrics_json
    raw_out=$("${HF_CTL}" --socket "${FLUXION_SOCKET}" create --max-cores "${VCPUS}" --memory "${MEMORY_MB}" 2>&1)
    vm_id=$(echo "${raw_out}" | grep -oP '\d+' | head -1)

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot \
        --vm "${vm_id}" \
        --elf "${PROBE_PATH}" \
        --env "HF_UTHREAD_SPAWN_KIND=${kind}" \
        --env "HF_UTHREAD_SPAWN_MODE=${mode}" \
        --env "HF_UTHREAD_SPAWN_METRIC=${metric}" >/dev/null 2>&1

    if ! metrics_json=$(wait_for_spawn_done "${vm_id}"); then
        "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || true
        return 1
    fi

    echo "${metrics_json}" > "${RESULTS_DIR}/raw_${label}.json"
    check_probe_errors "${label}" "${metrics_json}"

    RAW_JSON[${label}]="${metrics_json}"
    RUN_CONFIG[${label}]="${config}"
    RUN_METRIC[${label}]="${metric}"
    RUN_KIND[${label}]="${kind}"
    RUN_LABELS+=("${label}")

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || true
    echo "[bench] ${label} done."
}

for kind in "${SPAWN_KINDS[@]}"; do
    run_probe "${kind}" "steady_hot" "all" "steady_hot" "${kind}_steady_hot_all"
    for metric in "${METRICS[@]}"; do
        run_probe "${kind}" "first_n" "${metric}" "first_n" "${kind}_first_n_${metric}"
    done
done

echo "[bench] Aggregating results..."
AGG_HEADER="spawn_kind,config,metric,min,p50,p90,p99,max,baseline_overhead"
echo "${AGG_HEADER}" > "${RESULTS_DIR}/aggregated.csv"
echo "${AGG_HEADER}" > "${RESULTS_DIR}/aggregated_cycles.csv"
echo "spawn_kind,config,metric,sample,ns" > "${RESULTS_DIR}/first_n.csv"
echo "spawn_kind,config,metric,sample,cycles" > "${RESULTS_DIR}/first_n_cycles.csv"
echo "spawn_kind,config,metric,stage,thread_has_loaded,thread_has_previous,thread_rounds,stack_has_loaded,stack_has_previous,stack_rounds,join_has_loaded,join_has_previous,join_rounds,packed" > "${RESULTS_DIR}/tcache_state.csv"

write_aggregate_row() {
    local kind="$1"
    local config="$2"
    local metric="$3"
    local label="$4"
    local json="${RAW_JSON[${label}]}"
    local baseline min p50 p90 p99 max
    baseline=$(extract_probe_value "${json}" "${PROBE_BASELINE}")
    min=$(extract_probe_value "${json}" "${METRIC_IDS_MIN[${metric}]}")
    p50=$(extract_probe_value "${json}" "${METRIC_IDS_P50[${metric}]}")
    p90=$(extract_probe_value "${json}" "${METRIC_IDS_P90[${metric}]}")
    p99=$(extract_probe_value "${json}" "${METRIC_IDS_P99[${metric}]}")
    max=$(extract_probe_value "${json}" "${METRIC_IDS_MAX[${metric}]}")

    echo "${kind},${config},${metric},${min},${p50},${p90},${p99},${max},${baseline}" >> "${RESULTS_DIR}/aggregated_cycles.csv"
    echo "${kind},${config},${metric},$(cycles_to_ns "${min}" "${TSC_KHZ}"),$(cycles_to_ns "${p50}" "${TSC_KHZ}"),$(cycles_to_ns "${p90}" "${TSC_KHZ}"),$(cycles_to_ns "${p99}" "${TSC_KHZ}"),$(cycles_to_ns "${max}" "${TSC_KHZ}"),$(cycles_to_ns "${baseline}" "${TSC_KHZ}")" >> "${RESULTS_DIR}/aggregated.csv"
}

write_first_n_rows() {
    local kind="$1"
    local metric="$2"
    local label="$3"
    local json="${RAW_JSON[${label}]}"
    local base="${FIRST_N_BASE[${metric}]}"
    local sample probe_id cycles
    for ((sample = 0; sample < FIRST_N_COUNT; sample++)); do
        probe_id=$((base + sample))
        cycles=$(extract_probe_value "${json}" "${probe_id}")
        echo "${kind},first_n,${metric},${sample},${cycles}" >> "${RESULTS_DIR}/first_n_cycles.csv"
        echo "${kind},first_n,${metric},${sample},$(cycles_to_ns "${cycles}" "${TSC_KHZ}")" >> "${RESULTS_DIR}/first_n.csv"
    done
}

write_tcache_state_row() {
    local kind="$1"
    local config="$2"
    local metric="$3"
    local label="$4"
    local stage="$5"
    local probe_id="$6"
    local json="${RAW_JSON[${label}]}"
    local packed
    packed=$(extract_probe_value "${json}" "${probe_id}")
    local thread_has_loaded=$((packed & 1))
    local thread_has_previous=$(((packed >> 1) & 1))
    local stack_has_loaded=$(((packed >> 2) & 1))
    local stack_has_previous=$(((packed >> 3) & 1))
    local join_has_loaded=$(((packed >> 4) & 1))
    local join_has_previous=$(((packed >> 5) & 1))
    local thread_rounds=$(((packed >> 8) & 65535))
    local stack_rounds=$(((packed >> 24) & 65535))
    local join_rounds=$(((packed >> 40) & 65535))

    echo "${kind},${config},${metric},${stage},${thread_has_loaded},${thread_has_previous},${thread_rounds},${stack_has_loaded},${stack_has_previous},${stack_rounds},${join_has_loaded},${join_has_previous},${join_rounds},${packed}" >> "${RESULTS_DIR}/tcache_state.csv"
}

write_tcache_state_rows() {
    local kind="$1"
    local config="$2"
    local metric="$3"
    local label="$4"
    write_tcache_state_row "${kind}" "${config}" "${metric}" "${label}" "initial" "${PROBE_TCACHE_INITIAL}"
    write_tcache_state_row "${kind}" "${config}" "${metric}" "${label}" "after_prep" "${PROBE_TCACHE_AFTER_PREP}"
    write_tcache_state_row "${kind}" "${config}" "${metric}" "${label}" "after_warmup" "${PROBE_TCACHE_AFTER_WARMUP}"
    write_tcache_state_row "${kind}" "${config}" "${metric}" "${label}" "after_measure" "${PROBE_TCACHE_AFTER_MEASURE}"
}

for kind in "${SPAWN_KINDS[@]}"; do
    for metric in "${METRICS[@]}"; do
        write_aggregate_row "${kind}" "steady_hot" "${metric}" "${kind}_steady_hot_all"
    done
    for metric in "${METRICS[@]}"; do
        label="${kind}_first_n_${metric}"
        write_aggregate_row "${kind}" "first_n" "${metric}" "${label}"
        write_first_n_rows "${kind}" "${metric}" "${label}"
    done
done
for label in "${RUN_LABELS[@]}"; do
    write_tcache_state_rows "${RUN_KIND[${label}]}" "${RUN_CONFIG[${label}]}" "${RUN_METRIC[${label}]}" "${label}"
done

{
    echo "BENCHMARK=hyperflux-uthread-spawn"
    echo "UNIT=ns"
    echo "RAW_UNIT=cycles"
    echo "RAW_CYCLES_CSV=aggregated_cycles.csv"
    echo "FIRST_N_CSV=first_n.csv"
    echo "FIRST_N_CYCLES_CSV=first_n_cycles.csv"
    echo "TCACHE_STATE_CSV=tcache_state.csv"
    echo "CONFIGS=steady_hot,first_n"
    echo "SPAWN_KINDS=joinable,detached"
    echo "FIRST_N_COUNT=${FIRST_N_COUNT}"
    echo "FIRST_N_SEMANTICS=zero_probe_warmup_post_boot"
    echo "MEASUREMENT_COUNT=1000"
    echo "STEADY_HOT_WARMUP=30"
    echo "VCPUS=${VCPUS}"
    echo "MEMORY_MB=${MEMORY_MB}"
    echo "TSC_KHZ=${TSC_KHZ}"
    echo "HOST_TSC_KHZ=${TSC_KHZ}"
    echo "HOST_TSC_FREQ_HZ=${HOST_TSC_FREQ_HZ}"
    echo "TSC_SOURCE=fluxion-calibrated"
    echo "GIT_COMMIT=$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo 'unknown')"
    echo "HOSTNAME=$(hostname)"
    echo "KERNEL=$(uname -r)"
    echo "DATE_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "GOVERNOR=${GOVERNOR:-unknown}"
    echo "NO_TURBO=${NO_TURBO:-unknown}"
} > "${RESULTS_DIR}/metadata.env"

echo "[bench] Running sanity checks..."
SANITY_PASS=0

csv_val() {
    local kind="$1" config="$2" metric="$3" col="$4"
    grep "^${kind},${config},${metric}," "${RESULTS_DIR}/aggregated.csv" | cut -d',' -f"${col}"
}

for kind in "${SPAWN_KINDS[@]}"; do
    for config in "steady_hot" "first_n"; do
        for metric in "${METRICS[@]}"; do
            min=$(csv_val "${kind}" "${config}" "${metric}" 4)
            p50=$(csv_val "${kind}" "${config}" "${metric}" 5)
            p90=$(csv_val "${kind}" "${config}" "${metric}" 6)
            p99=$(csv_val "${kind}" "${config}" "${metric}" 7)
            max=$(csv_val "${kind}" "${config}" "${metric}" 8)

            if [[ ${min} -le ${p50} ]] && [[ ${p50} -le ${p90} ]] && [[ ${p90} -le ${p99} ]] && [[ ${p99} -le ${max} ]]; then
                :
            else
                echo "[bench][warn] MONOTONICITY VIOLATION: ${kind}.${config}.${metric} min=${min} p50=${p50} p90=${p90} p99=${p99} max=${max}" >&2
                SANITY_PASS=2
            fi

            if [[ ${p50} -le 0 ]] || [[ ${p50} -ge 1000000 ]]; then
                echo "[bench][warn] SANITY BOUND VIOLATION: ${kind}.${config}.${metric} p50=${p50} not in (0, 1_000_000)" >&2
                SANITY_PASS=2
            fi
        done
    done
done

agg_rows=$(tail -n +2 "${RESULTS_DIR}/aggregated.csv" | wc -l | tr -d ' ')
first_n_rows=$(tail -n +2 "${RESULTS_DIR}/first_n.csv" | wc -l | tr -d ' ')
tcache_rows=$(tail -n +2 "${RESULTS_DIR}/tcache_state.csv" | wc -l | tr -d ' ')
if [[ "${agg_rows}" != "12" ]]; then
    echo "[bench][warn] aggregated.csv row count ${agg_rows}, expected 12" >&2
    SANITY_PASS=2
fi
if [[ "${first_n_rows}" != "192" ]]; then
    echo "[bench][warn] first_n.csv row count ${first_n_rows}, expected 192" >&2
    SANITY_PASS=2
fi
if [[ "${tcache_rows}" != "32" ]]; then
    echo "[bench][warn] tcache_state.csv row count ${tcache_rows}, expected 32" >&2
    SANITY_PASS=2
fi

echo "[bench] Results in ${RESULTS_DIR}"
echo "[bench] aggregated.csv:"
cat "${RESULTS_DIR}/aggregated.csv"
echo "[bench] first_n.csv rows: ${first_n_rows}"
echo "[bench] tcache_state.csv rows: ${tcache_rows}"
echo "[bench] Sanity check: $([ ${SANITY_PASS} -eq 0 ] && echo PASS || echo WARN)"

exit ${SANITY_PASS}
