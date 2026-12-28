#!/usr/bin/env bash
# bench/vm-warm-startup/run.sh — Warm-path VM startup latency benchmark
#
# Measures the same canonical per-request startup interval as
# `bench/vm-startup/run.sh`, but with the default lazy-memory build and the
# warm pool pre-populated so that VMs are created via
# `warm_pool.acquire() -> boot_warm()` (persistent vCPU threads, pre-populated
# EPT tables, MADV_DONTNEED memory reset).
#
# A pool-priming phase creates and destroys VMs before timed iterations begin,
# donating shells back to the warm pool so subsequent creates hit the warm path.
#
# Configuration (environment variables):
#   ITERATIONS   Number of total boot iterations (default: 100)
#   WARMUP       Iterations to discard at the start (default: 5)
#   POOL_PRIME   Create-destroy cycles to populate warm pool (default: 3)
#   VCPUS        vCPUs per VM (default: 1)
#   MEMORY_MB    Guest memory in megabytes (default: 32)
#   SKIP_BUILD   Set to 1 to skip building binaries (default: 0)
#   SKIP_SETUP   Set to 1 to skip kflux/fluxion setup (assumes already running)
#   HF_CTL       Path to hf-ctl binary (auto-detected if not set)
#
# Exit codes:
#   0  success
#   1  setup failure
#   2  runtime error

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# shellcheck source=../lib/common.sh
source "${SCRIPT_DIR}/../lib/common.sh"

# ---------------------------------------------------------------------------
# Cleanup on exit — tear down anything we started
# ---------------------------------------------------------------------------
trap bench_cleanup EXIT

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ITERATIONS="${ITERATIONS:-100}"
WARMUP="${WARMUP:-5}"
POOL_PRIME="${POOL_PRIME:-3}"
VCPUS="${VCPUS:-1}"
MEMORY_MB="${MEMORY_MB:-32}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
BENCH_CARGO_TARGET_DIR="${BENCH_CARGO_TARGET_DIR:-${REPO_ROOT}/hyperflux/target/bench-vm-startup-warm}"

PROBE_BINARY="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/startup_latency_probe/target/x86_64-unknown-none/release/startup_latency_probe"
HF_CTL="${HF_CTL:-$(bench_hfctl_bin)}"

if ! command -v jq >/dev/null 2>&1; then
    printf '[vm-warm-startup][error] jq required\n' >&2
    exit 1
fi

collect_latency_from_metrics() {
    local vm_id="$1"
    local __metrics_var="$2"
    local __latency_var="$3"
    local retries=200
    local response_json response_latency_ns

    while [[ "${retries}" -gt 0 ]]; do
        response_json="$(${HF_CTL} --socket "${FLUXION_SOCKET}" bench-metrics --vm "${vm_id}" 2>/dev/null)" || true
        if [[ -n "${response_json}" ]]; then
            response_latency_ns="$(jq -r '.vcpus[0].boot_latency_ns // empty' <<< "${response_json}")"
            if [[ -n "${response_latency_ns}" && "${response_latency_ns}" != "0" ]]; then
                printf -v "${__metrics_var}" '%s' "${response_json}"
                printf -v "${__latency_var}" '%s' "${response_latency_ns}"
                return 0
            fi
        fi
        sleep 0.05
        retries=$(( retries - 1 ))
    done

    printf -v "${__metrics_var}" '%s' ""
    printf -v "${__latency_var}" '%s' ""
    return 1
}

# ---------------------------------------------------------------------------
# Phase 1: Build binaries (default lazy-mem + warm pool enabled)
# ---------------------------------------------------------------------------
if [[ "${SKIP_BUILD}" -ne 1 ]]; then
    printf '[vm-warm-startup] === Phase 1: Building binaries (default lazy-mem) ===\n'

    build_cargo_binary fluxion || exit 1
    build_cargo_binary hf-ctl || exit 1
    build_guest_binary startup_latency_probe || exit 1

    printf '[vm-warm-startup] all binaries built\n'
else
    printf '[vm-warm-startup] skipping build (SKIP_BUILD=1)\n'
fi

# Verify binaries exist
if [[ ! -x "${HF_CTL}" ]]; then
    printf '[vm-warm-startup][error] hf-ctl not found at %s\n' "${HF_CTL}" >&2
    printf '[vm-warm-startup][error] run without SKIP_BUILD=1 or set HF_CTL\n' >&2
    exit 1
fi
if [[ ! -f "${PROBE_BINARY}" ]]; then
    printf '[vm-warm-startup][error] startup_latency_probe not found at %s\n' "${PROBE_BINARY}" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# Phase 2: Setup kflux + fluxion
# ---------------------------------------------------------------------------
if [[ "${SKIP_SETUP}" -ne 1 ]]; then
    printf '[vm-warm-startup] === Phase 2: Setting up kflux and fluxion ===\n'
    unset HF_DISABLE_WARM_POOL || true
    export BENCH_EXPECT_WARM_POOL=enabled

    ensure_kflux || exit 1
    ensure_fluxion || exit 1

    printf '[vm-warm-startup] infrastructure ready\n'
else
    printf '[vm-warm-startup] skipping setup (SKIP_SETUP=1)\n'
    unset HF_DISABLE_WARM_POOL || true
    export BENCH_EXPECT_WARM_POOL=enabled
    require_kflux || exit 1
    require_fluxion || exit 1
fi

# ---------------------------------------------------------------------------
# Phase 3: Pool priming — populate warm pool with reusable VM shells
# ---------------------------------------------------------------------------
printf '[vm-warm-startup] === Phase 3: Priming warm pool (%d cycles) ===\n' "${POOL_PRIME}"

prime_iter=0
while [[ "${prime_iter}" -lt "${POOL_PRIME}" ]]; do
    prime_iter=$(( prime_iter + 1 ))
    wait_for_fluxion_cleanup || exit 2

    vm_id="$(${HF_CTL} --socket "${FLUXION_SOCKET}" create \
        --max-cores "${VCPUS}" \
        --memory    "${MEMORY_MB}" 2>/dev/null)" || {
        printf '[vm-warm-startup][error] pool prime %d: create failed\n' "${prime_iter}" >&2
        continue
    }

    vm_id="${vm_id//[$'\t\r\n ']}"
    if [[ -z "${vm_id}" ]]; then
        printf '[vm-warm-startup][error] pool prime %d: empty vm_id\n' "${prime_iter}" >&2
        continue
    fi

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot \
        --vm  "${vm_id}" \
        --elf "${PROBE_BINARY}" >/dev/null 2>&1 || true

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || true

    printf '[vm-warm-startup] pool prime %d/%d done\n' "${prime_iter}" "${POOL_PRIME}"
done

printf '[vm-warm-startup] warm pool primed\n'

# ---------------------------------------------------------------------------
# Phase 4: Benchmark
# ---------------------------------------------------------------------------
printf '[vm-warm-startup] === Phase 4: Running benchmark ===\n'

printf '[vm-warm-startup] iterations=%d warmup=%d pool_prime=%d vcpus=%d memory_mb=%d\n' \
    "${ITERATIONS}" "${WARMUP}" "${POOL_PRIME}" "${VCPUS}" "${MEMORY_MB}"
printf '[vm-warm-startup] probe: %s\n' "${PROBE_BINARY}"
printf '[vm-warm-startup] cargo target dir: %s\n' "${BENCH_CARGO_TARGET_DIR}"

# Results directory (optional — only if results/ exists at repo root)
RESULTS_DIR=""
RESULTS_ROOT="${REPO_ROOT}/results/vm-warm-startup"
if [[ -d "${REPO_ROOT}/results" ]]; then
    RUN_TS="$(date -u +%Y%m%dT%H%M%SZ)"
    RESULTS_DIR="${RESULTS_ROOT}/${RUN_TS}"
    mkdir -p "${RESULTS_DIR}"
    printf '[vm-warm-startup] saving raw results to %s\n' "${RESULTS_DIR}"
fi

raw_values=()
raw_metrics_jsons=()
noncanonical_metrics_jsons=()
error_count=0
noncanonical_count=0
attempt=0
accepted=0

while [[ "${accepted}" -lt "${ITERATIONS}" ]]; do
    attempt=$(( attempt + 1 ))
    wait_for_fluxion_cleanup || exit 2

    vm_id="$(${HF_CTL} --socket "${FLUXION_SOCKET}" create \
        --max-cores "${VCPUS}" \
        --memory    "${MEMORY_MB}" 2>/dev/null)" || {
        printf '[vm-warm-startup][error] attempt %d: hf-ctl create failed\n' "${attempt}" >&2
        error_count=$(( error_count + 1 ))
        continue
    }

    vm_id="${vm_id//[$'\t\r\n ']}"

    if [[ -z "${vm_id}" ]]; then
        printf '[vm-warm-startup][error] attempt %d: empty vm_id from create\n' "${attempt}" >&2
        error_count=$(( error_count + 1 ))
        continue
    fi

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot \
        --vm  "${vm_id}" \
        --elf "${PROBE_BINARY}" >/dev/null 2>&1 || true

    latency_ns=""
    metrics_json=""
    if collect_latency_from_metrics "${vm_id}" metrics_json latency_ns; then
        :
    fi

    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || \
        printf '[vm-warm-startup][warn] attempt %d: destroy vm %s failed\n' "${attempt}" "${vm_id}" >&2

    if [[ -z "${latency_ns}" ]]; then
        printf '[vm-warm-startup][warn] attempt %d: metrics not available in time\n' "${attempt}" >&2
        error_count=$(( error_count + 1 ))
        continue
    fi

    startup_mode="$(jq -r '.vcpus[0].startup.startup_mode // empty' <<< "${metrics_json}")"
    warm_pool_hit_tier="$(jq -r '.vcpus[0].startup.warm_pool_hit_tier // empty' <<< "${metrics_json}")"
    if [[ "${startup_mode}" != "warm" || "${warm_pool_hit_tier}" != "tier1_exact_or_over" ]]; then
        printf '[vm-warm-startup][warn] attempt %d: skipping non-canonical warm sample (startup_mode=%s, warm_pool_hit_tier=%s)\n' \
            "${attempt}" "${startup_mode:-missing}" "${warm_pool_hit_tier:-missing}" >&2
        noncanonical_count=$(( noncanonical_count + 1 ))
        if [[ -n "${metrics_json}" ]]; then
            noncanonical_metrics_jsons+=("${metrics_json}")
        fi
        continue
    fi

    if [[ -n "${metrics_json}" ]]; then
        raw_metrics_jsons+=("${metrics_json}")
    fi

    accepted=$(( accepted + 1 ))

    if [[ "${accepted}" -le "${WARMUP}" ]]; then
        printf '[vm-warm-startup] warmup %d/%d (attempt %d): %s ns (discarded)\n' \
            "${accepted}" "${WARMUP}" "${attempt}" "${latency_ns}"
        continue
    fi

    raw_values+=("${latency_ns}")
    printf '[vm-warm-startup] iter %d/%d (attempt %d): %s ns\n' \
        "${accepted}" "${ITERATIONS}" "${attempt}" "${latency_ns}"
done

# ---------------------------------------------------------------------------
# Save raw results
# ---------------------------------------------------------------------------
if [[ -n "${RESULTS_DIR}" && ${#raw_values[@]} -gt 0 ]]; then
    raw_file="${RESULTS_DIR}/raw_ns.txt"
    printf '%s\n' "${raw_values[@]}" > "${raw_file}"
    printf '[vm-warm-startup] raw values saved to %s\n' "${raw_file}"

    if [[ ${#raw_metrics_jsons[@]} -gt 0 ]]; then
        printf '%s\n' "${raw_metrics_jsons[@]}" | jq -s '.' > "${RESULTS_DIR}/raw_metrics.json"
        printf '[vm-warm-startup] raw metrics saved to %s\n' "${RESULTS_DIR}/raw_metrics.json"
    fi
    if [[ ${#noncanonical_metrics_jsons[@]} -gt 0 ]]; then
        printf '%s\n' "${noncanonical_metrics_jsons[@]}" | jq -s '.' > "${RESULTS_DIR}/noncanonical_metrics.json"
        printf '[vm-warm-startup] non-canonical metrics saved to %s\n' "${RESULTS_DIR}/noncanonical_metrics.json"
    fi

    {
        printf 'ITERATIONS=%d\n' "${ITERATIONS}"
        printf 'WARMUP=%d\n' "${WARMUP}"
        printf 'POOL_PRIME=%d\n' "${POOL_PRIME}"
        printf 'VCPUS=%d\n' "${VCPUS}"
        printf 'MEMORY_MB=%d\n' "${MEMORY_MB}"
        printf 'BENCH_CARGO_TARGET_DIR=%s\n' "${BENCH_CARGO_TARGET_DIR}"
        printf 'FEATURE_FLAGS=lazy-mem-default\n'
        printf 'PROBE_BINARY=%s\n' "${PROBE_BINARY}"
        printf 'metrics_source=hf-ctl-bench-metrics\n'
        printf 'TSC_KHZ=from_guest\n'
        printf 'GIT_COMMIT=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo unknown)"
        printf 'HOSTNAME=%s\n' "$(hostname)"
        printf 'KERNEL=%s\n' "$(uname -r)"
        printf 'DATE_UTC=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'ERRORS=%d\n' "${error_count}"
        printf 'NONCANONICAL_SAMPLES=%d\n' "${noncanonical_count}"
    } > "${RESULTS_DIR}/metadata.env"
fi

# ---------------------------------------------------------------------------
# Print statistics
# ---------------------------------------------------------------------------
if [[ ${#raw_values[@]} -eq 0 ]]; then
    printf '[vm-warm-startup][error] no valid measurements collected (errors=%d)\n' "${error_count}" >&2
    exit 2
fi

printf '\n[vm-warm-startup] === Results (n=%d, errors=%d) ===\n' "${#raw_values[@]}" "${error_count}"
printf '[vm-warm-startup] canonical warm samples only; skipped non-canonical=%d\n' "${noncanonical_count}"
printf '[vm-warm-startup] '
compute_stats "${raw_values[@]}"
printf '[vm-warm-startup] all values in nanoseconds\n'
