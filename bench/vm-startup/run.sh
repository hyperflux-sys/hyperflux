#!/usr/bin/env bash
# bench/vm-startup/run.sh — Self-contained VM startup latency benchmark
#
# Measures the canonical per-request startup interval reported by
# `hf-ctl bench-metrics` for the `startup_latency_probe` guest binary:
# active create work + host boot-prep work + guest boot work.
#
# The idle gap between separate `hf-ctl create` and `hf-ctl boot` commands is
# intentionally excluded from the reported `boot_latency_ns`.
#
# This script is self-contained: it builds binaries, loads kflux, starts
# fluxion, runs the benchmark, and cleans up on exit.
#
# Configuration (environment variables):
#   ITERATIONS   Number of total boot iterations (default: 100)
#   WARMUP       Iterations to discard at the start (default: 5)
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
VCPUS="${VCPUS:-1}"
MEMORY_MB="${MEMORY_MB:-32}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SKIP_SETUP="${SKIP_SETUP:-0}"
LAZY_CREATE="${LAZY_CREATE:-0}"
if [[ -z "${BENCH_CARGO_TARGET_DIR:-}" ]]; then
    if [[ "${LAZY_CREATE}" -eq 1 ]]; then
        BENCH_CARGO_TARGET_DIR="${REPO_ROOT}/hyperflux/target/bench-vm-startup-cold-lazy"
    else
        BENCH_CARGO_TARGET_DIR="${REPO_ROOT}/hyperflux/target/bench-vm-startup-cold"
    fi
fi

PROBE_BINARY="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/startup_latency_probe/target/x86_64-unknown-none/release/startup_latency_probe"
HF_CTL="${HF_CTL:-$(bench_hfctl_bin)}"

if ! command -v jq >/dev/null 2>&1; then
    printf '[vm-startup][error] jq required\n' >&2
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
# Phase 1: Build binaries
# ---------------------------------------------------------------------------
if [[ "${SKIP_BUILD}" -ne 1 ]]; then
    if [[ "${LAZY_CREATE}" -eq 1 ]]; then
        printf '[vm-startup] === Phase 1: Building binaries (lazy-mem cold-create experiment) ===\n'
        build_cargo_binary fluxion --features lazy-mem || exit 1
    else
        printf '[vm-startup] === Phase 1: Building binaries ===\n'
        build_cargo_binary fluxion || exit 1
    fi
    build_cargo_binary hf-ctl || exit 1
    build_guest_binary startup_latency_probe || exit 1

    printf '[vm-startup] all binaries built\n'
else
    printf '[vm-startup] skipping build (SKIP_BUILD=1)\n'
fi

# Verify binaries exist
if [[ ! -x "${HF_CTL}" ]]; then
    printf '[vm-startup][error] hf-ctl not found at %s\n' "${HF_CTL}" >&2
    printf '[vm-startup][error] run without SKIP_BUILD=1 or set HF_CTL\n' >&2
    exit 1
fi
if [[ ! -f "${PROBE_BINARY}" ]]; then
    printf '[vm-startup][error] startup_latency_probe not found at %s\n' "${PROBE_BINARY}" >&2
    exit 1
fi

# ---------------------------------------------------------------------------
# Phase 2: Setup kflux + fluxion
# ---------------------------------------------------------------------------
if [[ "${SKIP_SETUP}" -ne 1 ]]; then
    printf '[vm-startup] === Phase 2: Setting up kflux and fluxion ===\n'

    if [[ "${LAZY_CREATE}" -eq 1 ]]; then
        export HF_DISABLE_WARM_POOL=1
    else
        unset HF_DISABLE_WARM_POOL || true
    fi

    ensure_kflux || exit 1
    ensure_fluxion || exit 1

    printf '[vm-startup] infrastructure ready\n'
else
    printf '[vm-startup] skipping setup (SKIP_SETUP=1)\n'
    if [[ "${LAZY_CREATE}" -eq 1 ]]; then
        export HF_DISABLE_WARM_POOL=1
    else
        unset HF_DISABLE_WARM_POOL || true
    fi
    # Verify they're running
    require_kflux || exit 1
    require_fluxion || exit 1
fi

# ---------------------------------------------------------------------------
# Phase 3: Benchmark
# ---------------------------------------------------------------------------
printf '[vm-startup] === Phase 3: Running benchmark ===\n'

printf '[vm-startup] iterations=%d warmup=%d vcpus=%d memory_mb=%d\n' \
    "${ITERATIONS}" "${WARMUP}" "${VCPUS}" "${MEMORY_MB}"
printf '[vm-startup] probe: %s\n' "${PROBE_BINARY}"
printf '[vm-startup] cargo target dir: %s\n' "${BENCH_CARGO_TARGET_DIR}"
printf '[vm-startup] lazy_create=%d\n' "${LAZY_CREATE}"

# Results directory (optional — only if results/ exists at repo root)
RESULTS_DIR=""
RESULTS_ROOT="${REPO_ROOT}/results/vm-startup"
if [[ -d "${REPO_ROOT}/results" ]]; then
    RUN_TS="$(date -u +%Y%m%dT%H%M%SZ)"
    RESULTS_DIR="${RESULTS_ROOT}/${RUN_TS}"
    mkdir -p "${RESULTS_DIR}"
    printf '[vm-startup] saving raw results to %s\n' "${RESULTS_DIR}"
fi

raw_values=()
raw_metrics_jsons=()
error_count=0
noncanonical_count=0
iter=0

while [[ "${iter}" -lt "${ITERATIONS}" ]]; do
    iter=$(( iter + 1 ))

    # --- Create VM ---
    vm_id="$(${HF_CTL} --socket "${FLUXION_SOCKET}" create \
        --max-cores "${VCPUS}" \
        --memory    "${MEMORY_MB}" \
        --autostart 2>/dev/null)" || {
        printf '[vm-startup][error] iteration %d: hf-ctl create failed\n' "${iter}" >&2
        error_count=$(( error_count + 1 ))
        continue
    }

    vm_id="${vm_id//[$'\t\r\n ']}"

    if [[ -z "${vm_id}" ]]; then
        printf '[vm-startup][error] iteration %d: empty vm_id from create\n' "${iter}" >&2
        error_count=$(( error_count + 1 ))
        continue
    fi

    # --- Boot VM and wait for guest metrics to become available ---
    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot \
        --vm  "${vm_id}" \
        --elf "${PROBE_BINARY}" >/dev/null 2>&1 || true

    # --- Wait for guest metrics and extract total latency ---
    latency_ns=""
    metrics_json=""
    if collect_latency_from_metrics "${vm_id}" metrics_json latency_ns; then
        if [[ -n "${metrics_json}" ]]; then
            raw_metrics_jsons+=("${metrics_json}")
        fi
    fi

    # --- Destroy VM (best-effort) ---
    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || \
        printf '[vm-startup][warn] iteration %d: destroy vm %s failed\n' "${iter}" "${vm_id}" >&2

    # --- Record result ---
    if [[ -z "${latency_ns}" ]]; then
        printf '[vm-startup][warn] iteration %d: metrics not available in time\n' "${iter}" >&2
        error_count=$(( error_count + 1 ))
        continue
    fi

    startup_mode="$(jq -r '.vcpus[0].startup.startup_mode // empty' <<< "${metrics_json}")"
    warm_pool_hit_tier="$(jq -r '.vcpus[0].startup.warm_pool_hit_tier // empty' <<< "${metrics_json}")"
    if [[ "${startup_mode}" != "cold" || "${warm_pool_hit_tier}" != "none" ]]; then
        printf '[vm-startup][warn] iteration %d: skipping non-canonical cold sample (startup_mode=%s, warm_pool_hit_tier=%s)\n' \
            "${iter}" "${startup_mode:-missing}" "${warm_pool_hit_tier:-missing}" >&2
        noncanonical_count=$(( noncanonical_count + 1 ))
        error_count=$(( error_count + 1 ))
        continue
    fi

    if [[ "${iter}" -le "${WARMUP}" ]]; then
        printf '[vm-startup] warmup %d/%d: %s ns (discarded)\n' "${iter}" "${WARMUP}" "${latency_ns}"
        continue
    fi

    raw_values+=("${latency_ns}")
    printf '[vm-startup] iter %d/%d: %s ns\n' "${iter}" "${ITERATIONS}" "${latency_ns}"
done

# ---------------------------------------------------------------------------
# Save raw results
# ---------------------------------------------------------------------------
if [[ -n "${RESULTS_DIR}" && ${#raw_values[@]} -gt 0 ]]; then
    raw_file="${RESULTS_DIR}/raw_ns.txt"
    printf '%s\n' "${raw_values[@]}" > "${raw_file}"
    printf '[vm-startup] raw values saved to %s\n' "${raw_file}"

    if [[ ${#raw_metrics_jsons[@]} -gt 0 ]]; then
        printf '%s\n' "${raw_metrics_jsons[@]}" | jq -s '.' > "${RESULTS_DIR}/raw_metrics.json"
        printf '[vm-startup] raw metrics saved to %s\n' "${RESULTS_DIR}/raw_metrics.json"
    fi

    {
        printf 'ITERATIONS=%d\n' "${ITERATIONS}"
        printf 'WARMUP=%d\n' "${WARMUP}"
        printf 'VCPUS=%d\n' "${VCPUS}"
        printf 'MEMORY_MB=%d\n' "${MEMORY_MB}"
        printf 'BENCH_CARGO_TARGET_DIR=%s\n' "${BENCH_CARGO_TARGET_DIR}"
        if [[ "${LAZY_CREATE}" -eq 1 ]]; then
            printf 'FEATURE_FLAGS=lazy-mem\n'
            printf 'WARM_POOL_DISABLED=1\n'
        else
            printf 'FEATURE_FLAGS=eager\n'
            printf 'WARM_POOL_DISABLED=0\n'
        fi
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
    printf '[vm-startup][error] no valid measurements collected (errors=%d)\n' "${error_count}" >&2
    exit 2
fi

printf '\n[vm-startup] === Results (n=%d, errors=%d) ===\n' "${#raw_values[@]}" "${error_count}"
printf '[vm-startup] canonical cold samples only; skipped non-canonical=%d\n' "${noncanonical_count}"
printf '[vm-startup] '
compute_stats "${raw_values[@]}"
printf '[vm-startup] all values in nanoseconds\n'
