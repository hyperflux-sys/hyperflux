#!/usr/bin/env bash
# bench/vm-startup/run.sh — Self-contained VM startup latency benchmark
#
# Measures the time from boot_internal entry on the host to the first guest
# scheduler tick, reported by the startup_latency_probe guest binary as
# STARTUP_LATENCY_NS printed to the serial console.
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

PROBE_BINARY="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/startup_latency_probe/target/x86_64-unknown-none/release/startup_latency_probe"
HF_CTL="${HF_CTL:-${REPO_ROOT}/hyperflux/target/release/hf-ctl}"

# ---------------------------------------------------------------------------
# Phase 1: Build binaries
# ---------------------------------------------------------------------------
if [[ "${SKIP_BUILD}" -ne 1 ]]; then
    printf '[vm-startup] === Phase 1: Building binaries ===\n'

    build_cargo_binary fluxion || exit 1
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

    ensure_kflux || exit 1
    ensure_fluxion || exit 1

    printf '[vm-startup] infrastructure ready\n'
else
    printf '[vm-startup] skipping setup (SKIP_SETUP=1)\n'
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
error_count=0
iter=0

while [[ "${iter}" -lt "${ITERATIONS}" ]]; do
    iter=$(( iter + 1 ))

    # --- Create VM ---
    vm_id="$("${HF_CTL}" --socket "${FLUXION_SOCKET}" create \
        --max-cores "${VCPUS}" \
        --memory    "${MEMORY_MB}" \
        --autostart 2>/dev/null)" || {
        printf '[vm-startup][error] iteration %d: hf-ctl create failed\n' "${iter}" >&2
        error_count=$(( error_count + 1 ))
        continue
    }

    # Strip any whitespace/newlines
    vm_id="${vm_id//[$'\t\r\n ']}"

    if [[ -z "${vm_id}" ]]; then
        printf '[vm-startup][error] iteration %d: empty vm_id from create\n' "${iter}" >&2
        error_count=$(( error_count + 1 ))
        continue
    fi

    # --- Boot VM and wait for guest to halt ---
    "${HF_CTL}" --socket "${FLUXION_SOCKET}" boot \
        --vm  "${vm_id}" \
        --elf "${PROBE_BINARY}" >/dev/null 2>&1 || true

    # --- Wait for guest to halt and emit its measurement via serial ---
    latency_ns=""
    deadline=$(( SECONDS + 10 ))
    while [[ "${SECONDS}" -lt "${deadline}" ]]; do
        serial_out="$("${HF_CTL}" --socket "${FLUXION_SOCKET}" serial-output \
            --vm "${vm_id}" 2>/dev/null)" || break
        if latency_raw="$(grep -oE 'STARTUP_LATENCY_NS=[0-9]+' <<< "${serial_out}" \
                            | head -1 | cut -d= -f2)" && [[ -n "${latency_raw}" ]]; then
            latency_ns="${latency_raw}"
            break
        fi
        sleep 0.05
    done

    # --- Destroy VM (best-effort) ---
    "${HF_CTL}" --socket "${FLUXION_SOCKET}" destroy --vm "${vm_id}" >/dev/null 2>&1 || \
        printf '[vm-startup][warn] iteration %d: destroy vm %s failed\n' "${iter}" "${vm_id}" >&2

    # --- Record result ---
    if [[ -z "${latency_ns}" ]]; then
        printf '[vm-startup][warn] iteration %d: STARTUP_LATENCY_NS not found in output\n' "${iter}" >&2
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

    {
        printf 'ITERATIONS=%d\n' "${ITERATIONS}"
        printf 'WARMUP=%d\n' "${WARMUP}"
        printf 'VCPUS=%d\n' "${VCPUS}"
        printf 'MEMORY_MB=%d\n' "${MEMORY_MB}"
        printf 'PROBE_BINARY=%s\n' "${PROBE_BINARY}"
        printf 'TSC_KHZ=from_guest\n'
        printf 'GIT_COMMIT=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo unknown)"
        printf 'HOSTNAME=%s\n' "$(hostname)"
        printf 'KERNEL=%s\n' "$(uname -r)"
        printf 'DATE_UTC=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'ERRORS=%d\n' "${error_count}"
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
printf '[vm-startup] '
compute_stats "${raw_values[@]}"
printf '[vm-startup] all values in nanoseconds\n'
