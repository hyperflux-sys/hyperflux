#!/usr/bin/env bash
# check-rdtsc-exiting.sh — Check if RDTSC/RDTSCP causes VM exit on this host.
# Usage:
#   bash check-rdtsc-exiting.sh    # exits 0 if PASSTHROUGH_OK
#   HF_SIMULATE_TRAP=1 bash check-rdtsc-exiting.sh  # exits 1 (simulates detection)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# `perf-prep.sh prepare` runs as root, but the probe build should use the
# invoking user's Rust toolchain. On this host, sudo's secure_path can resolve
# an older distro Cargo that cannot parse edition 2024 manifests.
if [[ "$(id -u)" -eq 0 && -n "${SUDO_USER:-}" && "${SUDO_USER}" != "root" && "${HF_RDTSC_PROBE_AS_USER:-0}" != "1" ]]; then
    USER_HOME="$(getent passwd "${SUDO_USER}" | cut -d: -f6)"
    if [[ -n "${USER_HOME}" && -x "${USER_HOME}/.cargo/bin/cargo" ]]; then
        exec sudo -u "${SUDO_USER}" -H env \
            HF_RDTSC_PROBE_AS_USER=1 \
            HF_SIMULATE_TRAP="${HF_SIMULATE_TRAP:-0}" \
            RDTSC_CHECK_TIMEOUT="${RDTSC_CHECK_TIMEOUT:-15s}" \
            SKIP_BUILD="${SKIP_BUILD:-0}" \
            PATH="${USER_HOME}/.cargo/bin:${PATH}" \
            bash "$0" "$@"
    fi
fi

PROBE="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/rdtsc_trap_probe/target/x86_64-unknown-none/release/rdtsc_trap_probe"
RUNNER="${REPO_ROOT}/hyperflux/target/release/examples/bench_elf_runner"

if [[ "${HF_SIMULATE_TRAP:-0}" == "1" ]]; then
    echo "[check-rdtsc][error] RDTSC_EXITING_DETECTED simulated (HF_SIMULATE_TRAP=1)" >&2
    echo "[check-rdtsc][error] rdtsc is VMExit-trapped on this host. The uthread spawn bench would produce meaningless results. Check KVM module params and VMX CPU controls (CR4.TSD, RDTSC_EXITING bit in primary processor-based VM execution controls)." >&2
    exit 1
fi

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
    echo "[check-rdtsc] Building rdtsc_trap_probe..." >&2
    (cd "${REPO_ROOT}/hyperflux/hyperflux-guest-apps/rdtsc_trap_probe" && cargo build --release 2>&1) || {
        echo "[check-rdtsc][error] Failed to build rdtsc_trap_probe" >&2
        exit 2
    }

    echo "[check-rdtsc] Building bench_elf_runner..." >&2
    (cd "${REPO_ROOT}/hyperflux" && cargo build --release --example bench_elf_runner -p hyperflux-vmm 2>&1) || {
        echo "[check-rdtsc][error] Failed to build bench_elf_runner" >&2
        exit 2
    }
fi

if [[ ! -x "${PROBE}" ]]; then
    echo "[check-rdtsc][error] probe not found at ${PROBE}" >&2
    exit 2
fi

if [[ ! -x "${RUNNER}" ]]; then
    echo "[check-rdtsc][error] runner not found at ${RUNNER}" >&2
    exit 2
fi

RDTSC_CHECK_TIMEOUT="${RDTSC_CHECK_TIMEOUT:-15s}"
set +e
OUTPUT="$(timeout "${RDTSC_CHECK_TIMEOUT}" "${RUNNER}" "${PROBE}" 2>&1)"
RUNNER_STATUS=$?
set -e

if [[ "${RUNNER_STATUS}" -eq 124 ]]; then
    echo "[check-rdtsc][error] probe timed out after ${RDTSC_CHECK_TIMEOUT}" >&2
    echo "[check-rdtsc][error] probe output was: ${OUTPUT}" >&2
    exit 2
fi

if grep -q "RDTSC_PASSTHROUGH_OK" <<<"${OUTPUT}"; then
    DELTA="$(grep "RDTSC_DELTA_CYCLES=" <<<"${OUTPUT}" | sed 's/RDTSC_DELTA_CYCLES=//' | tr -d '[:space:]' || true)"
    echo "[check-rdtsc] PASSTHROUGH_OK delta=${DELTA} cycles"
    exit 0
elif grep -q "RDTSC_EXITING_DETECTED" <<<"${OUTPUT}"; then
    echo "[check-rdtsc][error] RDTSC_EXITING_DETECTED" >&2
    echo "[check-rdtsc][error] rdtsc is VMExit-trapped on this host. The uthread spawn bench would produce meaningless results. Check KVM module params and VMX CPU controls (CR4.TSD, RDTSC_EXITING bit in primary processor-based VM execution controls)." >&2
    exit 1
else
    echo "[check-rdtsc][error] probe failed to produce output (boot failure or crash)" >&2
    echo "[check-rdtsc][error] probe output was: ${OUTPUT}" >&2
    exit 2
fi
