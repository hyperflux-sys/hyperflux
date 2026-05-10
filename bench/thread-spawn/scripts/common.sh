#!/usr/bin/env bash
# Shared helpers for the canonical thread-spawn comparator suite.

set -euo pipefail

THREAD_SPAWN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../../lib/common.sh
# shellcheck disable=SC1091
source "${THREAD_SPAWN_DIR}/../lib/common.sh"

THREAD_SPAWN_TARGET_DIR="${THREAD_SPAWN_TARGET_DIR:-${THREAD_SPAWN_DIR}/target}"
THREAD_SPAWN_BUNDLE_DIR="${THREAD_SPAWN_BUNDLE_DIR:-${THREAD_SPAWN_TARGET_DIR}/bundle}"
THREAD_SPAWN_IMAGE="${THREAD_SPAWN_IMAGE:-hyperflux-thread-spawn-bench:local}"
THREAD_SPAWN_VM_MEMORY_MB="${THREAD_SPAWN_VM_MEMORY_MB:-512}"
THREAD_SPAWN_VM_TIMEOUT_SECONDS="${THREAD_SPAWN_VM_TIMEOUT_SECONDS:-120}"
THREAD_SPAWN_VM_BOOT_MODE="${THREAD_SPAWN_VM_BOOT_MODE:-rootfs}"
THREAD_SPAWN_ROOTFS_MB="${THREAD_SPAWN_ROOTFS_MB:-128}"
THREAD_SPAWN_QEMU_ASSETS_DIR="${THREAD_SPAWN_QEMU_ASSETS_DIR:-${REPO_ROOT}/bench/qemu-assets}"
THREAD_SPAWN_QEMU_KERNEL_DEFAULT="${THREAD_SPAWN_QEMU_KERNEL_DEFAULT:-${THREAD_SPAWN_QEMU_ASSETS_DIR}/vmlinuz}"
THREAD_SPAWN_FIRECRACKER_ASSETS_DIR="${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR:-${REPO_ROOT}/bench/firecracker-assets}"
THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT="${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/vmlinux}"
THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT="${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/bin/firecracker}"

thread_spawn_default_cpu() {
    if [[ -d /sys/devices/system/cpu/cpu2 ]]; then
        printf '2\n'
    else
        printf '0\n'
    fi
}

thread_spawn_die() {
    printf '[thread-spawn][error] %s\n' "$*" >&2
    exit 1
}

thread_spawn_require_cmd() {
    local cmd="$1"
    local hint="${2:-install it and retry}"
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        thread_spawn_die "${cmd} required (${hint})"
    fi
}

thread_spawn_join_by_comma() {
    local IFS=,
    printf '%s\n' "$*"
}

thread_spawn_runtime_binary() {
    case "$1" in
        pthread) printf '%s/bin/pthread_create_join\n' "${THREAD_SPAWN_BUNDLE_DIR}" ;;
        go) printf '%s/bin/go_goroutine_spawn\n' "${THREAD_SPAWN_BUNDLE_DIR}" ;;
        tokio) printf '%s/bin/tokio-task-spawn-bench\n' "${THREAD_SPAWN_BUNDLE_DIR}" ;;
        *) thread_spawn_die "unknown runtime: $1" ;;
    esac
}

thread_spawn_runtime_configs() {
    case "$1" in
        pthread) printf 'pthread\n' ;;
        go) printf 'goroutine_channel,goroutine_waitgroup\n' ;;
        tokio) printf 'tokio_current_thread\n' ;;
        *) thread_spawn_die "unknown runtime: $1" ;;
    esac
}

thread_spawn_runtime_label() {
    case "$1" in
        pthread) printf 'pthread-create-join\n' ;;
        go) printf 'go-goroutine-spawn\n' ;;
        tokio) printf 'tokio-task-spawn\n' ;;
        *) thread_spawn_die "unknown runtime: $1" ;;
    esac
}

thread_spawn_sha256() {
    local path="$1"
    if command -v sha256sum >/dev/null 2>&1 && [[ -f "${path}" ]]; then
        sha256sum "${path}" | awk '{print $1}'
    else
        printf 'unknown\n'
    fi
}

thread_spawn_cpu_governor() {
    cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || printf 'unknown\n'
}

thread_spawn_no_turbo() {
    cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || printf 'unknown\n'
}

thread_spawn_toolchain() {
    case "$1" in
        pthread) g++ --version 2>/dev/null | head -n1 || printf 'unknown\n' ;;
        go) go version 2>/dev/null || printf 'unknown\n' ;;
        tokio) cargo --version 2>/dev/null || printf 'unknown\n' ;;
        *) printf 'unknown\n' ;;
    esac
}

thread_spawn_write_metadata_common() {
    local path="$1"
    local environment="$2"
    local runtime="$3"
    local samples="$4"
    local warmup="$5"
    local bench_cpu="$6"
    local binary
    binary="$(thread_spawn_runtime_binary "${runtime}")"

    {
        printf 'BENCHMARK=thread-spawn\n'
        printf 'ENVIRONMENT=%s\n' "${environment}"
        printf 'RUNTIME=%s\n' "${runtime}"
        printf 'CONFIGS=%s\n' "$(thread_spawn_runtime_configs "${runtime}")"
        printf 'UNIT=ns\n'
        printf 'SAMPLES=%s\n' "${samples}"
        printf 'WARMUP=%s\n' "${warmup}"
        printf 'BENCH_CPU=%s\n' "${bench_cpu}"
        printf 'VCPUS=1\n'
        printf 'MEMORY_MB=%s\n' "${THREAD_SPAWN_VM_MEMORY_MB}"
        printf 'GIT_COMMIT=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || printf 'unknown')"
        printf 'HOSTNAME=%s\n' "$(hostname)"
        printf 'HOST_KERNEL=%s\n' "$(uname -r)"
        printf 'DATE_UTC=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'GOVERNOR=%s\n' "$(thread_spawn_cpu_governor)"
        printf 'NO_TURBO=%s\n' "$(thread_spawn_no_turbo)"
        printf 'TOOLCHAIN=%s\n' "$(thread_spawn_toolchain "${runtime}")"
        printf 'BINARY=%s\n' "${binary}"
        printf 'BINARY_SHA256=%s\n' "$(thread_spawn_sha256 "${binary}")"
    } > "${path}"
}

thread_spawn_build_bundle() {
    local skip_build="${1:-0}"
    shift || true
    local runtimes=("$@")
    if [[ ${#runtimes[@]} -eq 0 ]]; then
        runtimes=(pthread go tokio)
    fi
    mkdir -p "${THREAD_SPAWN_BUNDLE_DIR}/bin"

    if [[ "${skip_build}" == "1" ]]; then
        printf '[thread-spawn] skipping build (SKIP_BUILD=1)\n'
    else
        for runtime in "${runtimes[@]}"; do
            case "${runtime}" in
                pthread)
                    thread_spawn_require_cmd g++ "run bench/thread-spawn/install-deps.sh --check --runtime pthread"
                    printf '[thread-spawn] building pthread workload...\n'
                    g++ -O3 -std=c++17 -pthread \
                        "${THREAD_SPAWN_DIR}/workloads/pthread/src/pthread_create_join.cpp" \
                        -o "${THREAD_SPAWN_BUNDLE_DIR}/bin/pthread_create_join"
                    ;;
                go)
                    thread_spawn_require_cmd go "run bench/thread-spawn/install-deps.sh --check --runtime go"
                    printf '[thread-spawn] building Go workload...\n'
                    (cd "${THREAD_SPAWN_DIR}/workloads/go" && go build -o "${THREAD_SPAWN_BUNDLE_DIR}/bin/go_goroutine_spawn" .)
                    ;;
                tokio)
                    thread_spawn_require_cmd cargo "run bench/thread-spawn/install-deps.sh --check --runtime tokio"
                    printf '[thread-spawn] building Tokio workload...\n'
                    (cd "${THREAD_SPAWN_DIR}/workloads/tokio" && \
                        CARGO_TARGET_DIR="${THREAD_SPAWN_TARGET_DIR}/tokio" cargo build --release)
                    cp "${THREAD_SPAWN_TARGET_DIR}/tokio/release/tokio-task-spawn-bench" \
                        "${THREAD_SPAWN_BUNDLE_DIR}/bin/tokio-task-spawn-bench"
                    ;;
                *)
                    thread_spawn_die "unknown runtime: ${runtime}"
                    ;;
            esac
        done
    fi

    for runtime in "${runtimes[@]}"; do
        local binary
        binary="$(thread_spawn_runtime_binary "${runtime}")"
        [[ -x "${binary}" ]] || thread_spawn_die "binary not found or not executable: ${binary}"
    done
}

thread_spawn_run_binary() {
    local runtime="$1"
    local output_dir="$2"
    local samples="$3"
    local warmup="$4"
    local binary
    binary="$(thread_spawn_runtime_binary "${runtime}")"

    case "${runtime}" in
        go)
            GOMAXPROCS=1 "${binary}" --samples "${samples}" --warmup "${warmup}" --output "${output_dir}"
            ;;
        pthread|tokio)
            "${binary}" --samples "${samples}" --warmup "${warmup}" --output "${output_dir}"
            ;;
        *)
            thread_spawn_die "unknown runtime: ${runtime}"
            ;;
    esac
}
