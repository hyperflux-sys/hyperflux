#!/usr/bin/env bash
# Canonical pthread/Go/Tokio thread-spawn comparator suite.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/common.sh"

usage() {
    cat <<'EOF'
Usage: bench/thread-spawn/run.sh [OPTIONS]

Options:
  --environment host|docker|qemu|firecracker|all
  --runtime pthread|go|tokio|all
  --samples N
  --warmup N
  --bench-cpu CPU
  --results-dir DIR
  --hyperflux-results DIR
  --tsc-khz KHZ
  -h, --help

Environment-compatible defaults:
  SAMPLES=1000 WARMUP=30 BENCH_CPU=<cpu2-if-present-else-cpu0> SKIP_BUILD=0
EOF
}

expand_environment() {
    case "$1" in
        host|docker|qemu|firecracker) printf '%s\n' "$1" ;;
        all) printf '%s\n' host docker qemu firecracker ;;
        *) thread_spawn_die "unknown environment: $1" ;;
    esac
}

expand_runtime() {
    case "$1" in
        pthread|go|tokio) printf '%s\n' "$1" ;;
        all) printf '%s\n' pthread go tokio ;;
        *) thread_spawn_die "unknown runtime: $1" ;;
    esac
}

ENVIRONMENT="${THREAD_SPAWN_ENVIRONMENT:-host}"
RUNTIME="${THREAD_SPAWN_RUNTIME:-all}"
SAMPLES="${SAMPLES:-1000}"
WARMUP="${WARMUP:-30}"
BENCH_CPU="${BENCH_CPU:-$(thread_spawn_default_cpu)}"
SKIP_BUILD="${SKIP_BUILD:-0}"
TIMESTAMP="$(date +%Y%m%d_%H%M%S_%N)_$$"
RESULTS_DIR="${RESULTS_DIR:-${REPO_ROOT}/results/thread-spawn/${TIMESTAMP}}"
HYPERFLUX_RESULTS=""
TSC_KHZ=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --environment)
            [[ $# -ge 2 ]] || thread_spawn_die "--environment requires a value"
            ENVIRONMENT="$2"; shift 2 ;;
        --runtime)
            [[ $# -ge 2 ]] || thread_spawn_die "--runtime requires a value"
            RUNTIME="$2"; shift 2 ;;
        --samples)
            [[ $# -ge 2 ]] || thread_spawn_die "--samples requires a value"
            SAMPLES="$2"; shift 2 ;;
        --warmup)
            [[ $# -ge 2 ]] || thread_spawn_die "--warmup requires a value"
            WARMUP="$2"; shift 2 ;;
        --bench-cpu)
            [[ $# -ge 2 ]] || thread_spawn_die "--bench-cpu requires a value"
            BENCH_CPU="$2"; shift 2 ;;
        --results-dir)
            [[ $# -ge 2 ]] || thread_spawn_die "--results-dir requires a value"
            RESULTS_DIR="$2"; shift 2 ;;
        --hyperflux-results)
            [[ $# -ge 2 ]] || thread_spawn_die "--hyperflux-results requires a value"
            HYPERFLUX_RESULTS="$2"; shift 2 ;;
        --tsc-khz)
            [[ $# -ge 2 ]] || thread_spawn_die "--tsc-khz requires a value"
            TSC_KHZ="$2"; shift 2 ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            thread_spawn_die "unknown argument: $1" ;;
    esac
done

[[ "${SAMPLES}" =~ ^[0-9]+$ && "${SAMPLES}" -gt 0 ]] || thread_spawn_die "--samples must be a positive integer"
[[ "${WARMUP}" =~ ^[0-9]+$ ]] || thread_spawn_die "--warmup must be a non-negative integer"

mapfile -t ENVIRONMENTS < <(expand_environment "${ENVIRONMENT}")
mapfile -t RUNTIMES < <(expand_runtime "${RUNTIME}")

mkdir -p "${RESULTS_DIR}"
exec > >(tee "${RESULTS_DIR}/run.log") 2>&1

printf '[thread-spawn] results_dir=%s\n' "${RESULTS_DIR}"
printf '[thread-spawn] environments=%s runtimes=%s samples=%s warmup=%s bench_cpu=%s\n' \
    "$(thread_spawn_join_by_comma "${ENVIRONMENTS[@]}")" \
    "$(thread_spawn_join_by_comma "${RUNTIMES[@]}")" \
    "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"

thread_spawn_build_bundle "${SKIP_BUILD}" "${RUNTIMES[@]}"

for environment in "${ENVIRONMENTS[@]}"; do
    if [[ "${environment}" == "docker" ]]; then
        thread_spawn_require_cmd docker "install Docker or run host mode"
        printf '[thread-spawn] building Docker image %s...\n' "${THREAD_SPAWN_IMAGE}"
        docker build -q -t "${THREAD_SPAWN_IMAGE}" "${THREAD_SPAWN_DIR}" >/dev/null
        export THREAD_SPAWN_DOCKER_IMAGE_READY=1
        break
    fi
done

for environment in "${ENVIRONMENTS[@]}"; do
    for runtime in "${RUNTIMES[@]}"; do
        leaf_dir="${RESULTS_DIR}/env/${environment}/${runtime}"
        mkdir -p "${leaf_dir}"
        printf '[thread-spawn] running environment=%s runtime=%s\n' "${environment}" "${runtime}"
        case "${environment}" in
            host) "${SCRIPT_DIR}/scripts/run-host.sh" "${runtime}" "${leaf_dir}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" ;;
            docker) "${SCRIPT_DIR}/scripts/run-docker.sh" "${runtime}" "${leaf_dir}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" ;;
            qemu) "${SCRIPT_DIR}/scripts/run-qemu.sh" "${runtime}" "${leaf_dir}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" ;;
            firecracker) "${SCRIPT_DIR}/scripts/run-firecracker.sh" "${runtime}" "${leaf_dir}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" ;;
            *) thread_spawn_die "unknown environment: ${environment}" ;;
        esac
    done
done

"${SCRIPT_DIR}/scripts/collect-suite-results.py" "${RESULTS_DIR}"

{
    printf 'BENCHMARK=thread-spawn\n'
    printf 'ENVIRONMENTS=%s\n' "$(thread_spawn_join_by_comma "${ENVIRONMENTS[@]}")"
    printf 'RUNTIMES=%s\n' "$(thread_spawn_join_by_comma "${RUNTIMES[@]}")"
    printf 'UNIT=ns\n'
    printf 'SAMPLES=%s\n' "${SAMPLES}"
    printf 'WARMUP=%s\n' "${WARMUP}"
    printf 'BENCH_CPU=%s\n' "${BENCH_CPU}"
    printf 'GIT_COMMIT=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || printf 'unknown')"
    printf 'HOSTNAME=%s\n' "$(hostname)"
    printf 'HOST_KERNEL=%s\n' "$(uname -r)"
    printf 'DATE_UTC=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} > "${RESULTS_DIR}/metadata.env"

if [[ -n "${HYPERFLUX_RESULTS}" ]]; then
    compare_args=(--thread-spawn "${RESULTS_DIR}" --uthread "${HYPERFLUX_RESULTS}" --output "${RESULTS_DIR}/comparison.csv")
    if [[ -n "${TSC_KHZ}" ]]; then
        compare_args+=(--tsc-khz "${TSC_KHZ}")
    fi
    "${SCRIPT_DIR}/scripts/compare-hyperflux.py" "${compare_args[@]}"
fi

printf '[thread-spawn] suite aggregated.csv:\n'
cat "${RESULTS_DIR}/aggregated.csv"
printf '[thread-spawn] results in %s\n' "${RESULTS_DIR}"
