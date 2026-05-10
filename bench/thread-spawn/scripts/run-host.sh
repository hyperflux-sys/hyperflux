#!/usr/bin/env bash
# Run one thread-spawn workload directly on the host.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

if [[ $# -ne 5 ]]; then
    thread_spawn_die "usage: run-host.sh RUNTIME OUTPUT_DIR SAMPLES WARMUP BENCH_CPU"
fi

RUNTIME="$1"
OUTPUT_DIR="$2"
SAMPLES="$3"
WARMUP="$4"
BENCH_CPU="$5"
LABEL="$(thread_spawn_runtime_label "${RUNTIME}")"

mkdir -p "${OUTPUT_DIR}"
exec > >(tee "${OUTPUT_DIR}/run.log") 2>&1

thread_spawn_require_cmd taskset "usually from util-linux"

GOVERNOR="$(thread_spawn_cpu_governor)"
NO_TURBO="$(thread_spawn_no_turbo)"
if [[ "${GOVERNOR}" != "performance" ]]; then
    printf '[thread-spawn][host][warn] CPU governor is %s, not performance\n' "${GOVERNOR}"
fi
if [[ "${NO_TURBO}" == "0" ]]; then
    printf '[thread-spawn][host][warn] Turbo boost is enabled; results may be noisy\n'
fi

printf '[thread-spawn][host] runtime=%s samples=%s warmup=%s bench_cpu=%s\n' \
    "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"

case "${RUNTIME}" in
    go)
        GOMAXPROCS=1 taskset -c "${BENCH_CPU}" "$(thread_spawn_runtime_binary "${RUNTIME}")" \
            --samples "${SAMPLES}" --warmup "${WARMUP}" --output "${OUTPUT_DIR}"
        ;;
    pthread|tokio)
        taskset -c "${BENCH_CPU}" "$(thread_spawn_runtime_binary "${RUNTIME}")" \
            --samples "${SAMPLES}" --warmup "${WARMUP}" --output "${OUTPUT_DIR}"
        ;;
    *)
        thread_spawn_die "unknown runtime: ${RUNTIME}"
        ;;
esac

thread_spawn_write_metadata_common "${OUTPUT_DIR}/metadata.env" host "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"
{
    printf 'HOST_EXECUTION=taskset\n'
    printf 'HOST_AFFINITY_CPU=%s\n' "${BENCH_CPU}"
    if [[ "${RUNTIME}" == "go" ]]; then
        printf 'GOMAXPROCS=1\n'
    fi
    if [[ "${RUNTIME}" == "tokio" ]]; then
        printf 'TOKIO_RUNTIME=current_thread\n'
    fi
} >> "${OUTPUT_DIR}/metadata.env"

"${SCRIPT_DIR}/validate_leaf.py" "${OUTPUT_DIR}/aggregated.csv"
printf '[thread-spawn][host] %s results in %s\n' "${LABEL}" "${OUTPUT_DIR}"
