#!/usr/bin/env bash
# Entrypoint used by the Docker environment runner.

set -euo pipefail

runtime="${THREAD_SPAWN_RUNTIME:?THREAD_SPAWN_RUNTIME is required}"
samples="${SAMPLES:?SAMPLES is required}"
warmup="${WARMUP:?WARMUP is required}"
output_dir="${THREAD_SPAWN_OUTPUT_DIR:-/out}"

case "${runtime}" in
    pthread) binary="/bench/bin/pthread_create_join" ;;
    go) binary="/bench/bin/go_goroutine_spawn" ;;
    tokio) binary="/bench/bin/tokio-task-spawn-bench" ;;
    *) echo "[thread-spawn][docker][error] unknown runtime: ${runtime}" >&2; exit 1 ;;
esac

mkdir -p "${output_dir}"
if [[ "${runtime}" == "go" ]]; then
    export GOMAXPROCS=1
fi

"${binary}" --samples "${samples}" --warmup "${warmup}" --output "${output_dir}"

{
    printf 'GUEST_KERNEL=%s\n' "$(uname -r)"
    printf 'CONTAINER_IMAGE_ID=%s\n' "${THREAD_SPAWN_IMAGE_ID:-unknown}"
} >> "${output_dir}/metadata.guest.env"
