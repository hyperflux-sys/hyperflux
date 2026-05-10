#!/usr/bin/env bash
# Run one thread-spawn workload inside a Docker container.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

if [[ $# -ne 5 ]]; then
    thread_spawn_die "usage: run-docker.sh RUNTIME OUTPUT_DIR SAMPLES WARMUP BENCH_CPU"
fi

RUNTIME="$1"
OUTPUT_DIR="$2"
SAMPLES="$3"
WARMUP="$4"
BENCH_CPU="$5"
LABEL="$(thread_spawn_runtime_label "${RUNTIME}")"

mkdir -p "${OUTPUT_DIR}"
exec > >(tee "${OUTPUT_DIR}/run.log") 2>&1

thread_spawn_require_cmd docker "install Docker or run host mode"

if [[ "${THREAD_SPAWN_DOCKER_IMAGE_READY:-0}" != "1" ]]; then
    printf '[thread-spawn][docker] building image %s...\n' "${THREAD_SPAWN_IMAGE}"
    docker build -q -t "${THREAD_SPAWN_IMAGE}" "${THREAD_SPAWN_DIR}" >/dev/null
else
    printf '[thread-spawn][docker] using prebuilt image %s\n' "${THREAD_SPAWN_IMAGE}"
fi
IMAGE_ID="$(docker image inspect "${THREAD_SPAWN_IMAGE}" --format '{{.Id}}' 2>/dev/null || printf 'unknown')"

printf '[thread-spawn][docker] runtime=%s samples=%s warmup=%s cpuset=%s\n' \
    "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"

docker run --rm \
    --cpuset-cpus "${BENCH_CPU}" \
    --network none \
    -e "THREAD_SPAWN_RUNTIME=${RUNTIME}" \
    -e "THREAD_SPAWN_OUTPUT_DIR=/out" \
    -e "THREAD_SPAWN_IMAGE_ID=${IMAGE_ID}" \
    -e "SAMPLES=${SAMPLES}" \
    -e "WARMUP=${WARMUP}" \
    -e "GOMAXPROCS=1" \
    -v "${THREAD_SPAWN_BUNDLE_DIR}:/bench:ro" \
    -v "${OUTPUT_DIR}:/out" \
    "${THREAD_SPAWN_IMAGE}"

thread_spawn_write_metadata_common "${OUTPUT_DIR}/metadata.env" docker "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"
{
    printf 'DOCKER_IMAGE=%s\n' "${THREAD_SPAWN_IMAGE}"
    printf 'DOCKER_IMAGE_ID=%s\n' "${IMAGE_ID}"
    printf 'DOCKER_CPUSET_CPUS=%s\n' "${BENCH_CPU}"
    printf 'DOCKER_VERSION=%s\n' "$(docker --version 2>/dev/null || printf 'unknown')"
    if [[ -f "${OUTPUT_DIR}/metadata.guest.env" ]]; then
        cat "${OUTPUT_DIR}/metadata.guest.env"
    fi
} >> "${OUTPUT_DIR}/metadata.env"

"${SCRIPT_DIR}/validate_leaf.py" "${OUTPUT_DIR}/aggregated.csv"
printf '[thread-spawn][docker] %s results in %s\n' "${LABEL}" "${OUTPUT_DIR}"
