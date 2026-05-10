#!/usr/bin/env bash
# Run one thread-spawn workload inside a one-vCPU Firecracker microVM.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

if [[ $# -ne 5 ]]; then
    thread_spawn_die "usage: run-firecracker.sh RUNTIME OUTPUT_DIR SAMPLES WARMUP BENCH_CPU"
fi

RUNTIME="$1"
OUTPUT_DIR="$2"
SAMPLES="$3"
WARMUP="$4"
BENCH_CPU="$5"
LABEL="$(thread_spawn_runtime_label "${RUNTIME}")"

mkdir -p "${OUTPUT_DIR}"
exec > >(tee "${OUTPUT_DIR}/run.log") 2>&1

FIRECRACKER_BIN="${FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}}}"
if [[ ! -x "${FIRECRACKER_BIN}" && "${FIRECRACKER_BIN}" == "${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}" ]]; then
    BUILD_FIRECRACKER="${THREAD_SPAWN_FIRECRACKER_BUILD:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/build-firecracker.sh}"
    [[ -x "${BUILD_FIRECRACKER}" ]] || thread_spawn_die "default Firecracker binary missing and builder is not executable: ${BUILD_FIRECRACKER}"
    printf '[thread-spawn][firecracker] default Firecracker binary missing; building via %s\n' "${BUILD_FIRECRACKER}"
    "${BUILD_FIRECRACKER}"
fi
thread_spawn_require_cmd "${FIRECRACKER_BIN}" "install Firecracker or set FIRECRACKER_BIN"
thread_spawn_require_cmd taskset "usually from util-linux"
[[ -r /dev/kvm ]] || thread_spawn_die "/dev/kvm is required for firecracker environment"

KERNEL="${THREAD_SPAWN_FIRECRACKER_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT}}}"
if [[ ! -r "${KERNEL}" && "${KERNEL}" == "${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT}" ]]; then
    DOWNLOAD_KERNEL="${THREAD_SPAWN_FIRECRACKER_KERNEL_DOWNLOAD:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/download-kernel.sh}"
    [[ -x "${DOWNLOAD_KERNEL}" ]] || thread_spawn_die "default Firecracker kernel missing and downloader is not executable: ${DOWNLOAD_KERNEL}"
    printf '[thread-spawn][firecracker] default kernel missing; downloading via %s\n' "${DOWNLOAD_KERNEL}"
    "${DOWNLOAD_KERNEL}"
fi
[[ -r "${KERNEL}" ]] || thread_spawn_die "Firecracker kernel not readable: ${KERNEL}"

INITRD=""
ROOTFS=""
case "${THREAD_SPAWN_VM_BOOT_MODE}" in
    rootfs)
        ROOTFS="${THREAD_SPAWN_ROOTFS:-${THREAD_SPAWN_TARGET_DIR}/vm/rootfs.ext4}"
        if [[ ! -r "${ROOTFS}" || "${THREAD_SPAWN_REBUILD_ROOTFS:-1}" == "1" ]]; then
            ROOTFS="$("${SCRIPT_DIR}/build-rootfs.sh" "${ROOTFS}")"
        fi
        ;;
    initrd)
        INITRD="${THREAD_SPAWN_INITRD:-${THREAD_SPAWN_TARGET_DIR}/vm/initramfs.cpio.gz}"
        if [[ ! -r "${INITRD}" || "${THREAD_SPAWN_REBUILD_INITRD:-1}" == "1" ]]; then
            INITRD="$("${SCRIPT_DIR}/build-initramfs.sh" "${INITRD}")"
        fi
        ;;
    *)
        thread_spawn_die "THREAD_SPAWN_VM_BOOT_MODE must be rootfs or initrd"
        ;;
esac

CONFIG="${OUTPUT_DIR}/firecracker.json"
SERIAL_LOG="${OUTPUT_DIR}/serial.log"
FIRECRACKER_STDERR="${OUTPUT_DIR}/firecracker.stderr.log"
FIRECRACKER_LOG="${OUTPUT_DIR}/firecracker.log"
FIRECRACKER_METRICS="${OUTPUT_DIR}/firecracker-metrics.json"
BOOT_ARGS="console=ttyS0 panic=1 reboot=k quiet pci=off init=/init bench_environment=firecracker bench_runtime=${RUNTIME} bench_samples=${SAMPLES} bench_warmup=${WARMUP}"
if [[ "${THREAD_SPAWN_VM_BOOT_MODE}" == "rootfs" ]]; then
    BOOT_ARGS="root=/dev/vda rw ${BOOT_ARGS}"
fi

python3 - "${CONFIG}" "${KERNEL}" "${INITRD}" "${ROOTFS}" "${THREAD_SPAWN_VM_BOOT_MODE}" "${BOOT_ARGS}" "${THREAD_SPAWN_VM_MEMORY_MB}" "${FIRECRACKER_LOG}" "${FIRECRACKER_METRICS}" <<'PY'
import json
import sys

config_path, kernel, initrd, rootfs, boot_mode, boot_args, memory_mb, log_path, metrics_path = sys.argv[1:]
boot_source = {
    "kernel_image_path": kernel,
    "boot_args": boot_args,
}
drives = []
if boot_mode == "initrd":
    boot_source["initrd_path"] = initrd
else:
    drives.append(
        {
            "drive_id": "rootfs",
            "path_on_host": rootfs,
            "is_root_device": True,
            "is_read_only": False,
        }
    )
config = {
    "boot-source": boot_source,
    "drives": drives,
    "machine-config": {
        "vcpu_count": 1,
        "mem_size_mib": int(memory_mb),
        "smt": False,
    },
    "logger": {
        "log_path": log_path,
        "level": "Info",
        "show_level": True,
        "show_log_origin": True,
    },
    "metrics": {
        "metrics_path": metrics_path,
    },
}
with open(config_path, "w", encoding="utf-8") as f:
    json.dump(config, f, indent=2)
PY

printf '[thread-spawn][firecracker] runtime=%s samples=%s warmup=%s bench_cpu=%s kernel=%s boot_mode=%s\n' \
    "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" "${KERNEL}" "${THREAD_SPAWN_VM_BOOT_MODE}"

BOOT_START_NS="$(date +%s%N)"
set +e
taskset -c "${BENCH_CPU}" \
    "${FIRECRACKER_BIN}" --no-api --config-file "${CONFIG}" \
        > "${SERIAL_LOG}" 2> "${FIRECRACKER_STDERR}" &
FIRECRACKER_PID="$!"
FIRECRACKER_EXIT_STATUS=""
RESULT_EMITTED=0
TERMINATED_AFTER_RESULT=0
DEADLINE_SECONDS=$((SECONDS + THREAD_SPAWN_VM_TIMEOUT_SECONDS))

while kill -0 "${FIRECRACKER_PID}" 2>/dev/null; do
    if grep -q 'HF_THREAD_SPAWN_RESULTS_END' "${SERIAL_LOG}" 2>/dev/null; then
        RESULT_EMITTED=1
        TERMINATED_AFTER_RESULT=1
        kill "${FIRECRACKER_PID}" 2>/dev/null || true
        break
    fi
    if (( SECONDS >= DEADLINE_SECONDS )); then
        kill "${FIRECRACKER_PID}" 2>/dev/null || true
        FIRECRACKER_EXIT_STATUS=124
        break
    fi
    sleep 0.05
done

wait "${FIRECRACKER_PID}"
WAIT_STATUS="$?"
if [[ -z "${FIRECRACKER_EXIT_STATUS}" ]]; then
    FIRECRACKER_EXIT_STATUS="${WAIT_STATUS}"
fi
if [[ "${RESULT_EMITTED}" -eq 0 ]] \
    && grep -q 'HF_THREAD_SPAWN_RESULTS_END' "${SERIAL_LOG}" 2>/dev/null; then
    RESULT_EMITTED=1
fi
set -e
BOOT_END_NS="$(date +%s%N)"

if [[ "${RESULT_EMITTED}" -ne 1 && "${FIRECRACKER_EXIT_STATUS}" -ne 0 ]]; then
    thread_spawn_die "Firecracker exited with status ${FIRECRACKER_EXIT_STATUS}; see ${FIRECRACKER_STDERR} and ${SERIAL_LOG}"
fi
if [[ "${RESULT_EMITTED}" -eq 1 && "${FIRECRACKER_EXIT_STATUS}" -ne 0 ]]; then
    printf '[thread-spawn][firecracker] collected serial payload; Firecracker exit status after cleanup: %s\n' "${FIRECRACKER_EXIT_STATUS}"
fi

"${SCRIPT_DIR}/extract-serial-results.py" "${SERIAL_LOG}" "${OUTPUT_DIR}"

thread_spawn_write_metadata_common "${OUTPUT_DIR}/metadata.env" firecracker "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"
{
    printf 'FIRECRACKER_BIN=%s\n' "${FIRECRACKER_BIN}"
    printf 'FIRECRACKER_BIN_DEFAULT=%s\n' "${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}"
    printf 'FIRECRACKER_VERSION=%s\n' "$("${FIRECRACKER_BIN}" --version 2>/dev/null | head -n1 || printf 'unknown')"
    printf 'FIRECRACKER_KERNEL=%s\n' "${KERNEL}"
    printf 'FIRECRACKER_KERNEL_DEFAULT=%s\n' "${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT}"
    if [[ -f "${KERNEL}.metadata.env" ]]; then
        cat "${KERNEL}.metadata.env"
    fi
    printf 'FIRECRACKER_BOOT_MODE=%s\n' "${THREAD_SPAWN_VM_BOOT_MODE}"
    printf 'FIRECRACKER_ROOTFS=%s\n' "${ROOTFS:-none}"
    printf 'FIRECRACKER_INITRD=%s\n' "${INITRD:-none}"
    printf 'FIRECRACKER_BOOT_ARGS=%s\n' "${BOOT_ARGS}"
    printf 'FIRECRACKER_BOOT_ELAPSED_NS=%s\n' "$((BOOT_END_NS - BOOT_START_NS))"
    printf 'FIRECRACKER_EXIT_STATUS=%s\n' "${FIRECRACKER_EXIT_STATUS}"
    printf 'FIRECRACKER_RESULT_EMITTED=%s\n' "${RESULT_EMITTED}"
    printf 'FIRECRACKER_TERMINATED_AFTER_RESULT=%s\n' "${TERMINATED_AFTER_RESULT}"
    printf 'FIRECRACKER_MEMORY_MB=%s\n' "${THREAD_SPAWN_VM_MEMORY_MB}"
    printf 'FIRECRACKER_VCPUS=1\n'
    if [[ -f "${OUTPUT_DIR}/metadata.guest.env" ]]; then
        cat "${OUTPUT_DIR}/metadata.guest.env"
    fi
} >> "${OUTPUT_DIR}/metadata.env"

"${SCRIPT_DIR}/validate_leaf.py" "${OUTPUT_DIR}/aggregated.csv"
printf '[thread-spawn][firecracker] %s results in %s\n' "${LABEL}" "${OUTPUT_DIR}"
