#!/usr/bin/env bash
# Run one thread-spawn workload inside a one-vCPU QEMU/KVM guest.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

if [[ $# -ne 5 ]]; then
    thread_spawn_die "usage: run-qemu.sh RUNTIME OUTPUT_DIR SAMPLES WARMUP BENCH_CPU"
fi

RUNTIME="$1"
OUTPUT_DIR="$2"
SAMPLES="$3"
WARMUP="$4"
BENCH_CPU="$5"
LABEL="$(thread_spawn_runtime_label "${RUNTIME}")"

mkdir -p "${OUTPUT_DIR}"
exec > >(tee "${OUTPUT_DIR}/run.log") 2>&1

thread_spawn_require_cmd qemu-system-x86_64 "install QEMU system emulator"
thread_spawn_require_cmd taskset "usually from util-linux"
[[ -r /dev/kvm ]] || thread_spawn_die "/dev/kvm is required for qemu environment"

KERNEL="${THREAD_SPAWN_QEMU_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}}}"
if [[ ! -r "${KERNEL}" && "${KERNEL}" == "${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}" ]]; then
    PREPARE_QEMU_KERNEL="${THREAD_SPAWN_QEMU_KERNEL_PREPARE:-${THREAD_SPAWN_QEMU_ASSETS_DIR}/prepare-kernel.sh}"
    [[ -x "${PREPARE_QEMU_KERNEL}" ]] || thread_spawn_die "QEMU kernel missing and prepare script is not executable: ${PREPARE_QEMU_KERNEL}"
    printf '[thread-spawn][qemu] default QEMU kernel missing; preparing via %s\n' "${PREPARE_QEMU_KERNEL}"
    QEMU_KERNEL_OUT="${KERNEL}" "${PREPARE_QEMU_KERNEL}"
fi
[[ -r "${KERNEL}" ]] || thread_spawn_die "QEMU kernel not readable: ${KERNEL}; set THREAD_SPAWN_QEMU_KERNEL"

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

SERIAL_LOG="${OUTPUT_DIR}/serial.log"
QEMU_STDERR="${OUTPUT_DIR}/qemu.stderr.log"
BOOT_ARGS="console=ttyS0 panic=1 reboot=t quiet init=/init bench_environment=qemu bench_runtime=${RUNTIME} bench_samples=${SAMPLES} bench_warmup=${WARMUP}"
if [[ "${THREAD_SPAWN_VM_BOOT_MODE}" == "rootfs" ]]; then
    BOOT_ARGS="root=/dev/vda rw ${BOOT_ARGS}"
fi

printf '[thread-spawn][qemu] runtime=%s samples=%s warmup=%s bench_cpu=%s kernel=%s boot_mode=%s\n' \
    "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}" "${KERNEL}" "${THREAD_SPAWN_VM_BOOT_MODE}"

qemu_args=(
    -enable-kvm
    -cpu host
    -smp 1
    -m "${THREAD_SPAWN_VM_MEMORY_MB}"
    -nodefaults
    -no-reboot
    -display none
    -monitor none
    -serial "file:${SERIAL_LOG}"
    -kernel "${KERNEL}"
    -append "${BOOT_ARGS}"
)
if [[ "${THREAD_SPAWN_VM_BOOT_MODE}" == "rootfs" ]]; then
    qemu_args+=(-drive "file=${ROOTFS},format=raw,if=virtio,readonly=off")
else
    qemu_args+=(-initrd "${INITRD}")
fi

BOOT_START_NS="$(date +%s%N)"
timeout "${THREAD_SPAWN_VM_TIMEOUT_SECONDS}" \
    taskset -c "${BENCH_CPU}" \
    qemu-system-x86_64 "${qemu_args[@]}" \
        2> "${QEMU_STDERR}"
BOOT_END_NS="$(date +%s%N)"

"${SCRIPT_DIR}/extract-serial-results.py" "${SERIAL_LOG}" "${OUTPUT_DIR}"

thread_spawn_write_metadata_common "${OUTPUT_DIR}/metadata.env" qemu "${RUNTIME}" "${SAMPLES}" "${WARMUP}" "${BENCH_CPU}"
{
    printf 'QEMU_VERSION=%s\n' "$(qemu-system-x86_64 --version | head -n1)"
    printf 'QEMU_KERNEL=%s\n' "${KERNEL}"
    printf 'QEMU_BOOT_MODE=%s\n' "${THREAD_SPAWN_VM_BOOT_MODE}"
    printf 'QEMU_ROOTFS=%s\n' "${ROOTFS:-none}"
    printf 'QEMU_INITRD=%s\n' "${INITRD:-none}"
    printf 'QEMU_BOOT_ARGS=%s\n' "${BOOT_ARGS}"
    printf 'QEMU_BOOT_ELAPSED_NS=%s\n' "$((BOOT_END_NS - BOOT_START_NS))"
    printf 'QEMU_MEMORY_MB=%s\n' "${THREAD_SPAWN_VM_MEMORY_MB}"
    printf 'QEMU_VCPUS=1\n'
    if [[ -f "${OUTPUT_DIR}/metadata.guest.env" ]]; then
        cat "${OUTPUT_DIR}/metadata.guest.env"
    fi
} >> "${OUTPUT_DIR}/metadata.env"

"${SCRIPT_DIR}/validate_leaf.py" "${OUTPUT_DIR}/aggregated.csv"
printf '[thread-spawn][qemu] %s results in %s\n' "${LABEL}" "${OUTPUT_DIR}"
