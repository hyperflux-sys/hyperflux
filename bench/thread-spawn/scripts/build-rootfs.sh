#!/usr/bin/env bash
# Build a minimal ext4 rootfs containing busybox and the benchmark bundle.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

OUT="${1:-${THREAD_SPAWN_TARGET_DIR}/vm/rootfs.ext4}"
INITRD_SCRATCH="${THREAD_SPAWN_TARGET_DIR}/vm/rootfs-scratch.cpio.gz"
ROOT="${THREAD_SPAWN_TARGET_DIR}/vm/initramfs-root"

thread_spawn_require_cmd mkfs.ext4 "install e2fsprogs to build the VM rootfs"

"${SCRIPT_DIR}/build-initramfs.sh" "${INITRD_SCRATCH}" >/dev/null

mkdir -p "$(dirname "${OUT}")"
rm -f "${OUT}"
truncate -s "${THREAD_SPAWN_ROOTFS_MB}M" "${OUT}"
mkfs.ext4 -q -F -d "${ROOT}" "${OUT}"

printf '%s\n' "${OUT}"
