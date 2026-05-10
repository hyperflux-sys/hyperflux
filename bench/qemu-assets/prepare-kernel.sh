#!/usr/bin/env bash
# Prepare a readable host kernel copy for QEMU benchmark boots.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KERNEL_SRC="${QEMU_KERNEL_SRC:-/boot/vmlinuz-$(uname -r)}"
OUT="${QEMU_KERNEL_OUT:-${SCRIPT_DIR}/vmlinuz}"

if [[ ! -e "${KERNEL_SRC}" ]]; then
    printf '[qemu-assets][error] source kernel does not exist: %s\n' "${KERNEL_SRC}" >&2
    exit 1
fi

mkdir -p "$(dirname "${OUT}")"
tmp="${OUT}.tmp.$$"
trap 'rm -f "${tmp}"' EXIT

if [[ -r "${KERNEL_SRC}" ]]; then
    cp "${KERNEL_SRC}" "${tmp}"
else
    command -v sudo >/dev/null 2>&1 || {
        printf '[qemu-assets][error] source kernel is not readable and sudo is unavailable: %s\n' "${KERNEL_SRC}" >&2
        exit 1
    }
    sudo cp "${KERNEL_SRC}" "${tmp}"
    sudo chown "$(id -u):$(id -g)" "${tmp}"
fi

chmod 0644 "${tmp}"
mv "${tmp}" "${OUT}"
trap - EXIT

{
    printf 'QEMU_KERNEL_SRC=%s\n' "${KERNEL_SRC}"
    printf 'QEMU_KERNEL_PATH=%s\n' "${OUT}"
    printf 'HOST_KERNEL_RELEASE=%s\n' "$(uname -r)"
    printf 'DATE_UTC=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if command -v sha256sum >/dev/null 2>&1; then
        printf 'QEMU_KERNEL_SHA256=%s\n' "$(sha256sum "${OUT}" | awk '{print $1}')"
    fi
} > "${OUT}.metadata.env"

printf '[qemu-assets] copied kernel: %s -> %s\n' "${KERNEL_SRC}" "${OUT}"
printf '[qemu-assets] wrote metadata: %s\n' "${OUT}.metadata.env"
