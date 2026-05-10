#!/usr/bin/env bash
# Build a minimal initramfs containing busybox and the benchmark bundle.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

OUT="${1:-${THREAD_SPAWN_TARGET_DIR}/vm/initramfs.cpio.gz}"
ROOT="${THREAD_SPAWN_TARGET_DIR}/vm/initramfs-root"

thread_spawn_require_cmd cpio "install cpio to build the VM initramfs"
thread_spawn_require_cmd gzip "install gzip to build the VM initramfs"
thread_spawn_require_cmd ldd "install libc-bin to collect dynamic library dependencies"

BUSYBOX="${THREAD_SPAWN_BUSYBOX:-$(command -v busybox || true)}"
if [[ -z "${BUSYBOX}" || ! -x "${BUSYBOX}" ]]; then
    thread_spawn_die "busybox required for VM initramfs; set THREAD_SPAWN_BUSYBOX=/path/to/busybox"
fi

copy_with_parents() {
    local src="$1"
    local dst="${ROOT}${src}"
    mkdir -p "$(dirname "${dst}")"
    cp -L "${src}" "${dst}"
}

copy_elf_deps() {
    local binary="$1"
    local deps
    deps="$(ldd "${binary}" 2>/dev/null || true)"
    while IFS= read -r line; do
        [[ -n "${line}" ]] || continue
        set -- ${line}
        for token in "$@"; do
            case "${token}" in
                /*)
                    if [[ -f "${token}" ]]; then
                        copy_with_parents "${token}"
                    fi
                    ;;
            esac
        done
    done <<< "${deps}"
}

rm -rf "${ROOT}"
mkdir -p "${ROOT}"/{bench/bin,bin,dev,proc,sys,tmp,out,sbin,lib,lib64,usr/lib,usr/lib64}

cp "${THREAD_SPAWN_DIR}/guest/init.sh" "${ROOT}/init"
chmod +x "${ROOT}/init"

cp -L "${BUSYBOX}" "${ROOT}/bin/busybox"
chmod +x "${ROOT}/bin/busybox"
for applet in sh mount mkdir cat uname tar gzip base64 poweroff reboot sleep sync; do
    ln -sf busybox "${ROOT}/bin/${applet}"
done
ln -sf /bin/busybox "${ROOT}/sbin/poweroff"
ln -sf /bin/busybox "${ROOT}/sbin/reboot"

for runtime in pthread go tokio; do
    binary="$(thread_spawn_runtime_binary "${runtime}")"
    cp "${binary}" "${ROOT}/bench/bin/$(basename "${binary}")"
    chmod +x "${ROOT}/bench/bin/$(basename "${binary}")"
    copy_elf_deps "${binary}"
done
copy_elf_deps "${BUSYBOX}"

mkdir -p "$(dirname "${OUT}")"
(cd "${ROOT}" && find . -print0 | cpio --null -o --format=newc 2>/dev/null | gzip -9 > "${OUT}")

printf '%s\n' "${OUT}"
