#!/usr/bin/env bash
# Build a tiny initramfs that observes guest-visible CPU hotplug state.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/hotplug-common.sh"

OUT="${1:-${HOTPLUG_REPO_ROOT}/bench/core-realloc/target/hotplug-initramfs.cpio.gz}"
case "${OUT}" in
  /*) ;;
  *) OUT="$(pwd)/${OUT}" ;;
esac
ROOT="${HOTPLUG_REPO_ROOT}/bench/core-realloc/target/initramfs-root"
BUSYBOX="${HOTPLUG_BUSYBOX:-$(command -v busybox || true)}"

hotplug_require_cmd cpio "install cpio"
hotplug_require_cmd gzip "install gzip"
hotplug_require_cmd ldd "install libc-bin"
[[ -n "${BUSYBOX}" && -x "${BUSYBOX}" ]] || hotplug_die "busybox is required; set HOTPLUG_BUSYBOX=/path/to/busybox"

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
    # shellcheck disable=SC2086 # ldd output is intentionally tokenized.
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
  done <<<"${deps}"
}

rm -rf "${ROOT}"
mkdir -p "${ROOT}"/{bin,dev,proc,sys,tmp,sbin,lib,lib64,usr/lib,usr/lib64}

cp "${HOTPLUG_REPO_ROOT}/bench/core-realloc/guest/init.sh" "${ROOT}/init"
chmod +x "${ROOT}/init"

cp -L "${BUSYBOX}" "${ROOT}/bin/busybox"
chmod +x "${ROOT}/bin/busybox"
for applet in sh mount mkdir cat echo sleep usleep poweroff reboot grep sed awk tee date uname; do
  ln -sf busybox "${ROOT}/bin/${applet}"
done
ln -sf /bin/busybox "${ROOT}/sbin/poweroff"
ln -sf /bin/busybox "${ROOT}/sbin/reboot"

copy_elf_deps "${BUSYBOX}"

mkdir -p "$(dirname "${OUT}")"
(cd "${ROOT}" && find . -print0 | cpio --null -o --format=newc 2>/dev/null | gzip -9 >"${OUT}")

printf '%s\n' "${OUT}"
