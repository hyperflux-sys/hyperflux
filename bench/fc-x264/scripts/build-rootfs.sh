#!/usr/bin/env bash
# Build an ext4 rootfs containing busybox and the x264 Linux server.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${BENCH_DIR}/../.." && pwd)"

OUT="${1:-${BENCH_DIR}/target/rootfs.ext4}"
ROOT="${BENCH_DIR}/target/rootfs-root"
ROOTFS_MB="${FC_X264_ROOTFS_MB:-256}"
SERVER_BIN="${X264_LINUX_BIN:-}"

die() {
  echo "[fc-x264][rootfs] ERROR: $*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 required ($2)"
}

require_cmd mkfs.ext4 "install e2fsprogs"
require_cmd ldd "install libc-bin"

BUSYBOX="${FC_X264_BUSYBOX:-$(command -v busybox || true)}"
[[ -n "${BUSYBOX}" && -x "${BUSYBOX}" ]] || die "busybox required; set FC_X264_BUSYBOX=/path/to/busybox"

if [[ -z "${SERVER_BIN}" ]]; then
  ( cd "${REPO_ROOT}/hyperflux/apps/x264" && \
    cargo build -p x264-linux --release --target x86_64-unknown-linux-gnu ) >/dev/null
  SERVER_BIN="${REPO_ROOT}/hyperflux/apps/x264/target/x86_64-unknown-linux-gnu/release/x264-linux"
fi
[[ -x "${SERVER_BIN}" ]] || die "x264-linux binary not executable: ${SERVER_BIN}"

copy_with_parents() {
  local src="$1"
  local dst="${ROOT}${src}"
  mkdir -p "$(dirname "${dst}")"
  cp -L "${src}" "${dst}"
}

copy_elf_deps() {
  local binary="$1"
  local deps token
  deps="$(ldd "${binary}" 2>/dev/null || true)"
  while IFS= read -r line; do
    [[ -n "${line}" ]] || continue
    for token in ${line}; do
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
mkdir -p "${ROOT}"/{bin,sbin,dev,proc,sys,tmp,run,etc,usr/bin,lib,lib64,usr/lib,usr/lib64}

cp "${BENCH_DIR}/guest/init.sh" "${ROOT}/init"
chmod +x "${ROOT}/init"

cp -L "${BUSYBOX}" "${ROOT}/bin/busybox"
chmod +x "${ROOT}/bin/busybox"
for applet in sh mount mkdir rm cat uname poweroff reboot sleep sync ip ifconfig route nc taskset; do
  ln -sf busybox "${ROOT}/bin/${applet}"
done
ln -sf /bin/busybox "${ROOT}/sbin/poweroff"
ln -sf /bin/busybox "${ROOT}/sbin/reboot"

cp "${SERVER_BIN}" "${ROOT}/usr/bin/x264-linux"
chmod +x "${ROOT}/usr/bin/x264-linux"

cat >"${ROOT}/etc/passwd" <<'EOF'
root:x:0:0:root:/root:/bin/sh
EOF
cat >"${ROOT}/etc/group" <<'EOF'
root:x:0:
EOF
cat >"${ROOT}/etc/nsswitch.conf" <<'EOF'
passwd: files
group: files
shadow: files
hosts: files dns
EOF

copy_elf_deps "${BUSYBOX}"
copy_elf_deps "${SERVER_BIN}"
for nss in /lib/x86_64-linux-gnu/libnss_files.so.2 /usr/lib/x86_64-linux-gnu/libnss_files.so.2; do
  [[ -f "${nss}" ]] && copy_with_parents "${nss}"
done

mkdir -p "$(dirname "${OUT}")"
rm -f "${OUT}"
truncate -s "${ROOTFS_MB}M" "${OUT}"
mkfs.ext4 -q -F -d "${ROOT}" "${OUT}"

printf '%s\n' "${OUT}"
