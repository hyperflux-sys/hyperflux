#!/usr/bin/env bash
# Build an ext4 rootfs containing busybox, upstream memcached, and runtime libs.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${BENCH_DIR}/../.." && pwd)"

OUT="${1:-${BENCH_DIR}/target/rootfs.ext4}"
ROOT="${BENCH_DIR}/target/rootfs-root"
ROOTFS_MB="${FC_MEMCACHED_ROOTFS_MB:-256}"
MEMCACHED_BIN="${MEMCACHED_UPSTREAM_BIN:-}"
MEMCACHED_DRIVER_BIN="${MEMCACHED_DRIVER_BIN:-}"
MEMCACHED_NOOP_BIN="${MEMCACHED_NOOP_BIN:-}"

die() {
  echo "[fc-memcached][rootfs] ERROR: $*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 required ($2)"
}

require_cmd mkfs.ext4 "install e2fsprogs"
require_cmd ldd "install libc-bin"

BUSYBOX="${FC_MEMCACHED_BUSYBOX:-$(command -v busybox || true)}"
[[ -n "${BUSYBOX}" && -x "${BUSYBOX}" ]] || die "busybox required; set FC_MEMCACHED_BUSYBOX=/path/to/busybox"

if [[ -z "${MEMCACHED_BIN}" ]]; then
  MEMCACHED_BIN="$("${REPO_ROOT}/eval/memcached/scripts/build-upstream.sh")"
fi
[[ -x "${MEMCACHED_BIN}" ]] || die "memcached binary not executable: ${MEMCACHED_BIN}"

if [[ -z "${MEMCACHED_NOOP_BIN}" ]]; then
  cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release --bin memcached-noop-server >/dev/null
  MEMCACHED_NOOP_BIN="${REPO_ROOT}/eval/memcached/target/release/memcached-noop-server"
fi
[[ -x "${MEMCACHED_NOOP_BIN}" ]] || die "memcached noop binary not executable: ${MEMCACHED_NOOP_BIN}"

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
    # shellcheck disable=SC2086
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

cp "${MEMCACHED_BIN}" "${ROOT}/usr/bin/memcached"
chmod +x "${ROOT}/usr/bin/memcached"
cp "${MEMCACHED_NOOP_BIN}" "${ROOT}/usr/bin/memcached-noop-server"
chmod +x "${ROOT}/usr/bin/memcached-noop-server"
if [[ -n "${MEMCACHED_DRIVER_BIN}" ]]; then
  [[ -x "${MEMCACHED_DRIVER_BIN}" ]] || die "memcached driver binary not executable: ${MEMCACHED_DRIVER_BIN}"
  cp "${MEMCACHED_DRIVER_BIN}" "${ROOT}/usr/bin/memcached-driver"
  chmod +x "${ROOT}/usr/bin/memcached-driver"
fi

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
copy_elf_deps "${MEMCACHED_BIN}"
copy_elf_deps "${MEMCACHED_NOOP_BIN}"
if [[ -n "${MEMCACHED_DRIVER_BIN}" ]]; then
  copy_elf_deps "${MEMCACHED_DRIVER_BIN}"
fi
for nss in /lib/x86_64-linux-gnu/libnss_files.so.2 /usr/lib/x86_64-linux-gnu/libnss_files.so.2; do
  [[ -f "${nss}" ]] && copy_with_parents "${nss}"
done

mkdir -p "$(dirname "${OUT}")"
rm -f "${OUT}"
truncate -s "${ROOTFS_MB}M" "${OUT}"
mkfs.ext4 -q -F -d "${ROOT}" "${OUT}"

printf '%s\n' "${OUT}"
