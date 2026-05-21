#!/usr/bin/env bash
# Build an ext4 rootfs containing busybox, tpch-q1-firecracker, and a dataset.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${BENCH_DIR}/../.." && pwd)"

OUT="${1:-${BENCH_DIR}/target/rootfs.ext4}"
ROOT="${BENCH_DIR}/target/rootfs-root"
ROOTFS_MB="${FC_TPCH_ROOTFS_MB:-512}"
DATASET="${TPCH_DATASET_DIR:-${REPO_ROOT}/eval/tpch/dataset/sf-0.01}"
SERVER_BIN="${TPCH_Q1_FIRECRACKER_BIN:-}"

die() {
  echo "[fc-tpch][rootfs] ERROR: $*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 required ($2)"
}

require_cmd mkfs.ext4 "install e2fsprogs"
require_cmd ldd "install libc-bin"

BUSYBOX="${FC_TPCH_BUSYBOX:-$(command -v busybox || true)}"
[[ -n "${BUSYBOX}" && -x "${BUSYBOX}" ]] || die "busybox required; set FC_TPCH_BUSYBOX=/path/to/busybox"

if [[ -z "${SERVER_BIN}" ]]; then
  cargo build --manifest-path "${REPO_ROOT}/eval/tpch/Cargo.toml" --release --bin tpch-q1-firecracker >/dev/null
  SERVER_BIN="${REPO_ROOT}/eval/tpch/target/release/tpch-q1-firecracker"
fi
[[ -x "${SERVER_BIN}" ]] || die "tpch-q1-firecracker binary not executable: ${SERVER_BIN}"
[[ -d "${DATASET}" ]] || die "dataset directory not found: ${DATASET}"
[[ -r "${DATASET}/l_returnflag.bin" ]] || die "dataset does not look like eval/tpch column layout: ${DATASET}"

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
mkdir -p "${ROOT}"/{bin,sbin,dev,proc,sys,tmp,run,etc,usr/bin,lib,lib64,usr/lib,usr/lib64,data}

cp "${BENCH_DIR}/guest/init.sh" "${ROOT}/init"
chmod +x "${ROOT}/init"

cp -L "${BUSYBOX}" "${ROOT}/bin/busybox"
chmod +x "${ROOT}/bin/busybox"
for applet in sh mount mkdir rm cat uname poweroff reboot sleep sync ip ifconfig route nc taskset; do
  ln -sf busybox "${ROOT}/bin/${applet}"
done
ln -sf /bin/busybox "${ROOT}/sbin/poweroff"
ln -sf /bin/busybox "${ROOT}/sbin/reboot"

cp "${SERVER_BIN}" "${ROOT}/usr/bin/tpch-q1-firecracker"
chmod +x "${ROOT}/usr/bin/tpch-q1-firecracker"
cp -a "${DATASET}/." "${ROOT}/data/"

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
