#!/usr/bin/env bash
# Build a Firecracker guest kernel whose socket timestamp is updated at the
# kernel read-ready wakeup point. The memcached harness reads that timestamp
# before recv(), which makes server_rx_ready_* kernel-internal.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

DEFAULT_VERSION="6.1.155"
if [[ -r "${SCRIPT_DIR}/vmlinux.metadata.env" ]]; then
  kernel_key="$(sed -n 's/^FIRECRACKER_KERNEL_KEY=.*vmlinux-//p' "${SCRIPT_DIR}/vmlinux.metadata.env" | tail -1)"
  if [[ -n "${kernel_key}" ]]; then
    DEFAULT_VERSION="${kernel_key}"
  fi
fi

KERNEL_VERSION="${FIRECRACKER_MEMCACHED_TIMING_KERNEL_VERSION:-${DEFAULT_VERSION}}"
LINUX_TARBALL_URL="${LINUX_TARBALL_URL:-https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-${KERNEL_VERSION}.tar.xz}"
PATCH_FILE="${PATCH_FILE:-${SCRIPT_DIR}/patches/linux-6.1-memcached-socket-ready-stamp.patch}"
BUILD_ROOT="${FIRECRACKER_KERNEL_BUILD_ROOT:-${SCRIPT_DIR}/build/memcached-timing-kernel}"
SRC_DIR="${BUILD_ROOT}/linux-${KERNEL_VERSION}"
CONFIG_PATH="${FIRECRACKER_KERNEL_CONFIG:-}"
OUT="${FIRECRACKER_KERNEL_OUT:-${SCRIPT_DIR}/vmlinux-memcached-timing}"
JOBS="${JOBS:-$(nproc)}"
FIRECRACKER_CONFIG_REF="${FIRECRACKER_CONFIG_REF:-v1.15.1}"
FIRECRACKER_CONFIG_URL="${FIRECRACKER_CONFIG_URL:-https://raw.githubusercontent.com/firecracker-microvm/firecracker/${FIRECRACKER_CONFIG_REF}/resources/guest_configs/microvm-kernel-ci-x86_64-6.1.config}"

die() {
  echo "[firecracker-assets][memcached-kernel] ERROR: $*" >&2
  exit 1
}

note() {
  echo "[firecracker-assets][memcached-kernel] $*" >&2
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1 ($2)"
}

download() {
  local url="$1"
  local out="$2"
  local tmp="${out}.tmp.$$"
  mkdir -p "$(dirname "${out}")"
  trap 'rm -f "${tmp}"' RETURN
  if command -v wget >/dev/null 2>&1; then
    wget -q -O "${tmp}" "${url}"
  else
    curl -fsSL -o "${tmp}" "${url}"
  fi
  mv "${tmp}" "${out}"
  trap - RETURN
}

require_cmd curl "download Linux and Firecracker kernel config"
require_cmd tar "extract Linux source"
require_cmd xz "extract Linux source"
require_cmd make "build Linux"
require_cmd gcc "build Linux"
require_cmd bc "build Linux"
require_cmd flex "build Linux lexer tables"
require_cmd bison "build Linux parser tables"
require_cmd openssl "build Linux certificates tooling"
require_cmd patch "apply the memcached timing patch"
require_cmd sha256sum "write metadata"

[[ -r "${PATCH_FILE}" ]] || die "patch file is not readable: ${PATCH_FILE}"

mkdir -p "${BUILD_ROOT}"
tarball="${BUILD_ROOT}/linux-${KERNEL_VERSION}.tar.xz"
if [[ ! -r "${tarball}" ]]; then
  note "downloading Linux ${KERNEL_VERSION}"
  download "${LINUX_TARBALL_URL}" "${tarball}"
fi

if [[ ! -d "${SRC_DIR}" ]]; then
  note "extracting ${tarball}"
  tar -C "${BUILD_ROOT}" -xf "${tarball}"
fi

if [[ -z "${CONFIG_PATH}" ]]; then
  local_config="${SCRIPT_DIR}/src/resources/guest_configs/microvm-kernel-ci-x86_64-6.1.config"
  if [[ -r "${local_config}" ]]; then
    CONFIG_PATH="${local_config}"
  else
    CONFIG_PATH="${BUILD_ROOT}/microvm-kernel-ci-x86_64-6.1.config"
    if [[ ! -r "${CONFIG_PATH}" ]]; then
      note "downloading Firecracker guest kernel config ${FIRECRACKER_CONFIG_REF}"
      download "${FIRECRACKER_CONFIG_URL}" "${CONFIG_PATH}"
    fi
  fi
fi
[[ -r "${CONFIG_PATH}" ]] || die "Firecracker kernel config is not readable: ${CONFIG_PATH}"

if [[ ! -e "${SRC_DIR}/.memcached-timing-patched" ]]; then
  note "applying memcached socket-ready timestamp patch"
  patch -d "${SRC_DIR}" -p1 <"${PATCH_FILE}"
  date -u +%Y-%m-%dT%H:%M:%SZ >"${SRC_DIR}/.memcached-timing-patched"
fi

note "configuring kernel from ${CONFIG_PATH}"
cp "${CONFIG_PATH}" "${SRC_DIR}/.config"
make -C "${SRC_DIR}" olddefconfig >/dev/null

note "building vmlinux with ${JOBS} jobs"
make -C "${SRC_DIR}" -j"${JOBS}" vmlinux

mkdir -p "$(dirname "${OUT}")"
cp "${SRC_DIR}/vmlinux" "${OUT}"
chmod 0644 "${OUT}"

{
  printf 'FIRECRACKER_MEMCACHED_TIMING_KERNEL=1\n'
  printf 'FIRECRACKER_MEMCACHED_TIMING_KERNEL_VERSION=%s\n' "${KERNEL_VERSION}"
  printf 'FIRECRACKER_MEMCACHED_TIMING_PATCH=%s\n' "${PATCH_FILE}"
  printf 'FIRECRACKER_MEMCACHED_TIMING_CONFIG=%s\n' "${CONFIG_PATH}"
  printf 'FIRECRACKER_KERNEL_PATH=%s\n' "${OUT}"
  printf 'FIRECRACKER_KERNEL_SHA256=%s\n' "$(sha256sum "${OUT}" | awk '{print $1}')"
} >"${OUT}.metadata.env"

note "wrote kernel: ${OUT}"
note "wrote metadata: ${OUT}.metadata.env"
printf '%s\n' "${OUT}"
