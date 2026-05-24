#!/usr/bin/env bash
# Dependency checker/installer for the Firecracker memcached baseline.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

MODE="check"

usage() {
  cat <<'EOF'
Usage: bench/fc-memcached/install-deps.sh [--check|--install]

Checks or installs host dependencies for the Firecracker upstream memcached
baseline. The installer currently supports apt-get based Ubuntu/Debian hosts.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check) MODE="check"; shift ;;
    --install) MODE="install"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "[fc-memcached][deps] ERROR: unknown argument: $1" >&2; exit 1 ;;
  esac
done

SUDO=()
if [[ "${EUID}" -ne 0 ]]; then
  SUDO=(sudo)
fi

run_root() {
  "${SUDO[@]}" "$@"
}

if [[ "${MODE}" == "install" ]]; then
  command -v apt-get >/dev/null 2>&1 || {
    echo "[fc-memcached][deps] ERROR: --install currently supports apt-get hosts" >&2
    exit 1
  }
  "${REPO_ROOT}/eval/memcached/scripts/install-deps.sh" --install
  run_root apt-get update
  run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y \
    busybox cpio gzip e2fsprogs iproute2 util-linux curl git libc-bin ethtool \
    flex bison libssl-dev libelf-dev
fi

missing=0

SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE:-${FC_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
case "${SERVER_TIMING_RX_SOURCE}" in
  kernel|kernel-ready|read-ready|socket-ready)
    DEFAULT_FIRECRACKER_KERNEL="${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing"
    KERNEL_INTERNAL_TIMING=1
    ;;
  *)
    DEFAULT_FIRECRACKER_KERNEL="${REPO_ROOT}/bench/firecracker-assets/vmlinux"
    KERNEL_INTERNAL_TIMING=0
    ;;
esac

check_cmd() {
  local cmd="$1"
  local hint="$2"
  if command -v "${cmd}" >/dev/null 2>&1; then
    echo "[fc-memcached][deps] ok: ${cmd}"
  else
    echo "[fc-memcached][deps] missing: ${cmd} (${hint})" >&2
    missing=1
  fi
}

"${REPO_ROOT}/eval/memcached/scripts/install-deps.sh" --check || missing=1

check_cmd cargo "build shared memcached-driver"
check_cmd busybox "guest rootfs userspace"
check_cmd mkfs.ext4 "build ext4 rootfs"
check_cmd ldd "collect dynamic library dependencies"
check_cmd ip "create and configure TAP device"
check_cmd tc "inspect and tune TAP qdisc"
check_cmd ethtool "inspect and tune TAP offload features"
check_cmd taskset "pin Firecracker and driver"
check_cmd timeout "bound TCP readiness probes"
check_cmd curl "download Firecracker kernel if missing"
if [[ "${KERNEL_INTERNAL_TIMING}" == "1" ]]; then
  check_cmd flex "build the kernel-internal memcached timing guest kernel"
  check_cmd bison "build the kernel-internal memcached timing guest kernel"
  check_cmd bc "build the kernel-internal memcached timing guest kernel"
  check_cmd openssl "build the kernel-internal memcached timing guest kernel"
fi

FIRECRACKER_BIN="${FIRECRACKER_BIN:-${REPO_ROOT}/bench/firecracker-assets/bin/firecracker}"
if [[ -x "${FIRECRACKER_BIN}" ]]; then
  echo "[fc-memcached][deps] ok: Firecracker binary ${FIRECRACKER_BIN}"
else
  echo "[fc-memcached][deps] missing: Firecracker binary ${FIRECRACKER_BIN}" >&2
  echo "[fc-memcached][deps] hint: bench/firecracker-assets/build-firecracker.sh" >&2
  missing=1
fi

FIRECRACKER_KERNEL="${FIRECRACKER_KERNEL:-${DEFAULT_FIRECRACKER_KERNEL}}"
if [[ -r "${FIRECRACKER_KERNEL}" ]]; then
  echo "[fc-memcached][deps] ok: Firecracker kernel ${FIRECRACKER_KERNEL}"
else
  echo "[fc-memcached][deps] missing: Firecracker kernel ${FIRECRACKER_KERNEL}" >&2
  if [[ "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing" ]]; then
    echo "[fc-memcached][deps] hint: bench/firecracker-assets/build-memcached-timing-kernel.sh" >&2
  else
    echo "[fc-memcached][deps] hint: bench/firecracker-assets/download-kernel.sh" >&2
  fi
  if [[ "${MODE}" == "check" && "${FIRECRACKER_KERNEL}" != "${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing" ]]; then
    missing=1
  fi
fi

if [[ -r /dev/kvm ]]; then
  echo "[fc-memcached][deps] ok: /dev/kvm"
else
  echo "[fc-memcached][deps] missing: readable /dev/kvm" >&2
  missing=1
fi

if [[ "${MODE}" == "install" ]]; then
  if [[ ! -x "${FIRECRACKER_BIN}" && "${FIRECRACKER_BIN}" == "${REPO_ROOT}/bench/firecracker-assets/bin/firecracker" ]]; then
    "${REPO_ROOT}/bench/firecracker-assets/build-firecracker.sh"
  fi
  if [[ ! -r "${FIRECRACKER_KERNEL}" && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux-memcached-timing" ]]; then
    FIRECRACKER_KERNEL_OUT="${FIRECRACKER_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/build-memcached-timing-kernel.sh"
  fi
  if [[ ! -r "${FIRECRACKER_KERNEL}" && "${FIRECRACKER_KERNEL}" == "${REPO_ROOT}/bench/firecracker-assets/vmlinux" ]]; then
    FIRECRACKER_KERNEL_OUT="${FIRECRACKER_KERNEL}" "${REPO_ROOT}/bench/firecracker-assets/download-kernel.sh"
  fi
fi

if [[ "${missing}" -ne 0 ]]; then
  echo "[fc-memcached][deps] dependency check failed" >&2
  exit 1
fi

echo "[fc-memcached][deps] dependency check passed"
