#!/usr/bin/env bash
# Dependency checker/installer for the upstream Linux memcached baseline.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"

usage() {
  cat <<'EOF'
Usage: eval/memcached/scripts/install-deps.sh [--check|--install]

By default, this script checks dependencies and prints missing tools.
With --install, it installs the host packages needed to build and run the
upstream Linux memcached baseline.

Examples:
  eval/memcached/scripts/install-deps.sh --check
  eval/memcached/scripts/install-deps.sh --install
EOF
}

MODE="check"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      MODE="check"
      shift
      ;;
    --install)
      MODE="install"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[memcached][deps] ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

missing=0

check_cmd() {
  local cmd="$1"
  local hint="$2"
  if command -v "${cmd}" >/dev/null 2>&1; then
    printf '[memcached][deps] ok: %s\n' "${cmd}"
  else
    printf '[memcached][deps] missing: %s (%s)\n' "${cmd}" "${hint}" >&2
    missing=1
  fi
}

check_pkg_config() {
  local package="$1"
  local hint="$2"
  if pkg-config --exists "${package}" >/dev/null 2>&1; then
    printf '[memcached][deps] ok: pkg-config %s\n' "${package}"
  else
    printf '[memcached][deps] missing: pkg-config %s (%s)\n' "${package}" "${hint}" >&2
    missing=1
  fi
}

ensure_apt_host() {
  if ! command -v apt-get >/dev/null 2>&1; then
    echo "[memcached][deps] ERROR: --install currently supports apt-get based Linux hosts" >&2
    exit 1
  fi
  if [[ ! -r /etc/os-release ]]; then
    echo "[memcached][deps] ERROR: cannot detect Linux distribution from /etc/os-release" >&2
    exit 1
  fi
  # shellcheck disable=SC1091
  source /etc/os-release
  case "${ID:-}" in
    ubuntu|debian) ;;
    *)
      echo "[memcached][deps] ERROR: --install supports Ubuntu/Debian hosts; detected ID=${ID:-unknown}" >&2
      exit 1
      ;;
  esac
}

SUDO=()
if [[ "${EUID}" -ne 0 ]]; then
  SUDO=(sudo)
fi

run_root() {
  if [[ "${#SUDO[@]}" -gt 0 ]]; then
    check_cmd sudo "privilege escalation for package installation"
    [[ "${missing}" -eq 0 ]] || exit 1
  fi
  "${SUDO[@]}" "$@"
}

install_deps() {
  ensure_apt_host
  run_root apt-get update
  run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y \
    build-essential \
    autoconf \
    automake \
    libtool \
    pkg-config \
    libevent-dev \
    util-linux
}

if [[ "${MODE}" == "install" ]]; then
  install_deps
  printf '[memcached][deps] install step complete; running dependency check\n'
fi

check_cmd cc "C compiler from build-essential"
check_cmd make "make from build-essential"
check_cmd autoconf "autotools configure generation"
check_cmd automake "autotools makefile generation"
check_cmd libtoolize "libtool package"
check_cmd pkg-config "library discovery"
check_cmd taskset "util-linux CPU affinity tool"
check_cmd sha256sum "coreutils binary provenance"
check_cmd ldd "runtime dependency provenance"
check_pkg_config libevent "libevent-dev"

if [[ "${missing}" -ne 0 ]]; then
  cat >&2 <<EOF
[memcached][deps] ERROR: missing dependencies.
[memcached][deps] Run:
[memcached][deps]   ${REPO_ROOT}/eval/memcached/scripts/install-deps.sh --install
EOF
  exit 1
fi

printf '[memcached][deps] all required dependencies are present\n'
