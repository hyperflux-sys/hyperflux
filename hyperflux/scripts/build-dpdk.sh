#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"
DPDK_DIR="${WORKSPACE_DIR}/deps/dpdk"
DPDK_BUILD_DIR="${DPDK_DIR}/build"
DPDK_COMMIT="fa3aca8a525decfd12bd5fa01ebc98789d5f7278"
MODE="check"

note() {
  printf '[dpdk-build] %s\n' "$*" >&2
}

die() {
  printf '[dpdk-build][error] %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<EOF
Usage: $(basename "$0") [--check|--build|--clean|--print-pkg-config-path|--help]

Builds the repo-local DPDK submodule used by Fluxion's optional dpdk-net
feature. The DPDK source lives at:

  ${DPDK_DIR}

The local install prefix is the DPDK build directory, Caladan-style:

  ${DPDK_BUILD_DIR}
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      MODE="check"
      ;;
    --build)
      MODE="build"
      ;;
    --clean)
      MODE="clean"
      ;;
    --print-pkg-config-path)
      MODE="print-pkg-config-path"
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      die "unknown argument: $1"
      ;;
  esac
  shift
done

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is required"
}

ensure_submodule() {
  if [[ -d "${DPDK_DIR}/.git" || -f "${DPDK_DIR}/.git" ]]; then
    return 0
  fi
  note "initializing DPDK submodule at ${DPDK_DIR}"
  git -C "${REPO_ROOT}" submodule update --init --recursive hyperflux/deps/dpdk
}

verify_submodule_commit() {
  local current
  current="$(git -C "${DPDK_DIR}" rev-parse HEAD 2>/dev/null || true)"
  if [[ "${current}" != "${DPDK_COMMIT}" ]]; then
    die "DPDK submodule is at ${current:-missing}, expected ${DPDK_COMMIT}; run: git submodule update --init hyperflux/deps/dpdk"
  fi
}

pkg_config_file() {
  find "${DPDK_BUILD_DIR}" -path '*/pkgconfig/libdpdk.pc' -type f -print -quit 2>/dev/null || true
}

pkg_config_path() {
  local pc
  pc="$(pkg_config_file)"
  [[ -n "${pc}" ]] || return 1
  dirname "${pc}"
}

check_build() {
  ensure_submodule
  verify_submodule_commit
  local path
  path="$(pkg_config_path)" || die "local DPDK is not built; run: just dpdk-build"
  PKG_CONFIG_PATH="${path}" pkg-config --exists libdpdk || die "pkg-config cannot load libdpdk from ${path}"
  note "local DPDK ready: ${path}"
}

build_dpdk() {
  require_cmd git
  require_cmd meson
  require_cmd ninja
  require_cmd pkg-config
  require_cmd python3
  python3 -c 'import elftools' >/dev/null 2>&1 || die "python3-pyelftools is required"
  ensure_submodule
  verify_submodule_commit

  local meson_options=(
    "-Dprefix=${DPDK_BUILD_DIR}"
    "-Denable_drivers=net/af_packet"
    "-Dexamples="
    "-Dtests=false"
    "-Denable_kmods=false"
    "-Ddisable_apps=*"
  )

  if [[ -f "${DPDK_BUILD_DIR}/build.ninja" ]]; then
    note "reconfiguring DPDK in ${DPDK_BUILD_DIR}"
    (cd "${DPDK_DIR}" && meson setup --reconfigure "${meson_options[@]}" build)
  else
    note "configuring DPDK in ${DPDK_BUILD_DIR}"
    meson setup "${meson_options[@]}" "${DPDK_BUILD_DIR}" "${DPDK_DIR}"
  fi

  note "compiling DPDK"
  meson compile -C "${DPDK_BUILD_DIR}"
  note "installing DPDK into ${DPDK_BUILD_DIR}"
  meson install -C "${DPDK_BUILD_DIR}"
  check_build
}

case "${MODE}" in
  check)
    require_cmd git
    require_cmd pkg-config
    check_build
    ;;
  build)
    build_dpdk
    ;;
  clean)
    rm -rf "${DPDK_BUILD_DIR}"
    note "removed ${DPDK_BUILD_DIR}"
    ;;
  print-pkg-config-path)
    ensure_submodule
    verify_submodule_commit
    pkg_config_path || die "local DPDK is not built; run: just dpdk-build"
    ;;
esac
