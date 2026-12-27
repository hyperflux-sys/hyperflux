#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"
DPDK_DIR="${WORKSPACE_DIR}/deps/dpdk"
DPDK_BUILD_DIR="${DPDK_DIR}/build"
DPDK_COMMIT="fa3aca8a525decfd12bd5fa01ebc98789d5f7278"
MODE="check"
DRIVERS="${HF_DPDK_DRIVERS:-af_packet}"

note() {
  printf '[dpdk-build] %s\n' "$*" >&2
}

die() {
  printf '[dpdk-build][error] %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<EOF
Usage: $(basename "$0") [--check|--build|--clean|--print-pkg-config-path|--drivers LIST|--help]

Builds the repo-local DPDK submodule used by Fluxion's optional dpdk-net
feature. The DPDK source lives at:

  ${DPDK_DIR}

The local install prefix is the DPDK build directory, Caladan-style:

  ${DPDK_BUILD_DIR}

Driver LIST is comma-separated. Supported shorthands:
  af_packet   DPDK AF_PACKET PMD for Linux-interface smoke runs
  mlx5        Mellanox/NVIDIA mlx5 PCI PMD for physical NIC poll mode
  all         af_packet plus mlx5

Default: ${DRIVERS}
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
    --drivers)
      shift
      [[ $# -gt 0 ]] || die "--drivers requires a comma-separated list"
      DRIVERS="$1"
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
  path="$(pkg_config_path)" || die "local DPDK is not built; run: just build dpdk"
  PKG_CONFIG_PATH="${path}" pkg-config --exists libdpdk || die "pkg-config cannot load libdpdk from ${path}"
  local enabled_drivers
  enabled_drivers="$(meson_driver_list "${DRIVERS}")"
  if [[ ",${enabled_drivers}," == *",net/af_packet,"* ]]; then
    find "${DPDK_BUILD_DIR}" -name 'librte_net_af_packet.a' -type f -print -quit | grep . >/dev/null \
      || die "local DPDK build is missing net/af_packet; rerun: $(basename "$0") --build --drivers ${DRIVERS}"
  fi
  if [[ ",${enabled_drivers}," == *",net/mlx5,"* ]]; then
    find "${DPDK_BUILD_DIR}" -name 'librte_net_mlx5.a' -type f -print -quit | grep . >/dev/null \
      || die "local DPDK build is missing net/mlx5; rerun: $(basename "$0") --build --drivers ${DRIVERS}"
  fi
  note "local DPDK ready: ${path}"
}

meson_driver_list() {
  local input="$1"
  local -a out=()
  local item
  IFS=',' read -r -a items <<<"${input}"
  for item in "${items[@]}"; do
    item="${item//[[:space:]]/}"
    case "${item}" in
      "")
        ;;
      af_packet|net/af_packet)
        out+=("net/af_packet")
        ;;
      mlx5|net/mlx5)
        out+=("bus/auxiliary" "common/mlx5" "net/mlx5")
        ;;
      all)
        out+=("net/af_packet" "bus/auxiliary" "common/mlx5" "net/mlx5")
        ;;
      */*)
        out+=("${item}")
        ;;
      *)
        die "unknown DPDK driver selector '${item}'"
        ;;
    esac
  done
  [[ ${#out[@]} -gt 0 ]] || die "empty DPDK driver list"
  local joined
  joined="$(IFS=','; printf '%s' "${out[*]}")"
  printf '%s\n' "${joined}"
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
  local enabled_drivers
  enabled_drivers="$(meson_driver_list "${DRIVERS}")"
  note "enabled DPDK drivers: ${enabled_drivers}"
  if [[ ",${enabled_drivers}," == *",net/mlx5,"* ]]; then
    note "mlx5 builds require rdma-core development files (libibverbs and libmlx5)"
  fi

  local meson_options=(
    "-Dprefix=${DPDK_BUILD_DIR}"
    "-Denable_drivers=${enabled_drivers}"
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
    # Callers capture the stdout of a function that builds DPDK if needed and
    # then prints its pkg-config path, so the build must not write there.
    build_dpdk >&2
    ;;
  clean)
    rm -rf "${DPDK_BUILD_DIR}"
    note "removed ${DPDK_BUILD_DIR}"
    ;;
  print-pkg-config-path)
    ensure_submodule
    verify_submodule_commit
    pkg_config_path || die "local DPDK is not built; run: just build dpdk"
    ;;
esac
