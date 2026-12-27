#!/usr/bin/env bash
# Install Kata Containers static and optional runtime-rs builds under /opt.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC2034 # consumed by sourced hotplug-common.sh helpers
HOTPLUG_LOG_PREFIX="[core-realloc][install-kata]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"

INSTALL_PARENT="${INSTALL_PARENT:-/opt}"
KATA_LINK="${KATA_LINK:-/opt/kata}"
INSTALL_SYMLINKS="${INSTALL_SYMLINKS:-1}"
RESTART_SERVICES="${RESTART_SERVICES:-0}"
KATA_BACKENDS="${KATA_BACKENDS:-auto}"
KATA_DEFAULT_BACKEND="${KATA_DEFAULT_BACKEND:-qemu}"
KATA_REFRESH_SHIMS_ONLY="${KATA_REFRESH_SHIMS_ONLY:-0}"
KATA_ENABLE_DRAGONBALL="${KATA_ENABLE_DRAGONBALL:-auto}"
KATA_FULL_ABLATION="${KATA_FULL_ABLATION:-0}"
INSTALL_KATA_GO_WAS_SET="${INSTALL_KATA_GO+x}"
INSTALL_KATA_GO="${INSTALL_KATA_GO:-1}"
INSTALL_KATA_RS="${INSTALL_KATA_RS:-0}"
KATA_RS_LINK="${KATA_RS_LINK:-/opt/kata-rs}"
KATA_RS_BACKENDS="${KATA_RS_BACKENDS:-dragonball,qemu,clh}"
KATA_RS_DEFAULT_BACKEND="${KATA_RS_DEFAULT_BACKEND:-dragonball}"
KATA_RS_SOURCE_DIR="${KATA_RS_SOURCE_DIR:-}"
KATA_RS_SOURCE_PARENT="${KATA_RS_SOURCE_PARENT:-${SCRIPT_DIR}/target/sources}"
KATA_RS_CLONE_URL="${KATA_RS_CLONE_URL:-https://github.com/kata-containers/kata-containers.git}"
KATA_RS_BUILD_TYPE="${KATA_RS_BUILD_TYPE:-release}"
KATA_RS_REBUILD="${KATA_RS_REBUILD:-0}"
KATA_RS_LIBC="${KATA_RS_LIBC:-auto}"
KATA_RS_EXTRA_RUSTFLAGS="${KATA_RS_EXTRA_RUSTFLAGS:-}"
DEFAULT_KATA_VERSION="3.30.0"
KATA_VERSION="${KATA_VERSION:-${DEFAULT_KATA_VERSION}}"
DOWNLOAD_DIR="${DOWNLOAD_DIR:-${SCRIPT_DIR}/target/downloads}"

if [[ "${KATA_FULL_ABLATION}" == "1" ]]; then
  INSTALL_KATA_RS="1"
  if [[ -z "${INSTALL_KATA_GO_WAS_SET}" && -d "${KATA_LINK}" ]]; then
    INSTALL_KATA_GO="0"
  fi
fi

hotplug_require_cmd curl "install curl"
hotplug_require_cmd python3 "install python3"
hotplug_require_cmd sudo "install sudo or run the install steps manually"
hotplug_require_cmd tar "install tar"

kata_backend_list_for_root() {
  local kata_root="$1"
  local requested="$2"
  local flavor="${3:-go}"
  local backend candidates normalized config_rel old_ifs item found emitted_backends

  flavor="$(hotplug_kata_normalize_runtime_flavor "${flavor}")"

  if [[ "${requested}" == "auto" ]]; then
    case "${flavor}" in
      go)
        candidates="qemu clh fc stratovirt remote"
        ;;
      rs)
        candidates="dragonball qemu clh fc remote"
        ;;
    esac
    for backend in ${candidates}; do
      config_rel="$(hotplug_kata_backend_config_rel_for_flavor "${flavor}" "${backend}")"
      if [[ -f "${kata_root}/${config_rel}" ]]; then
        printf '%s\n' "${backend}"
      fi
    done
    return
  fi

  emitted_backends=""
  old_ifs="${IFS}"
  IFS=,
  for item in ${requested}; do
    item="${item//[[:space:]]/}"
    [[ -n "${item}" ]] || continue
    normalized="$(hotplug_kata_normalize_backend "${item}")"
    config_rel="$(hotplug_kata_backend_config_rel_for_flavor "${flavor}" "${normalized}")"
    [[ -f "${kata_root}/${config_rel}" ]] || hotplug_die "requested Kata ${flavor} backend ${item}, but ${config_rel} is missing from ${kata_root}"
    found=0
    for backend in ${emitted_backends:-}; do
      if [[ "${backend}" == "${normalized}" ]]; then
        found=1
        break
      fi
    done
    if [[ "${found}" == "0" ]]; then
      emitted_backends="${emitted_backends:-} ${normalized}"
      printf '%s\n' "${normalized}"
    fi
  done
  IFS="${old_ifs}"
}

write_kata_shim() {
  local kata_root="$1"
  local backend="$2"
  local suffix config_rel shim_path

  suffix="$(hotplug_kata_backend_runtime_suffix "${backend}")"
  config_rel="$(hotplug_kata_backend_config_rel "${backend}")"
  shim_path="${kata_root}/bin/containerd-shim-kata-${suffix}-v2"
  cat >"${shim_path}" <<EOF
#!/usr/bin/env sh
export KATA_CONF_FILE="\${KATA_CONF_FILE:-${KATA_LINK}/${config_rel}}"
exec "${KATA_LINK}/bin/containerd-shim-kata-v2" "\$@"
EOF
  chmod +x "${shim_path}"
}

install_kata_shim_with_sudo() {
  local kata_root="$1"
  local backend="$2"
  local suffix config_rel shim_tmp

  suffix="$(hotplug_kata_backend_runtime_suffix "${backend}")"
  config_rel="$(hotplug_kata_backend_config_rel "${backend}")"
  shim_tmp="$(mktemp)"
  cat >"${shim_tmp}" <<EOF
#!/usr/bin/env sh
export KATA_CONF_FILE="\${KATA_CONF_FILE:-${KATA_LINK}/${config_rel}}"
exec "${KATA_LINK}/bin/containerd-shim-kata-v2" "\$@"
EOF
  sudo install -m 0755 "${shim_tmp}" "${kata_root}/bin/containerd-shim-kata-${suffix}-v2"
  rm -f "${shim_tmp}"
}

install_kata_rs_shim_with_sudo() {
  local kata_root="$1"
  local backend="$2"
  local suffix config_rel shim_tmp

  suffix="$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}")"
  config_rel="$(hotplug_kata_backend_config_rel_for_flavor rs "${backend}")"
  shim_tmp="$(mktemp)"
  cat >"${shim_tmp}" <<EOF
#!/usr/bin/env sh
export KATA_CONF_FILE="\${KATA_CONF_FILE:-${KATA_RS_LINK}/${config_rel}}"
exec "${KATA_RS_LINK}/runtime-rs/bin/containerd-shim-kata-v2" "\$@"
EOF
  sudo install -m 0755 "${shim_tmp}" "${kata_root}/runtime-rs/bin/containerd-shim-kata-${suffix}-v2"
  rm -f "${shim_tmp}"
}

maybe_generate_kata_dragonball_config() {
  local kata_root="$1"
  local install_with_sudo="${2:-0}"
  local config_rel config_path qemu_config_rel qemu_config_path image_rel kernel_rel candidate tmp

  [[ "${KATA_ENABLE_DRAGONBALL}" != "0" ]] || return

  config_rel="$(hotplug_kata_backend_config_rel dragonball)"
  config_path="${kata_root}/${config_rel}"
  [[ -f "${config_path}" ]] && return

  qemu_config_rel="$(hotplug_kata_backend_config_rel qemu)"
  qemu_config_path="${kata_root}/${qemu_config_rel}"
  if [[ ! -f "${qemu_config_path}" ]]; then
    hotplug_note "Dragonball config generation skipped: missing ${qemu_config_rel}"
    return
  fi

  kernel_rel=""
  for candidate in \
    share/kata-containers/vmlinux-dragonball-experimental.container \
    share/kata-containers/vmlinuz-dragonball-experimental.container \
    share/kata-containers/vmlinux-dragonball.container \
    share/kata-containers/vmlinuz-dragonball.container; do
    if [[ -e "${kata_root}/${candidate}" ]]; then
      kernel_rel="${candidate}"
      break
    fi
  done
  if [[ -z "${kernel_rel}" ]]; then
    hotplug_note "Dragonball config generation skipped: no Dragonball kernel artifact under ${kata_root}/share/kata-containers"
    return
  fi

  image_rel="share/kata-containers/kata-containers.img"
  if [[ ! -e "${kata_root}/${image_rel}" ]]; then
    hotplug_note "Dragonball config generation skipped: missing ${image_rel}"
    return
  fi

  tmp="$(mktemp)"
  {
    cat <<EOF
# Generated by HyperFlux core-realloc install-kata.sh from installed Kata assets.
# Dragonball is a built-in Kata VMM; the static release may ship its kernel
# artifact without a ready configuration-dragonball.toml.

[hypervisor.dragonball]
path = ""
ctlpath = ""
kernel = "${KATA_LINK}/${kernel_rel}"
image = "${KATA_LINK}/${image_rel}"
rootfs_type = "ext4"
kernel_params = "cgroup_no_v1=all systemd.unified_cgroup_hierarchy=1"

# Keep CPU hotplug headroom; the benchmark rejects static-resource configs.
default_vcpus = 1
default_maxvcpus = 0
default_bridges = 0
default_memory = 2048
memory_slots = 10
default_maxmemory = 0
entropy_source = "/dev/urandom"

EOF
    awk 'found || /^\[factory\]/{found=1; print}' "${qemu_config_path}"
  } >"${tmp}"

  if [[ "${install_with_sudo}" == "1" ]]; then
    sudo install -m 0644 "${tmp}" "${config_path}"
    rm -f "${tmp}"
  else
    mv "${tmp}" "${config_path}"
  fi
  hotplug_note "generated Dragonball config ${config_rel} using ${kernel_rel}"
}

link_kata_binaries() {
  local kata_root="$1"
  local backend suffix shim_link

  for link in /usr/local/bin/containerd-shim-kata-v2 /usr/local/bin/kata-runtime /usr/local/bin/kata-collect-data.sh; do
    if [[ -e "${link}" && ! -L "${link}" ]]; then
      hotplug_die "${link} exists and is not a symlink; set INSTALL_SYMLINKS=0 or move it manually"
    fi
  done
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    suffix="$(hotplug_kata_backend_runtime_suffix "${backend}")"
    shim_link="/usr/local/bin/containerd-shim-kata-${suffix}-v2"
    if [[ -e "${shim_link}" && ! -L "${shim_link}" ]]; then
      hotplug_die "${shim_link} exists and is not a symlink; set INSTALL_SYMLINKS=0 or move it manually"
    fi
  done < <(kata_backend_list_for_root "${kata_root}" "${KATA_BACKENDS}")

  hotplug_note "linking Kata binaries into /usr/local/bin"
  sudo ln -sfn "${KATA_LINK}/bin/containerd-shim-kata-v2" /usr/local/bin/containerd-shim-kata-v2
  sudo ln -sfn "${KATA_LINK}/bin/kata-runtime" /usr/local/bin/kata-runtime
  if [[ -x "${KATA_LINK}/bin/kata-collect-data.sh" ]]; then
    sudo ln -sfn "${KATA_LINK}/bin/kata-collect-data.sh" /usr/local/bin/kata-collect-data.sh
  fi
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    suffix="$(hotplug_kata_backend_runtime_suffix "${backend}")"
    sudo ln -sfn "${KATA_LINK}/bin/containerd-shim-kata-${suffix}-v2" "/usr/local/bin/containerd-shim-kata-${suffix}-v2"
  done < <(kata_backend_list_for_root "${kata_root}" "${KATA_BACKENDS}")
}

link_kata_rs_binaries() {
  local kata_root="$1"
  local backend suffix shim_link

  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    suffix="$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}")"
    shim_link="/usr/local/bin/containerd-shim-kata-${suffix}-v2"
    if [[ -e "${shim_link}" && ! -L "${shim_link}" ]]; then
      hotplug_die "${shim_link} exists and is not a symlink; set INSTALL_SYMLINKS=0 or move it manually"
    fi
  done < <(kata_backend_list_for_root "${kata_root}" "${KATA_RS_BACKENDS}" rs)

  hotplug_note "linking Kata runtime-rs backend shims into /usr/local/bin"
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    suffix="$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}")"
    sudo ln -sfn "${KATA_RS_LINK}/runtime-rs/bin/containerd-shim-kata-${suffix}-v2" "/usr/local/bin/containerd-shim-kata-${suffix}-v2"
  done < <(kata_backend_list_for_root "${kata_root}" "${KATA_RS_BACKENDS}" rs)
}

kata_runtime_rs_make_hypervisor() {
  local backend
  backend="$(hotplug_kata_normalize_backend "$1")"
  case "${backend}" in
    qemu)
      printf 'qemu\n'
      ;;
    clh)
      printf 'clh-runtime-rs\n'
      ;;
    fc)
      printf 'firecracker\n'
      ;;
    dragonball)
      printf 'dragonball\n'
      ;;
    remote)
      printf 'remote\n'
      ;;
    stratovirt)
      hotplug_die "Kata runtime-rs does not support StratoVirt"
      ;;
  esac
}

kata_runtime_rs_rust_target() {
  printf '%s-unknown-linux-%s\n' "${KATA_RS_ARCH}" "${KATA_RS_LIBC_RESOLVED}"
}

kata_runtime_rs_musl_cc() {
  case "${KATA_RS_ARCH}" in
    x86_64)
      printf 'x86_64-linux-musl-gcc\n'
      ;;
    aarch64)
      printf 'aarch64-linux-musl-gcc\n'
      ;;
    *)
      printf '%s-linux-musl-gcc\n' "${KATA_RS_ARCH}"
      ;;
  esac
}

kata_runtime_rs_gnu_multiarch() {
  case "${KATA_RS_ARCH}" in
    x86_64)
      printf 'x86_64-linux-gnu\n'
      ;;
    aarch64)
      printf 'aarch64-linux-gnu\n'
      ;;
    powerpc64le)
      printf 'powerpc64le-linux-gnu\n'
      ;;
    s390x)
      printf 's390x-linux-gnu\n'
      ;;
    *)
      printf '%s-linux-gnu\n' "${KATA_RS_ARCH}"
      ;;
  esac
}

kata_runtime_rs_zlib_libdir() {
  local multiarch dir

  multiarch="$(kata_runtime_rs_gnu_multiarch)"
  for dir in "/usr/lib/${multiarch}" /usr/lib64 /usr/lib; do
    if [[ -f "${dir}/libz.a" ]]; then
      printf '%s\n' "${dir}"
      return 0
    fi
  done
  return 1
}

ensure_kata_runtime_rs_rust_target() {
  local target_triple="$1"
  local toolchain_dir="$2"

  if (cd "${toolchain_dir}" && rustup target list --installed 2>/dev/null) | grep -Fx "${target_triple}" >/dev/null; then
    return
  fi

  hotplug_require_cmd rustup "install rustup or manually run: rustup target add ${target_triple}"
  hotplug_note "installing Rust target ${target_triple}"
  (cd "${toolchain_dir}" && rustup target add "${target_triple}")
}

ensure_kata_runtime_rs_c_toolchain() {
  local musl_cc

  [[ "${KATA_RS_LIBC_RESOLVED}" == "musl" ]] || return 0
  musl_cc="$(kata_runtime_rs_musl_cc)"
  if command -v "${musl_cc}" >/dev/null 2>&1; then
    return
  fi

  if command -v apt-get >/dev/null 2>&1; then
    hotplug_note "installing musl-tools for ${musl_cc}"
    sudo apt-get update
    sudo apt-get install -y musl-tools
  fi

  if ! command -v "${musl_cc}" >/dev/null 2>&1 && [[ "${KATA_RS_ARCH}" == "x86_64" ]] && command -v musl-gcc >/dev/null 2>&1; then
    sudo ln -sfn "$(command -v musl-gcc)" "/usr/local/bin/${musl_cc}"
  fi

  command -v "${musl_cc}" >/dev/null 2>&1 || hotplug_die "missing ${musl_cc}; install musl-tools or set KATA_RS_LIBC=gnu for a dynamic local runtime-rs build"
}

ensure_kata_runtime_rs_zlib() {
  [[ "${KATA_RS_LIBC_RESOLVED}" == "gnu" ]] || return 0
  if kata_runtime_rs_zlib_libdir >/dev/null; then
    return 0
  fi

  if command -v apt-get >/dev/null 2>&1; then
    hotplug_note "installing zlib1g-dev for Kata runtime-rs static zlib link"
    sudo apt-get update
    sudo apt-get install -y zlib1g-dev
  fi

  kata_runtime_rs_zlib_libdir >/dev/null || hotplug_die "missing libz.a; install zlib development headers or set KATA_RS_EXTRA_RUSTFLAGS='-L native=/path/to/libz'"
}

refresh_kata_rs_shims() {
  local kata_root="$1"
  local backend config_rel static_resource_mgmt

  [[ -x "${kata_root}/runtime-rs/bin/containerd-shim-kata-v2" ]] || hotplug_die "runtime-rs shim missing from ${kata_root}"
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    config_rel="$(hotplug_kata_backend_config_rel_for_flavor rs "${backend}")"
    static_resource_mgmt="$(hotplug_kata_parse_static_sandbox_resource_mgmt "${kata_root}/${config_rel}")"
    install_kata_rs_shim_with_sudo "${kata_root}" "${backend}"
    hotplug_note "shim containerd-shim-kata-$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}")-v2 -> ${config_rel} (static_sandbox_resource_mgmt=${static_resource_mgmt})"
  done < <(kata_backend_list_for_root "${kata_root}" "${KATA_RS_BACKENDS}" rs)
}

install_kata_runtime_rs() {
  local tag="$1"
  local source_dir kata_rs_install_dir staged_dir make_hypervisor backend config_rel static_resource_mgmt rust_target
  local extra_rustflags zlib_libdir
  local -a make_args

  hotplug_require_cmd git "install git to clone Kata source for runtime-rs"
  hotplug_require_cmd make "install make to build Kata runtime-rs"
  hotplug_require_cmd cargo "install Rust cargo to build Kata runtime-rs"
  hotplug_require_cmd rustc "install Rust to build Kata runtime-rs"
  hotplug_require_cmd jq "install jq; Kata runtime-rs Makefile uses it with cargo metadata"
  rust_target="$(kata_runtime_rs_rust_target)"

  [[ -d "${KATA_LINK}/share/kata-containers" ]] || hotplug_die "${KATA_LINK}/share/kata-containers is missing; install the Kata static release first or set KATA_LINK to an asset tree"
  source_dir="${KATA_RS_SOURCE_DIR:-${KATA_RS_SOURCE_PARENT}/kata-containers-${tag}}"
  kata_rs_install_dir="${INSTALL_PARENT}/kata-rs-${tag}"

  if [[ -e "${kata_rs_install_dir}" ]]; then
    [[ "${KATA_RS_REBUILD}" != "1" ]] || hotplug_die "${kata_rs_install_dir} already exists; remove it manually before rebuilding runtime-rs"
    [[ -x "${kata_rs_install_dir}/runtime-rs/bin/containerd-shim-kata-v2" ]] || hotplug_die "${kata_rs_install_dir} exists but lacks runtime-rs/bin/containerd-shim-kata-v2"
    hotplug_note "reusing existing Kata runtime-rs install ${kata_rs_install_dir}"
  else
    if [[ -d "${source_dir}/.git" ]]; then
      hotplug_note "using existing Kata source ${source_dir}"
    elif [[ -e "${source_dir}" ]]; then
      hotplug_die "${source_dir} exists but is not a git checkout"
    else
      mkdir -p "$(dirname "${source_dir}")"
      hotplug_note "cloning Kata source ${tag} into ${source_dir}"
      git clone --depth 1 --branch "${tag}" "${KATA_RS_CLONE_URL}" "${source_dir}"
    fi

    [[ -f "${source_dir}/src/runtime-rs/Makefile" ]] || hotplug_die "runtime-rs Makefile missing from ${source_dir}"
    ensure_kata_runtime_rs_rust_target "${rust_target}" "${source_dir}"
    ensure_kata_runtime_rs_c_toolchain
    ensure_kata_runtime_rs_zlib
    extra_rustflags="${KATA_RS_EXTRA_RUSTFLAGS}"
    if [[ "${KATA_RS_LIBC_RESOLVED}" == "gnu" ]]; then
      zlib_libdir="$(kata_runtime_rs_zlib_libdir)"
      extra_rustflags="${extra_rustflags:+${extra_rustflags} }-L native=${zlib_libdir}"
    fi
    make_hypervisor="$(kata_runtime_rs_make_hypervisor "${KATA_RS_DEFAULT_BACKEND}")"
    staged_dir="$(mktemp -d)"
    make_args=(
      ARCH="${KATA_RS_ARCH}"
      LIBC="${KATA_RS_LIBC_RESOLVED}"
      PREFIX="${kata_rs_install_dir}"
      BUILD_TYPE="${KATA_RS_BUILD_TYPE}"
      EXTRA_RUSTFLAGS="${extra_rustflags}"
      USE_BUILTIN_DB=true
      HYPERVISOR="${make_hypervisor}"
      PKGDATADIR="${KATA_LINK}/share/kata-containers"
      KERNELDIR="${KATA_LINK}/share/kata-containers"
      QEMUBINDIR="${KATA_LINK}/bin"
      CLHBINDIR="${KATA_LINK}/bin"
      FCBINDIR="${KATA_LINK}/bin"
      LIBEXECDIR="${KATA_LINK}/libexec"
      DEFVIRTIOFSDAEMON="${KATA_LINK}/libexec/virtiofsd"
    )
    hotplug_note "building Kata runtime-rs (${make_hypervisor}) from ${source_dir}"
    if ! make -C "${source_dir}/src/runtime-rs" runtime "${make_args[@]}"; then
      rm -rf "${staged_dir}"
      return 1
    fi
    if ! make -C "${source_dir}/src/runtime-rs" install DESTDIR="${staged_dir}" "${make_args[@]}"; then
      rm -rf "${staged_dir}"
      return 1
    fi

    hotplug_note "installing Kata runtime-rs to ${kata_rs_install_dir}"
    sudo mkdir -p "${INSTALL_PARENT}"
    sudo cp -a "${staged_dir}${kata_rs_install_dir}" "${INSTALL_PARENT}/"
    rm -rf "${staged_dir}"
  fi

  if [[ -e "${KATA_RS_LINK}" && ! -L "${KATA_RS_LINK}" ]]; then
    hotplug_die "${KATA_RS_LINK} exists and is not a symlink; refusing to replace it"
  fi
  sudo ln -sfn "${kata_rs_install_dir}" "${KATA_RS_LINK}"

  refresh_kata_rs_shims "${kata_rs_install_dir}"
  if [[ "${INSTALL_SYMLINKS}" == "1" ]]; then
    link_kata_rs_binaries "${kata_rs_install_dir}"
  fi

  "${KATA_RS_LINK}/runtime-rs/bin/containerd-shim-kata-v2" --version || true
  hotplug_note "installed Kata runtime-rs ${tag}"
  hotplug_note "generic runtime-rs shim path: ${KATA_RS_LINK}/runtime-rs/bin/containerd-shim-kata-v2"
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    config_rel="$(hotplug_kata_backend_config_rel_for_flavor rs "${backend}")"
    static_resource_mgmt="$(hotplug_kata_parse_static_sandbox_resource_mgmt "${kata_rs_install_dir}/${config_rel}")"
    hotplug_note "$(hotplug_kata_backend_pretty_for_flavor rs "${backend}") shim path: ${KATA_RS_LINK}/runtime-rs/bin/containerd-shim-kata-$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}")-v2"
    hotplug_note "$(hotplug_kata_backend_pretty_for_flavor rs "${backend}") runtime type: io.containerd.kata-$(hotplug_kata_backend_runtime_suffix_for_flavor rs "${backend}").v2"
    hotplug_note "$(hotplug_kata_backend_pretty_for_flavor rs "${backend}") config: ${KATA_RS_LINK}/${config_rel} (static_sandbox_resource_mgmt=${static_resource_mgmt})"
  done < <(kata_backend_list_for_root "${kata_rs_install_dir}" "${KATA_RS_BACKENDS}" rs)
}

case "$(uname -m)" in
  x86_64|amd64)
    KATA_ARCH="amd64"
    KATA_RS_ARCH="x86_64"
    QEMU_BINARY="qemu-system-x86_64"
    ;;
  aarch64|arm64)
    KATA_ARCH="arm64"
    KATA_RS_ARCH="aarch64"
    QEMU_BINARY="qemu-system-aarch64"
    ;;
  ppc64le)
    KATA_ARCH="ppc64le"
    KATA_RS_ARCH="powerpc64le"
    QEMU_BINARY="qemu-system-ppc64"
    ;;
  s390x)
    KATA_ARCH="s390x"
    KATA_RS_ARCH="s390x"
    QEMU_BINARY="qemu-system-s390x"
    ;;
  *)
    hotplug_die "unsupported architecture $(uname -m); set up Kata manually"
    ;;
esac

if [[ "${INSTALL_KATA_GO}" != "1" && "${INSTALL_KATA_RS}" != "1" ]]; then
  hotplug_die "nothing to install: set INSTALL_KATA_GO=1, INSTALL_KATA_RS=1, or KATA_FULL_ABLATION=1"
fi

case "${KATA_RS_LIBC}" in
  auto)
    KATA_RS_LIBC_RESOLVED="gnu"
    ;;
  musl|gnu)
    KATA_RS_LIBC_RESOLVED="${KATA_RS_LIBC}"
    ;;
  *)
    hotplug_die "unsupported KATA_RS_LIBC=${KATA_RS_LIBC}; expected auto, musl, or gnu"
    ;;
esac

if [[ "${KATA_REFRESH_SHIMS_ONLY}" == "1" ]]; then
  if [[ "${INSTALL_KATA_GO}" == "1" ]]; then
    [[ -d "${KATA_LINK}" ]] || hotplug_die "${KATA_LINK} does not exist; run just bench install-kata first"
    hotplug_note "refreshing Kata Go-runtime backend shim wrappers under ${KATA_LINK}"
    maybe_generate_kata_dragonball_config "${KATA_LINK}" 1
    while read -r backend; do
      [[ -n "${backend}" ]] || continue
      config_rel="$(hotplug_kata_backend_config_rel "${backend}")"
      static_resource_mgmt="$(hotplug_kata_parse_static_sandbox_resource_mgmt "${KATA_LINK}/${config_rel}")"
      install_kata_shim_with_sudo "${KATA_LINK}" "${backend}"
      hotplug_note "shim containerd-shim-kata-$(hotplug_kata_backend_runtime_suffix "${backend}")-v2 -> ${config_rel} (static_sandbox_resource_mgmt=${static_resource_mgmt})"
    done < <(kata_backend_list_for_root "${KATA_LINK}" "${KATA_BACKENDS}" go)
    if [[ "${INSTALL_SYMLINKS}" == "1" ]]; then
      link_kata_binaries "${KATA_LINK}"
    fi
  fi
  if [[ "${INSTALL_KATA_RS}" == "1" ]]; then
    [[ -d "${KATA_RS_LINK}" ]] || hotplug_die "${KATA_RS_LINK} does not exist; run INSTALL_KATA_GO=0 INSTALL_KATA_RS=1 just bench install-kata first"
    hotplug_note "refreshing Kata runtime-rs backend shim wrappers under ${KATA_RS_LINK}"
    refresh_kata_rs_shims "${KATA_RS_LINK}"
    if [[ "${INSTALL_SYMLINKS}" == "1" ]]; then
      link_kata_rs_binaries "${KATA_RS_LINK}"
    fi
  fi
  hotplug_note "refreshed Kata backend shims"
  exit 0
fi

release_json="$(mktemp)"
trap 'rm -f "${release_json}"' EXIT

if [[ "${KATA_VERSION}" == "latest" ]]; then
  api_url="https://api.github.com/repos/kata-containers/kata-containers/releases/latest"
else
  api_url="https://api.github.com/repos/kata-containers/kata-containers/releases/tags/${KATA_VERSION}"
fi

hotplug_note "querying ${api_url}"
curl -fsSL "${api_url}" -o "${release_json}"

tag="$(python3 - "${release_json}" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    release = json.load(handle)
print(release["tag_name"])
PY
)"

if [[ "${INSTALL_KATA_GO}" == "1" ]]; then
  read -r archive_name archive_url < <(
    python3 - "${release_json}" "${KATA_ARCH}" <<'PY'
import json
import sys

path, arch = sys.argv[1:]
with open(path, encoding="utf-8") as handle:
    release = json.load(handle)
prefix = f"kata-static-{release['tag_name']}-{arch}.tar."
matches = [
    (asset["name"], asset["browser_download_url"])
    for asset in release.get("assets", [])
    if asset["name"].startswith(prefix)
]
if not matches:
    raise SystemExit(f"missing kata-static asset for arch {arch}")
print(matches[0][0], matches[0][1])
PY
  )
fi

if [[ "${INSTALL_KATA_GO}" == "1" ]]; then
  case "${archive_name}" in
    *.tar.zst)
      hotplug_require_cmd zstd "install zstd to unpack ${archive_name}"
      ;;
    *.tar.xz|*.tar.gz)
      ;;
    *)
      hotplug_die "unsupported Kata archive format: ${archive_name}"
      ;;
  esac
fi

install_dir="${INSTALL_PARENT}/kata-${tag}"
if [[ "${INSTALL_KATA_GO}" == "1" ]]; then
  if [[ -e "${install_dir}" ]]; then
    hotplug_die "${install_dir} already exists; refusing to overwrite"
  fi
  if [[ -e "${KATA_LINK}" && ! -L "${KATA_LINK}" ]]; then
    hotplug_die "${KATA_LINK} exists and is not a symlink; refusing to replace it"
  fi

  mkdir -p "${DOWNLOAD_DIR}"
  archive_path="${DOWNLOAD_DIR}/${archive_name}"
  hotplug_note "downloading ${archive_name}"
  curl -fL -o "${archive_path}" "${archive_url}"

  extract_dir="$(mktemp -d)"
  trap 'rm -f "${release_json}"; rm -rf "${extract_dir}"' EXIT
  tar -xaf "${archive_path}" -C "${extract_dir}"

  if [[ -d "${extract_dir}/opt/kata" ]]; then
    extracted_kata="${extract_dir}/opt/kata"
  else
    shim_path="$(find "${extract_dir}" -type f -name containerd-shim-kata-v2 -print -quit)"
    if [[ -n "${shim_path}" ]]; then
      extracted_kata="$(dirname "$(dirname "${shim_path}")")"
    fi
  fi
  [[ -n "${extracted_kata:-}" && -d "${extracted_kata}" ]] || hotplug_die "could not locate extracted Kata tree"
  [[ -x "${extracted_kata}/bin/containerd-shim-kata-v2" ]] || hotplug_die "Kata shim missing from extracted tree"
  default_config_rel="share/defaults/kata-containers/configuration.toml"
  maybe_generate_kata_dragonball_config "${extracted_kata}" 0
  default_backend="$(hotplug_kata_normalize_backend "${KATA_DEFAULT_BACKEND}")"
  default_backend_config_rel="$(hotplug_kata_backend_config_rel "${default_backend}")"
  [[ -f "${extracted_kata}/${default_backend_config_rel}" ]] || hotplug_die "default backend ${KATA_DEFAULT_BACKEND} config ${default_backend_config_rel} missing from extracted Kata tree"
  if [[ "${default_backend}" == "qemu" ]]; then
    [[ -x "${extracted_kata}/bin/${QEMU_BINARY}" ]] || hotplug_die "QEMU binary ${QEMU_BINARY} missing from extracted Kata tree"
  fi

  if [[ -e "${extracted_kata}/${default_config_rel}" && ! -L "${extracted_kata}/${default_config_rel}" ]]; then
    cp -a "${extracted_kata}/${default_config_rel}" "${extracted_kata}/${default_config_rel}.upstream"
  fi
  ln -sfn "$(basename "${default_backend_config_rel}")" "${extracted_kata}/${default_config_rel}"

  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    config_rel="$(hotplug_kata_backend_config_rel "${backend}")"
    static_resource_mgmt="$(hotplug_kata_parse_static_sandbox_resource_mgmt "${extracted_kata}/${config_rel}")"
    write_kata_shim "${extracted_kata}" "${backend}"
    hotplug_note "prepared shim containerd-shim-kata-$(hotplug_kata_backend_runtime_suffix "${backend}")-v2 -> ${config_rel} (static_sandbox_resource_mgmt=${static_resource_mgmt})"
  done < <(kata_backend_list_for_root "${extracted_kata}" "${KATA_BACKENDS}" go)

  hotplug_note "installing to ${install_dir}"
  sudo mkdir -p "${INSTALL_PARENT}"
  sudo cp -a "${extracted_kata}" "${install_dir}"
  sudo ln -sfn "${install_dir}" "${KATA_LINK}"

  if [[ "${INSTALL_SYMLINKS}" == "1" ]]; then
    link_kata_binaries "${install_dir}"
  fi
else
  [[ -d "${KATA_LINK}" ]] || hotplug_die "${KATA_LINK} does not exist; install the Kata static release first or set INSTALL_KATA_GO=1"
  hotplug_note "skipping Kata Go-runtime install; reusing ${KATA_LINK}"
fi

if [[ "${INSTALL_KATA_RS}" == "1" ]]; then
  install_kata_runtime_rs "${tag}"
fi

if [[ "${RESTART_SERVICES}" == "1" ]]; then
  hotplug_note "restarting container runtime services"
  sudo systemctl restart containerd 2>/dev/null || hotplug_note "containerd restart skipped/failed"
  sudo systemctl restart docker 2>/dev/null || hotplug_note "docker restart skipped/failed"
else
  hotplug_note "not restarting container runtime services; set RESTART_SERVICES=1 if Docker/containerd cannot see the shim"
fi

if [[ "${INSTALL_KATA_GO}" == "1" ]]; then
  "${KATA_LINK}/bin/kata-runtime" --version || true
  hotplug_note "installed Kata Containers ${tag}"
  hotplug_note "generic shim path: ${KATA_LINK}/bin/containerd-shim-kata-v2"
  while read -r backend; do
    [[ -n "${backend}" ]] || continue
    suffix="$(hotplug_kata_backend_runtime_suffix "${backend}")"
    hotplug_note "$(hotplug_kata_backend_pretty "${backend}") shim path: ${KATA_LINK}/bin/containerd-shim-kata-${suffix}-v2"
    hotplug_note "$(hotplug_kata_backend_pretty "${backend}") runtime type: io.containerd.kata-${suffix}.v2"
  done < <(kata_backend_list_for_root "${install_dir}" "${KATA_BACKENDS}" go)
fi
