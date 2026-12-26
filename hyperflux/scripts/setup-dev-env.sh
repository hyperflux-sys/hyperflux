#!/usr/bin/env bash
set -euo pipefail

TARGET_TRIPLE="x86_64-unknown-none"
MODE="check"
VERIFY_BUILD=false

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKSPACE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${WORKSPACE_DIR}/.." && pwd)"

log() {
  printf '[hyperflux-setup] %s\n' "$*"
}

warn() {
  printf '[hyperflux-setup][warn] %s\n' "$*" >&2
}

die() {
  printf '[hyperflux-setup][error] %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage: setup-dev-env.sh [--check] [--install] [--verify-build] [--help]

Checks or installs the baseline dependencies required to build HyperFlux on a
fresh machine. The main goal is to make the "new server" bring-up path
repeatable, especially the pinned Rust toolchain and the guest target used by
FluxOS and guest apps.

Options:
  --check         Only inspect the current machine (default)
  --install       Install missing baseline packages on Debian/Ubuntu systems
                  when possible, then install the Rust toolchain pinned
                  in rust-toolchain.toml
  --verify-build  After checks/install, run:
                    cargo test -p hyperflux-vmm --no-run -- --test-threads=1
  --help          Show this message

Examples:
  ./hyperflux/scripts/setup-dev-env.sh --check
  ./hyperflux/scripts/setup-dev-env.sh --install
  ./hyperflux/scripts/setup-dev-env.sh --install --verify-build
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      MODE="check"
      ;;
    --install)
      MODE="install"
      ;;
    --verify-build)
      VERIFY_BUILD=true
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      die "Unknown argument: $1"
      ;;
  esac
  shift
done

if [[ -f /etc/os-release ]]; then
  # shellcheck disable=SC1091
  source /etc/os-release
else
  ID="unknown"
  PRETTY_NAME="unknown"
fi

SUDO=()
if [[ "${EUID}" -ne 0 ]]; then
  if command -v sudo >/dev/null 2>&1; then
    SUDO=(sudo)
  elif [[ "${MODE}" == "install" ]]; then
    die "Install mode requires root or sudo"
  fi
fi

install_apt_baseline() {
  local headers_pkg
  headers_pkg="linux-headers-$(uname -r)"
  local packages=(
    build-essential
    clang
    pkg-config
    make
    curl
    ca-certificates
    git
    meson
    ninja-build
    python3-pyelftools
    libnuma-dev
    "${headers_pkg}"
  )

  log "Installing baseline Ubuntu/Debian packages: ${packages[*]}"
  "${SUDO[@]}" apt-get update
  "${SUDO[@]}" apt-get install -y "${packages[@]}"
}

ensure_rustup() {
  if command -v rustup >/dev/null 2>&1; then
    return 0
  fi

  if [[ "${MODE}" != "install" ]]; then
    warn "rustup is missing"
    return 1
  fi

  log "Installing rustup"
  curl https://sh.rustup.rs -sSf | sh -s -- -y
  # shellcheck disable=SC1090
  source "${HOME}/.cargo/env"
}

TOOLCHAIN_FILE="${REPO_ROOT}/rust-toolchain.toml"
PINNED_TOOLCHAIN="$(sed -n 's/^channel *= *"\(.*\)"/\1/p' "${TOOLCHAIN_FILE}")"
[[ -n "${PINNED_TOOLCHAIN}" ]] || die "Cannot read the toolchain channel from ${TOOLCHAIN_FILE}"

pinned_toolchain_ready() {
  rustup toolchain list | grep "^${PINNED_TOOLCHAIN}-" >/dev/null &&
    rustup target list --installed --toolchain "${PINNED_TOOLCHAIN}" | grep -x "${TARGET_TRIPLE}" >/dev/null &&
    rustup component list --installed --toolchain "${PINNED_TOOLCHAIN}" | grep '^rustfmt' >/dev/null &&
    rustup component list --installed --toolchain "${PINNED_TOOLCHAIN}" | grep '^clippy' >/dev/null
}

# rust-toolchain.toml pins the compiler, rustfmt, clippy and the guest target.
ensure_rust_toolchain() {
  if ! command -v rustup >/dev/null 2>&1; then
    warn "Cannot check Rust ${PINNED_TOOLCHAIN} without rustup"
    return 1
  fi

  # RUSTUP_TOOLCHAIN and `rustup override` take precedence over the file.
  if [[ -n "${RUSTUP_TOOLCHAIN:-}" && "${RUSTUP_TOOLCHAIN}" != "${PINNED_TOOLCHAIN}"* ]]; then
    warn "RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN} overrides rust-toolchain.toml (${PINNED_TOOLCHAIN}); unset it for this repository"
  fi

  if pinned_toolchain_ready; then
    return 0
  fi

  if [[ "${MODE}" != "install" ]]; then
    warn "Rust ${PINNED_TOOLCHAIN} with rustfmt, clippy and ${TARGET_TRIPLE} is missing"
    return 1
  fi

  log "Installing Rust ${PINNED_TOOLCHAIN} from rust-toolchain.toml"
  (cd "${REPO_ROOT}" && env -u RUSTUP_TOOLCHAIN rustup toolchain install)
}

check_cmd() {
  local cmd="$1"
  if command -v "${cmd}" >/dev/null 2>&1; then
    printf 'ok'
  else
    printf 'missing'
  fi
}

check_kernel_headers() {
  [[ -d "/lib/modules/$(uname -r)/build" ]]
}

check_kvm() {
  [[ -e /dev/kvm ]]
}

check_kvm_access() {
  [[ -r /dev/kvm && -w /dev/kvm ]]
}

check_dpdk_submodule() {
  [[ -d "${WORKSPACE_DIR}/deps/dpdk/.git" || -f "${WORKSPACE_DIR}/deps/dpdk/.git" ]]
}

check_dpdk_build() {
  local pc
  pc="$(find "${WORKSPACE_DIR}/deps/dpdk/build" -path '*/pkgconfig/libdpdk.pc' -type f -print -quit 2>/dev/null || true)"
  [[ -n "${pc}" ]] || return 1
  PKG_CONFIG_PATH="$(dirname "${pc}")" pkg-config --exists libdpdk
}

check_rdtsc_passthrough() {
  if bash "${SCRIPT_DIR}/check-rdtsc-exiting.sh"; then
    printf '[check] rdtsc passthrough: OK\n'
  else
    warn "rdtsc passthrough check failed; this host may trap RDTSC/RDTSCP. Re-run on a host or VM that allows rdtsc passthrough, then retry --check."
    return 1
  fi
}

maybe_install_baseline() {
  if [[ "${MODE}" != "install" ]]; then
    return 0
  fi

  case "${ID:-unknown}" in
    ubuntu|debian)
      install_apt_baseline
      ;;
    *)
      warn "Automatic package installation is only implemented for Debian/Ubuntu; continuing with manual checks"
      ;;
  esac
}

verify_build() {
  if [[ "${VERIFY_BUILD}" != true ]]; then
    return 0
  fi

  log "Verifying guest-enabled build from ${WORKSPACE_DIR}"
  (
    cd "${WORKSPACE_DIR}"
    cargo test -p hyperflux-vmm --no-run -- --test-threads=1
  )
}

log "Repo root: ${REPO_ROOT}"
log "Workspace: ${WORKSPACE_DIR}"
log "OS: ${PRETTY_NAME:-unknown}"
log "Mode: ${MODE}"

maybe_install_baseline
ensure_rustup || true

if [[ -f "${HOME}/.cargo/env" ]]; then
  # shellcheck disable=SC1090
  source "${HOME}/.cargo/env"
fi

ensure_rust_toolchain || true

if [[ "${MODE}" == "check" ]]; then
  check_rdtsc_passthrough || true
fi

kernel_headers_state="missing"
if check_kernel_headers; then
  kernel_headers_state="ok"
else
  warn "Kernel headers for $(uname -r) are missing; kFlux builds will fail until they are installed"
fi

kvm_state="missing"
kvm_access_state="n/a"
if check_kvm; then
  kvm_state="ok"
  if check_kvm_access; then
    kvm_access_state="ok"
  else
    kvm_access_state="limited"
    warn "/dev/kvm exists but the current user cannot read/write it"
  fi
else
  warn "/dev/kvm is not present; KVM-backed execution will not work on this host"
fi

toolchain_state="missing"
if command -v rustup >/dev/null 2>&1 && pinned_toolchain_ready; then
  toolchain_state="ok"
fi

dpdk_submodule_state="missing"
if check_dpdk_submodule; then
  dpdk_submodule_state="ok"
else
  warn "DPDK submodule is missing; run: git submodule update --init hyperflux/deps/dpdk"
fi

dpdk_build_state="missing"
if check_dpdk_build; then
  dpdk_build_state="ok"
else
  warn "Repo-local DPDK is not built; run: just dpdk-build"
fi

printf '\n'
printf '%-24s %s\n' "cargo" "$(check_cmd cargo)"
printf '%-24s %s\n' "rustup" "$(check_cmd rustup)"
printf '%-24s %s\n' "make" "$(check_cmd make)"
printf '%-24s %s\n' "gcc" "$(check_cmd gcc)"
printf '%-24s %s\n' "clang" "$(check_cmd clang)"
printf '%-24s %s\n' "pkg-config" "$(check_cmd pkg-config)"
printf '%-24s %s\n' "meson" "$(check_cmd meson)"
printf '%-24s %s\n' "ninja" "$(check_cmd ninja)"
printf '%-24s %s\n' "python3" "$(check_cmd python3)"
printf '%-24s %s\n' "rust ${PINNED_TOOLCHAIN}" "${toolchain_state}"
printf '%-24s %s\n' "kernel headers" "${kernel_headers_state}"
printf '%-24s %s\n' "/dev/kvm" "${kvm_state}"
printf '%-24s %s\n' "kvm access" "${kvm_access_state}"
printf '%-24s %s\n' "dpdk submodule" "${dpdk_submodule_state}"
printf '%-24s %s\n' "dpdk build" "${dpdk_build_state}"

printf '\n'
log "Recommended next steps:"
printf '  1. %s\n' "just bootstrap-install"
printf '  2. %s\n' "just vmm-test"
printf '  3. %s\n' "just kflux-build"
printf '  4. %s\n' "just dpdk-build"

verify_build
