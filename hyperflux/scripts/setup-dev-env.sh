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
  --check         Only list what is missing; builds and changes nothing (default)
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

check_dpdk_build() {
  local pc
  pc="$(find "${WORKSPACE_DIR}/deps/dpdk/build" -path '*/pkgconfig/libdpdk.pc' -type f -print -quit 2>/dev/null || true)"
  [[ -n "${pc}" ]] || return 1
  PKG_CONFIG_PATH="$(dirname "${pc}")" pkg-config --exists libdpdk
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

build_missing=()
for cmd in cargo rustup gcc make; do
  [[ "$(check_cmd "${cmd}")" == ok ]] || build_missing+=("${cmd}")
done
rust_state="missing"
if command -v rustup >/dev/null 2>&1 && pinned_toolchain_ready; then
  rust_state="ok"
else
  build_missing+=("Rust ${PINNED_TOOLCHAIN}")
fi

kvm_state="missing"
if check_kvm_access; then
  kvm_state="ok"
elif check_kvm; then
  kvm_state="no access"
fi

headers_state="missing"
if check_kernel_headers; then
  headers_state="ok"
fi

dpdk_tools_state="ok"
for cmd in git meson ninja pkg-config; do
  [[ "$(check_cmd "${cmd}")" == ok ]] || dpdk_tools_state="missing"
done
dpdk_build_state="not built"
if check_dpdk_build; then
  dpdk_build_state="ok"
fi

row() { printf '  %-28s %s\n' "$1" "$2"; }
printf '\nTo build and run HyperFlux:\n'
for cmd in cargo rustup gcc make; do
  row "${cmd}" "$(check_cmd "${cmd}")"
done
row "Rust ${PINNED_TOOLCHAIN}" "${rust_state}"
row "/dev/kvm" "${kvm_state}"
printf '\nFor the kFlux kernel module:\n'
row "headers for $(uname -r)" "${headers_state}"
printf '\nFor external networking (optional):\n'
row "git, meson, ninja, pkg-config" "${dpdk_tools_state}"
row "DPDK" "${dpdk_build_state}"
printf '\nFor the benchmarks:\n'
row "python3" "$(check_cmd python3)"

printf '\n'
ready=true
if ((${#build_missing[@]} > 0)); then
  ready=false
  missing="$(printf '%s, ' "${build_missing[@]}")"
  log "Missing: ${missing%, }. On Ubuntu or Debian, run: just bootstrap-install"
fi
case "${kvm_state}" in
  missing)
    ready=false
    log "This host has no /dev/kvm. Turn on virtualization in the firmware, or nested virtualization if this is a VM."
    ;;
  "no access")
    ready=false
    log "You may not use /dev/kvm. Run: sudo usermod -aG kvm \"\$USER\", then log in again."
    ;;
esac
if [[ "${ready}" == true ]]; then
  log "Ready. Next: just build-host, then the quick start in README.md"
fi
if [[ "${headers_state}" != ok ]]; then
  log "To use kFlux, install the kernel headers first: just bootstrap-install"
fi

verify_build
