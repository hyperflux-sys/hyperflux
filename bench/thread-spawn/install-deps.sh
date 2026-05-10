#!/usr/bin/env bash
# Dependency checker/installer for the canonical thread-spawn comparator suite.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/common.sh"

usage() {
    cat <<'EOF'
Usage: bench/thread-spawn/install-deps.sh [--check|--install] [--environment ENV] [--runtime RUNTIME]

By default, this script checks dependencies and prints missing tools.
With --install, it installs host packages for the selected benchmark target and
prepares local Firecracker assets when requested.

Examples:
  bench/thread-spawn/install-deps.sh --check
  bench/thread-spawn/install-deps.sh --check --environment qemu
  bench/thread-spawn/install-deps.sh --check --environment firecracker
  bench/thread-spawn/install-deps.sh --install --environment all
EOF
}

ENVIRONMENT="all"
RUNTIME="all"
MODE="check"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --check) MODE="check"; shift ;;
        --install) MODE="install"; shift ;;
        --environment)
            [[ $# -ge 2 ]] || thread_spawn_die "--environment requires a value"
            ENVIRONMENT="$2"; shift 2 ;;
        --runtime)
            [[ $# -ge 2 ]] || thread_spawn_die "--runtime requires a value"
            RUNTIME="$2"; shift 2 ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            thread_spawn_die "unknown argument: $1" ;;
    esac
done

case "${ENVIRONMENT}" in
    all|host|docker|qemu|firecracker) ;;
    *) thread_spawn_die "unknown environment: ${ENVIRONMENT}" ;;
esac

case "${RUNTIME}" in
    all|pthread|go|tokio) ;;
    *) thread_spawn_die "unknown runtime: ${RUNTIME}" ;;
esac

missing=0

check_cmd() {
    local cmd="$1"
    local hint="$2"
    if command -v "${cmd}" >/dev/null 2>&1; then
        printf '[thread-spawn][deps] ok: %s\n' "${cmd}"
    else
        printf '[thread-spawn][deps] missing: %s (%s)\n' "${cmd}" "${hint}" >&2
        missing=1
    fi
}

has_environment() {
    case "${ENVIRONMENT}" in
        all) return 0 ;;
        "$1") return 0 ;;
        *) return 1 ;;
    esac
}

has_runtime() {
    case "${RUNTIME}" in
        all) return 0 ;;
        "$1") return 0 ;;
        *) return 1 ;;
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

ensure_apt_host() {
    if ! command -v apt-get >/dev/null 2>&1; then
        thread_spawn_die "--install currently supports apt-get based Linux hosts"
    fi
    if [[ ! -r /etc/os-release ]]; then
        thread_spawn_die "cannot detect Linux distribution from /etc/os-release"
    fi
}

apt_install() {
    ensure_apt_host
    run_root apt-get update
    run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y "$@"
}

DID_INSTALL_DOCKER=0
DID_INSTALL_QEMU=0

install_runtime_deps() {
    local packages=(util-linux python3)
    if has_runtime pthread; then
        packages+=(g++)
    fi
    if has_runtime go; then
        packages+=(golang-go)
    fi
    if has_runtime tokio; then
        packages+=(cargo)
    fi
    apt_install "${packages[@]}"
}

install_qemu_deps() {
    if [[ "${DID_INSTALL_QEMU}" -eq 1 ]]; then
        return 0
    fi
    apt_install qemu-system-x86 busybox cpio gzip e2fsprogs
    DID_INSTALL_QEMU=1
}

install_qemu_assets() {
    local kernel prepare_qemu_kernel
    kernel="${THREAD_SPAWN_QEMU_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}}}"
    prepare_qemu_kernel="${THREAD_SPAWN_QEMU_KERNEL_PREPARE:-${THREAD_SPAWN_QEMU_ASSETS_DIR}/prepare-kernel.sh}"

    if [[ -r "${kernel}" ]]; then
        printf '[thread-spawn][deps] QEMU kernel already present: %s\n' "${kernel}"
    elif [[ "${kernel}" == "${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}" ]]; then
        [[ -x "${prepare_qemu_kernel}" ]] || thread_spawn_die "QEMU kernel prepare script is not executable: ${prepare_qemu_kernel}"
        printf '[thread-spawn][deps] preparing local QEMU kernel via %s\n' "${prepare_qemu_kernel}"
        QEMU_KERNEL_OUT="${kernel}" "${prepare_qemu_kernel}"
    else
        thread_spawn_die "cannot install custom QEMU kernel path: ${kernel}; unset THREAD_SPAWN_QEMU_KERNEL/THREAD_SPAWN_KERNEL to prepare the repo-local default"
    fi
}

install_docker_deps() {
    if [[ "${DID_INSTALL_DOCKER}" -eq 1 ]]; then
        return 0
    fi
    ensure_apt_host
    # Follow Docker's apt repository flow for Ubuntu/Debian instead of relying
    # on the distro docker.io package.
    # Reference: https://docs.docker.com/engine/install/
    # Reference: https://docs.docker.com/engine/install/ubuntu/
    # Reference: https://docs.docker.com/engine/install/debian/
    # shellcheck disable=SC1091
    source /etc/os-release
    local docker_os
    case "${ID:-}" in
        ubuntu|debian) docker_os="${ID}" ;;
        *)
            thread_spawn_die "Docker --install supports Ubuntu/Debian official apt repositories; detected ID=${ID:-unknown}"
            ;;
    esac

    apt_install ca-certificates curl gnupg
    run_root install -m 0755 -d /etc/apt/keyrings
    curl -fsSL "https://download.docker.com/linux/${docker_os}/gpg" \
        | run_root gpg --batch --yes --dearmor -o /etc/apt/keyrings/docker.gpg
    run_root chmod a+r /etc/apt/keyrings/docker.gpg

    local arch codename
    arch="$(dpkg --print-architecture)"
    codename="${VERSION_CODENAME:-}"
    [[ -n "${codename}" ]] || thread_spawn_die "cannot determine VERSION_CODENAME for Docker apt repository"

    printf 'deb [arch=%s signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/%s %s stable\n' \
        "${arch}" "${docker_os}" "${codename}" \
        | run_root tee /etc/apt/sources.list.d/docker.list >/dev/null

    apt_install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
    run_root systemctl enable --now docker || run_root service docker start || true
    DID_INSTALL_DOCKER=1
}

install_firecracker_assets() {
    local build_firecracker kernel download_kernel firecracker_path
    build_firecracker="${THREAD_SPAWN_FIRECRACKER_BUILD:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/build-firecracker.sh}"
    firecracker_path="${FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}}}"
    kernel="${THREAD_SPAWN_FIRECRACKER_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT}}}"
    download_kernel="${THREAD_SPAWN_FIRECRACKER_KERNEL_DOWNLOAD:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/download-kernel.sh}"

    apt_install git curl grep coreutils
    install_docker_deps

    if [[ -x "${firecracker_path}" ]]; then
        printf '[thread-spawn][deps] Firecracker binary already present: %s\n' "${firecracker_path}"
    elif [[ "${firecracker_path}" == "${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}" ]]; then
        [[ -x "${build_firecracker}" ]] || thread_spawn_die "Firecracker builder is not executable: ${build_firecracker}"
        printf '[thread-spawn][deps] building local Firecracker binary via %s\n' "${build_firecracker}"
        "${build_firecracker}"
    else
        thread_spawn_die "cannot install custom Firecracker binary path: ${firecracker_path}; unset FIRECRACKER_BIN/THREAD_SPAWN_FIRECRACKER_BIN to build the repo-local default"
    fi

    if [[ ! -r "${kernel}" ]]; then
        [[ -x "${download_kernel}" ]] || thread_spawn_die "Firecracker kernel downloader is not executable: ${download_kernel}"
        printf '[thread-spawn][deps] downloading Firecracker benchmark kernel via %s\n' "${download_kernel}"
        FIRECRACKER_KERNEL_OUT="${kernel}" "${download_kernel}"
    fi
}

install_selected_deps() {
    install_runtime_deps
    if has_environment docker; then
        install_docker_deps
    fi
    if has_environment qemu; then
        install_qemu_deps
        install_qemu_assets
    fi
    if has_environment firecracker; then
        install_qemu_deps
        install_qemu_assets
        install_firecracker_assets
    fi
}

if [[ "${MODE}" == "install" ]]; then
    install_selected_deps
    printf '[thread-spawn][deps] install step complete; running dependency check\n'
fi

if has_runtime pthread; then
    check_cmd g++ "C++ compiler for pthread workload"
fi
if has_runtime go; then
    check_cmd go "Go toolchain for goroutine workload"
fi
if has_runtime tokio; then
    check_cmd cargo "Rust Cargo for Tokio workload"
fi

check_cmd taskset "util-linux CPU affinity tool"
check_cmd python3 "suite aggregation and comparison scripts"

if has_environment docker; then
    check_cmd docker "Docker engine for container environment"
fi

check_vm_builder_deps() {
    check_cmd busybox "busybox for VM initramfs"
    check_cmd cpio "initramfs builder"
    check_cmd gzip "initramfs builder"
    check_cmd mkfs.ext4 "e2fsprogs rootfs builder"
}

if has_environment qemu; then
    check_cmd qemu-system-x86_64 "QEMU system emulator"
    check_vm_builder_deps
    QEMU_KERNEL="${THREAD_SPAWN_QEMU_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}}}"
    if [[ -r "${QEMU_KERNEL}" ]]; then
        printf '[thread-spawn][deps] ok: QEMU kernel %s\n' "${QEMU_KERNEL}"
    elif [[ "${QEMU_KERNEL}" == "${THREAD_SPAWN_QEMU_KERNEL_DEFAULT}" ]]; then
        PREPARE_QEMU_KERNEL="${THREAD_SPAWN_QEMU_KERNEL_PREPARE:-${THREAD_SPAWN_QEMU_ASSETS_DIR}/prepare-kernel.sh}"
        if [[ -x "${PREPARE_QEMU_KERNEL}" ]]; then
            check_cmd sudo "copy unreadable /boot kernel into qemu assets if needed"
            printf '[thread-spawn][deps] note: default QEMU kernel missing; run %s, run this script with --install --environment qemu, or let run-qemu.sh prepare it\n' "${PREPARE_QEMU_KERNEL}"
        else
            printf '[thread-spawn][deps] missing: QEMU kernel %s and prepare script %s is not executable\n' \
                "${QEMU_KERNEL}" "${PREPARE_QEMU_KERNEL}" >&2
            missing=1
        fi
    else
        printf '[thread-spawn][deps] missing: QEMU kernel %s (set THREAD_SPAWN_QEMU_KERNEL or THREAD_SPAWN_KERNEL)\n' \
            "${QEMU_KERNEL}" >&2
        missing=1
    fi
    if [[ ! -r /dev/kvm ]]; then
        printf '[thread-spawn][deps] missing: /dev/kvm readable access for QEMU/KVM\n' >&2
        missing=1
    fi
fi

if has_environment firecracker; then
    FIRECRACKER_PATH="${FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN:-${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}}}"
    if [[ -x "${FIRECRACKER_PATH}" ]]; then
        printf '[thread-spawn][deps] ok: Firecracker binary %s\n' "${FIRECRACKER_PATH}"
    elif [[ "${FIRECRACKER_PATH}" == "${THREAD_SPAWN_FIRECRACKER_BIN_DEFAULT}" ]]; then
        BUILD_FIRECRACKER="${THREAD_SPAWN_FIRECRACKER_BUILD:-${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/build-firecracker.sh}"
        if [[ -x "${BUILD_FIRECRACKER}" ]]; then
            check_cmd docker "Firecracker devtool build backend"
            check_cmd sudo "start Docker and install the built Firecracker binary"
            check_cmd systemctl "start Docker for Firecracker build"
            if [[ ! -x "${THREAD_SPAWN_FIRECRACKER_ASSETS_DIR}/src/tools/devtool" ]]; then
                check_cmd git "fetch Firecracker source before building"
            fi
            printf '[thread-spawn][deps] note: default Firecracker binary missing; run %s, run this script with --install --environment firecracker, or let run-firecracker.sh build it\n' "${BUILD_FIRECRACKER}"
        else
            printf '[thread-spawn][deps] missing: Firecracker binary %s and builder %s is not executable\n' \
                "${FIRECRACKER_PATH}" "${BUILD_FIRECRACKER}" >&2
            missing=1
        fi
    else
        printf '[thread-spawn][deps] missing: Firecracker binary %s (set FIRECRACKER_BIN or THREAD_SPAWN_FIRECRACKER_BIN)\n' \
            "${FIRECRACKER_PATH}" >&2
        missing=1
    fi
    check_vm_builder_deps
    if [[ ! -r /dev/kvm ]]; then
        printf '[thread-spawn][deps] missing: /dev/kvm readable access for Firecracker\n' >&2
        missing=1
    fi
    KERNEL="${THREAD_SPAWN_FIRECRACKER_KERNEL:-${THREAD_SPAWN_KERNEL:-${THREAD_SPAWN_FIRECRACKER_KERNEL_DEFAULT}}}"
    if [[ -r "${KERNEL}" ]]; then
        printf '[thread-spawn][deps] ok: Firecracker kernel %s\n' "${KERNEL}"
    else
        check_cmd curl "download the default Firecracker CI kernel"
        printf '[thread-spawn][deps] note: default Firecracker kernel missing; run bench/firecracker-assets/download-kernel.sh, run this script with --install --environment firecracker, or let run-firecracker.sh download it\n'
    fi
fi

if [[ "${missing}" -ne 0 ]]; then
    exit 1
fi

printf '[thread-spawn][deps] dependency check passed\n'
