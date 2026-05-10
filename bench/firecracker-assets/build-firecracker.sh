#!/usr/bin/env bash

set -euo pipefail

ARCH="$(uname -m)"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

SRC_DIR="${SCRIPT_DIR}/src"
BIN_DIR="${SCRIPT_DIR}/bin"
FIRECRACKER_GIT_URL="${FIRECRACKER_GIT_URL:-https://github.com/firecracker-microvm/firecracker.git}"
FIRECRACKER_GIT_REF="${FIRECRACKER_GIT_REF:-}"

mkdir -p "${BIN_DIR}"

if [[ ! -x "${SRC_DIR}/tools/devtool" ]]; then
    if [[ -e "${SRC_DIR}" ]]; then
        printf '[firecracker-assets][error] %s exists but does not look like a Firecracker source tree\n' "${SRC_DIR}" >&2
        exit 1
    fi
    command -v git >/dev/null 2>&1 || {
        printf '[firecracker-assets][error] git is required to fetch Firecracker source\n' >&2
        exit 1
    }
    printf '[firecracker-assets] cloning Firecracker source into %s\n' "${SRC_DIR}"
    git clone "${FIRECRACKER_GIT_URL}" "${SRC_DIR}"
fi

if [[ -n "${FIRECRACKER_GIT_REF}" ]]; then
    git -C "${SRC_DIR}" fetch --tags
    git -C "${SRC_DIR}" checkout "${FIRECRACKER_GIT_REF}"
fi

sudo systemctl start docker
sudo "${SRC_DIR}/tools/devtool" build
sudo install -m 0755 \
    "${SRC_DIR}/build/cargo_target/${ARCH}-unknown-linux-musl/debug/firecracker" \
    "${BIN_DIR}/firecracker"
