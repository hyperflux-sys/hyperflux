#!/usr/bin/env bash
# Download the Firecracker CI guest kernel used by local benchmark harnesses.
# Reference: https://github.com/firecracker-microvm/firecracker/blob/main/docs/getting-started.md

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARCH="${FIRECRACKER_KERNEL_ARCH:-$(uname -m)}"
RELEASE_URL="${FIRECRACKER_RELEASE_URL:-https://github.com/firecracker-microvm/firecracker/releases}"
S3_LIST_URL="${FIRECRACKER_CI_LIST_URL:-http://spec.ccfc.min.s3.amazonaws.com/}"
S3_DOWNLOAD_URL="${FIRECRACKER_CI_DOWNLOAD_URL:-https://s3.amazonaws.com/spec.ccfc.min}"
OUT="${FIRECRACKER_KERNEL_OUT:-${SCRIPT_DIR}/vmlinux}"

require_cmd() {
    local cmd="$1"
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        printf '[firecracker-assets][error] missing required command: %s\n' "${cmd}" >&2
        exit 1
    fi
}

require_cmd curl
require_cmd grep
require_cmd sort

download() {
    local url="$1"
    local out="$2"
    if command -v wget >/dev/null 2>&1; then
        wget -q -O "${out}" "${url}"
    elif command -v curl >/dev/null 2>&1; then
        curl -fsSL -o "${out}" "${url}"
    else
        printf '[firecracker-assets][error] missing wget or curl\n' >&2
        exit 1
    fi
}

latest_version="$(basename "$(curl -fsSLI -o /dev/null -w '%{url_effective}' "${RELEASE_URL}/latest")")"
CI_VERSION="${FIRECRACKER_CI_VERSION:-${latest_version%.*}}"

latest_kernel_key="$(
    curl -fsSL "${S3_LIST_URL}?prefix=firecracker-ci/${CI_VERSION}/${ARCH}/vmlinux-&list-type=2" \
        | grep -oP "(?<=<Key>)(firecracker-ci/${CI_VERSION}/${ARCH}/vmlinux-[0-9]+\\.[0-9]+\\.[0-9]{1,3})(?=</Key>)" \
        | sort -V \
        | tail -1
)"

if [[ -z "${latest_kernel_key}" ]]; then
    printf '[firecracker-assets][error] no Firecracker CI kernel found for CI_VERSION=%s ARCH=%s\n' \
        "${CI_VERSION}" "${ARCH}" >&2
    exit 1
fi

mkdir -p "$(dirname "${OUT}")"
tmp="${OUT}.tmp.$$"
trap 'rm -f "${tmp}"' EXIT

printf '[firecracker-assets] downloading %s\n' "${latest_kernel_key}"
download "${S3_DOWNLOAD_URL}/${latest_kernel_key}" "${tmp}"
chmod 0644 "${tmp}"
mv "${tmp}" "${OUT}"
trap - EXIT

{
    printf 'FIRECRACKER_RELEASE=%s\n' "${latest_version}"
    printf 'FIRECRACKER_CI_VERSION=%s\n' "${CI_VERSION}"
    printf 'FIRECRACKER_KERNEL_ARCH=%s\n' "${ARCH}"
    printf 'FIRECRACKER_KERNEL_KEY=%s\n' "${latest_kernel_key}"
    printf 'FIRECRACKER_KERNEL_PATH=%s\n' "${OUT}"
    if command -v sha256sum >/dev/null 2>&1; then
        printf 'FIRECRACKER_KERNEL_SHA256=%s\n' "$(sha256sum "${OUT}" | awk '{print $1}')"
    fi
} > "${OUT}.metadata.env"

printf '[firecracker-assets] wrote kernel: %s\n' "${OUT}"
printf '[firecracker-assets] wrote metadata: %s\n' "${OUT}.metadata.env"
