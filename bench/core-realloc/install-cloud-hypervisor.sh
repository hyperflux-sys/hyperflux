#!/usr/bin/env bash
# Install Cloud Hypervisor release binaries under /opt for local benchmark use.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC2034 # consumed by sourced hotplug-common.sh helpers
HOTPLUG_LOG_PREFIX="[core-realloc][install-cloud-hypervisor]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"

INSTALL_ROOT="${INSTALL_ROOT:-/opt/cloud-hypervisor}"
INSTALL_SYMLINKS="${INSTALL_SYMLINKS:-1}"
SETCAP_NET_ADMIN="${SETCAP_NET_ADMIN:-1}"
DEFAULT_CLOUD_HYPERVISOR_VERSION="v52.0"
CLOUD_HYPERVISOR_VERSION="${CLOUD_HYPERVISOR_VERSION:-${DEFAULT_CLOUD_HYPERVISOR_VERSION}}"
DOWNLOAD_DIR="${DOWNLOAD_DIR:-${SCRIPT_DIR}/target/downloads}"

hotplug_require_cmd curl "install curl"
hotplug_require_cmd python3 "install python3"
hotplug_require_cmd sudo "install sudo or run the install steps manually"

case "$(uname -m)" in
  x86_64|amd64)
    CH_ASSET="cloud-hypervisor-static"
    REMOTE_ASSET="ch-remote-static"
    ;;
  aarch64|arm64)
    CH_ASSET="cloud-hypervisor-static-aarch64"
    REMOTE_ASSET="ch-remote-static-aarch64"
    ;;
  *)
    hotplug_die "unsupported architecture $(uname -m); set up Cloud Hypervisor manually"
    ;;
esac

release_json="$(mktemp)"
trap 'rm -f "${release_json}"' EXIT

if [[ "${CLOUD_HYPERVISOR_VERSION}" == "latest" ]]; then
  api_url="https://api.github.com/repos/cloud-hypervisor/cloud-hypervisor/releases/latest"
else
  api_url="https://api.github.com/repos/cloud-hypervisor/cloud-hypervisor/releases/tags/${CLOUD_HYPERVISOR_VERSION}"
fi

hotplug_note "querying ${api_url}"
curl -fsSL "${api_url}" -o "${release_json}"

read -r tag ch_url remote_url < <(
  python3 - "${release_json}" "${CH_ASSET}" "${REMOTE_ASSET}" <<'PY'
import json
import sys

path, ch_asset, remote_asset = sys.argv[1:]
with open(path, encoding="utf-8") as handle:
    release = json.load(handle)
assets = {asset["name"]: asset["browser_download_url"] for asset in release.get("assets", [])}
missing = [name for name in (ch_asset, remote_asset) if name not in assets]
if missing:
    raise SystemExit(f"missing release assets: {', '.join(missing)}")
print(release["tag_name"], assets[ch_asset], assets[remote_asset])
PY
)

install_dir="${INSTALL_ROOT}/${tag}"
mkdir -p "${DOWNLOAD_DIR}"

if [[ -e "${install_dir}" ]]; then
  hotplug_die "${install_dir} already exists; refusing to overwrite"
fi

ch_tmp="${DOWNLOAD_DIR}/${CH_ASSET}-${tag}"
remote_tmp="${DOWNLOAD_DIR}/${REMOTE_ASSET}-${tag}"

hotplug_note "downloading ${CH_ASSET} ${tag}"
curl -fL -o "${ch_tmp}" "${ch_url}"
hotplug_note "downloading ${REMOTE_ASSET} ${tag}"
curl -fL -o "${remote_tmp}" "${remote_url}"
chmod +x "${ch_tmp}" "${remote_tmp}"

tmp_install="$(mktemp -d)"
trap 'rm -f "${release_json}"; rm -rf "${tmp_install}"' EXIT
mkdir -p "${tmp_install}/bin"
cp "${ch_tmp}" "${tmp_install}/bin/cloud-hypervisor"
cp "${remote_tmp}" "${tmp_install}/bin/ch-remote"

hotplug_note "installing to ${install_dir}"
sudo mkdir -p "${INSTALL_ROOT}"
sudo cp -a "${tmp_install}" "${install_dir}"
if [[ -e "${INSTALL_ROOT}/current" && ! -L "${INSTALL_ROOT}/current" ]]; then
  hotplug_die "${INSTALL_ROOT}/current exists and is not a symlink; refusing to replace it"
fi
sudo ln -sfn "${install_dir}" "${INSTALL_ROOT}/current"

if [[ "${INSTALL_SYMLINKS}" == "1" ]]; then
  for link in /usr/local/bin/cloud-hypervisor /usr/local/bin/ch-remote; do
    if [[ -e "${link}" && ! -L "${link}" ]]; then
      hotplug_die "${link} exists and is not a symlink; set INSTALL_SYMLINKS=0 or move it manually"
    fi
  done
  hotplug_note "linking /usr/local/bin/cloud-hypervisor and /usr/local/bin/ch-remote"
  sudo ln -sfn "${INSTALL_ROOT}/current/bin/cloud-hypervisor" /usr/local/bin/cloud-hypervisor
  sudo ln -sfn "${INSTALL_ROOT}/current/bin/ch-remote" /usr/local/bin/ch-remote
fi

if [[ "${SETCAP_NET_ADMIN}" == "1" ]] && command -v setcap >/dev/null 2>&1; then
  hotplug_note "setting cap_net_admin on ${install_dir}/bin/cloud-hypervisor"
  sudo setcap cap_net_admin+ep "${install_dir}/bin/cloud-hypervisor" || \
    hotplug_note "setcap failed; direct hotplug benchmark still works without networking"
fi

"${install_dir}/bin/cloud-hypervisor" --version
"${install_dir}/bin/ch-remote" --version
hotplug_note "installed Cloud Hypervisor ${tag}"
hotplug_note "benchmark default path: CH_BIN=${INSTALL_ROOT}/current/bin/cloud-hypervisor"
