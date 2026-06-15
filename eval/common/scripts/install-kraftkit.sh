#!/usr/bin/env bash
set -euo pipefail

KRAFTKIT_VERSION="${KRAFTKIT_VERSION:-0.12.13}"

case "$(uname -s)" in
  Linux) os="linux" ;;
  *) echo "unsupported OS: $(uname -s)" >&2; exit 1 ;;
esac

case "$(uname -m)" in
  x86_64|amd64) arch="amd64" ;;
  aarch64|arm64) arch="arm64" ;;
  *) echo "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
common_root="$(cd -- "$script_dir/.." && pwd)"
install_root="${KRAFTKIT_INSTALL_ROOT:-$common_root/tools/kraftkit}"
version_dir="$install_root/$KRAFTKIT_VERSION"
bin_dir="$version_dir/bin"
tmp_dir="$version_dir/.tmp"

asset="kraft_${KRAFTKIT_VERSION}_${os}_${arch}.tar.gz"
base_url="https://github.com/unikraft/kraftkit/releases/download/v${KRAFTKIT_VERSION}"
archive_url="$base_url/$asset"
checksums_url="$base_url/kraftkit_${KRAFTKIT_VERSION}_checksums.txt"

mkdir -p "$bin_dir" "$tmp_dir" "$install_root/bin"

archive="$tmp_dir/$asset"
checksums="$tmp_dir/checksums.txt"

curl -fL --retry 3 --retry-delay 2 -o "$archive" "$archive_url"
curl -fL --retry 3 --retry-delay 2 -o "$checksums" "$checksums_url"

(
  cd "$tmp_dir"
  grep -F "  $asset" checksums.txt | sha256sum -c -
)

tar -xzf "$archive" -C "$bin_dir"
chmod +x "$bin_dir/kraft"
ln -sfn "../$KRAFTKIT_VERSION/bin/kraft" "$install_root/bin/kraft"

"$install_root/bin/kraft" version
printf 'kraft=%s\n' "$install_root/bin/kraft"
