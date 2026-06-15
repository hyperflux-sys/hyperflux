#!/usr/bin/env bash
set -euo pipefail

backend="${1:-all}"
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
common_root="$(cd -- "$script_dir/.." && pwd)"
repo_root="$(cd -- "$common_root/../.." && pwd)"
app="$common_root/guests/unikraft-hello"

build_one() {
  local kind="$1"
  local config_src out config

  case "$kind" in
    qemu)
      config_src="$app/configs/qemu.config"
      out="$common_root/build/unikraft-hello-qemu"
      config="$common_root/build/unikraft-hello-qemu.config"
      ;;
    firecracker)
      config_src="$app/configs/firecracker.config"
      out="$common_root/build/unikraft-hello-firecracker"
      config="$common_root/build/unikraft-hello-firecracker.config"
      ;;
    *)
      echo "unknown Unikraft backend: $kind" >&2
      exit 1
      ;;
  esac

  mkdir -p "$common_root/build"
  cp "$config_src" "$config"
  make -C "$repo_root/deps/unikraft" A="$app" O="$out" C="$config" olddefconfig
  make -C "$repo_root/deps/unikraft" A="$app" O="$out" C="$config" -j"$(nproc)"
}

case "$backend" in
  all)
    build_one qemu
    build_one firecracker
    ;;
  qemu|kvm)
    build_one qemu
    ;;
  firecracker)
    build_one firecracker
    ;;
  *)
    echo "usage: $0 [all|qemu|kvm|firecracker]" >&2
    exit 1
    ;;
esac
