set shell := ["bash", "-euo", "pipefail", "-c"]

# Everything: host and kflux
all: host kflux

# Fluxion, hf-ctl and the example guests
host:
  cargo build --workspace --release

# The kFlux module, for the running kernel
kflux:
  #!/usr/bin/env bash
  set -euo pipefail
  cd kflux
  target_dir="${KDIR:-/lib/modules/$(uname -r)/build}"
  target_release="$(<"${target_dir}/include/config/kernel.release")"
  if [[ -f kflux.ko ]]; then
    module_release="$(modinfo -F vermagic kflux.ko 2>/dev/null | awk '{print $1}' || true)"
    if [[ "${module_release}" != "${target_release}" ]]; then
      echo "[build kflux] kernel changed: ${module_release:-unknown} -> ${target_release}; cleaning"
      make clean
    fi
  fi
  make

# Fluxion with external networking; DRIVERS=all adds NVIDIA mlx5 cards
fluxion-dpdk drivers="":
  #!/usr/bin/env bash
  set -euo pipefail
  dpdk=(scripts/build-dpdk.sh)
  [[ -z "{{ drivers }}" ]] || dpdk+=(--drivers "{{ drivers }}")
  if ! "${dpdk[@]}" --check >/dev/null 2>&1; then
    "${dpdk[@]}" --build
  fi
  pkg_config_path="$("${dpdk[@]}" --print-pkg-config-path)"
  PKG_CONFIG_PATH="${pkg_config_path}" cargo build -p fluxion --release --features dpdk-net

# Only the DPDK libraries that fluxion-dpdk uses
dpdk drivers="":
  scripts/build-dpdk.sh --build {{ if drivers == "" { "" } else { "--drivers " + quote(drivers) } }}
