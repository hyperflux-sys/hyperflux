# ARGS go to `cargo test`: a test name, or for example --no-default-features for
# a build that allocates guest memory at once.

set shell := ["bash", "-euo", "pipefail", "-c"]
set positional-arguments

# Everything that needs only /dev/kvm
all *args: fluxos-unit
  cargo test --workspace --all-targets --features fluxion/testing,hyperflux-vmm/std-guests "$@" -- --test-threads=1

# Types shared by host and guest
common *args:
  cargo test -p hyperflux-common --all-targets "$@" -- --test-threads=1

# The virtual machine monitor, with guests
vmm *args:
  cargo test -p hyperflux-vmm --all-targets "$@" -- --test-threads=1

# The daemon
fluxion *args:
  cargo test -p fluxion --all-targets --features fluxion/testing "$@" -- --test-threads=1

# The guest runtime: its unit tests, then the guests that exercise it
fluxos *args: fluxos-unit
  cargo test -p hyperflux-vmm --features std-guests --test 'fluxos_*' "$@" -- --test-threads=1

# The guest runtime's unit tests, on the host. Plain `cargo test` skips them
fluxos-unit:
  cargo test --manifest-path hyperflux-fluxos/Cargo.toml --target x86_64-unknown-linux-gnu --lib -- --test-threads=1

# The command-line client
hf-ctl *args:
  cargo test -p hf-ctl --all-targets "$@" -- --test-threads=1

# The same with kFlux loaded (needs sudo): `just test live`, `just test live fluxion`
live *args:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux unload' EXIT
  just kflux load
  HF_KFLUX_INTEGRATION=1 just test "$@"
  if [[ "${1:-all}" == all ]]; then
    # Real programs, with a Fluxion of their own and networking through AF_PACKET.
    COLOCATION_RUN_MATRIX=affinity:a ../scripts/run-colocation-scenario.sh short
  fi

# Networking through DPDK AF_PACKET (needs sudo)
af-packet:
  scripts/run-packet-af-packet-live.sh

# Networking through an NVIDIA mlx5 card (needs sudo)
mlx5 *args:
  scripts/run-packet-mlx5-live.sh "$@"
