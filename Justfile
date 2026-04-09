set shell := ["bash", "-euo", "pipefail", "-c"]

repo_root := justfile_directory()
workspace_dir := repo_root + "/hyperflux"
fluxos_dir := workspace_dir + "/hyperflux-fluxos"
guest_apps_dir := workspace_dir + "/hyperflux-guest-apps"
kflux_dir := workspace_dir + "/kflux"
bootstrap_script := workspace_dir + "/scripts/setup-dev-env.sh"

default:
  @just --list

# Check host prerequisites without changing the machine.
bootstrap-check:
  {{ bootstrap_script }} --check

# Install host prerequisites and the guest Rust target.
bootstrap-install:
  {{ bootstrap_script }} --install

# Check prerequisites and verify the baseline build.
bootstrap-verify:
  {{ bootstrap_script }} --check --verify-build

# Install prerequisites and verify the baseline build.
bootstrap-install-verify:
  {{ bootstrap_script }} --install --verify-build

# Build all host-side workspace crates in release mode.
build:
  @just build-workspace

# Build all host-side workspace crates in debug mode.
build-debug:
  cd {{ workspace_dir }} && cargo build

# Build every Rust workspace member in release mode.
build-workspace:
  cd {{ workspace_dir }} && cargo build --workspace --release

# Build only the shared protocol/types crate.
build-common:
  cd {{ workspace_dir }} && cargo build -p hyperflux-common

# Build only the VMM library and its binaries.
build-vmm:
  cd {{ workspace_dir }} && cargo build -p hyperflux-vmm

# Build only the Fluxion daemon.
build-fluxion:
  cd {{ workspace_dir }} && cargo build -p fluxion

# Build only the hf-ctl CLI.
build-hf-ctl:
  cd {{ workspace_dir }} && cargo build -p hf-ctl

# Build FluxOS for the guest target.
build-fluxos:
  cd {{ fluxos_dir }} && cargo build --target x86_64-unknown-none

# Build guest application examples for the guest target.
build-guest-apps:
  cd {{ guest_apps_dir }} && cargo build --target x86_64-unknown-none --examples

# Build the kFlux kernel module (production, no TEST_MODE bypass).
build-kflux:
  cd {{ kflux_dir }} && make

# Backwards-compatible alias for the kFlux module build.
kflux-build:
  @just build-kflux

# Build and load kFlux with TEST_MODE=1 so live tests run without root (requires passwordless sudo).
kflux-setup:
  #!/usr/bin/env bash
  set -euo pipefail
  cd {{ kflux_dir }}
  echo "[kflux-setup] cleaning..."
  make clean
  echo "[kflux-setup] building TEST_MODE=1..."
  make TEST_MODE=1
  if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    echo "[kflux-setup] unloading existing module..."
    sudo -n rmmod kflux
    sleep 0.2
  fi
  echo "[kflux-setup] loading kflux.ko..."
  sudo -n insmod kflux.ko
  sleep 0.1
  # Grant the current user's group rw access to /dev/kflux
  sudo -n chgrp "$(id -gn)" /dev/kflux
  sudo -n chmod 660 /dev/kflux
  echo "[kflux-setup] /dev/kflux ready (TEST_MODE)"

# Unload the kFlux module if it is currently loaded.
kflux-teardown:
  #!/usr/bin/env bash
  set -euo pipefail
  if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    echo "[kflux-teardown] unloading kflux..."
    sudo -n rmmod kflux
    echo "[kflux-teardown] done"
  else
    echo "[kflux-teardown] kflux not loaded, nothing to do"
  fi

# Format all host-side workspace crates.
fmt:
  cd {{ workspace_dir }} && cargo fmt --all

# Run the full automated Rust test surface.
test:
  @just test-all

# Run every workspace unit, integration, and doc test.
test-all:
  cd {{ workspace_dir }} && cargo test --workspace --all-targets --features fluxion/testing -- --test-threads=1

# Run every workspace test with lazy-mem enabled.
test-all-lazy-mem:
  cd {{ workspace_dir }} && cargo test --workspace --all-targets --features fluxion/testing,fluxion/lazy-mem -- --test-threads=1

# Build/load kFlux TEST_MODE, run the full test surface, then unload. Self-contained.
test-all-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing -- --test-threads=1

# Build/load kFlux TEST_MODE, run the full test surface with lazy-mem, then unload.
test-all-lazy-mem-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing,fluxion/lazy-mem -- --test-threads=1

# Run tests for the shared protocol/types crate.
test-common:
  cd {{ workspace_dir }} && cargo test -p hyperflux-common --all-targets -- --test-threads=1

# Run the full Fluxion test surface (no kFlux required).
test-fluxion:
  cd {{ workspace_dir }} && cargo test -p fluxion --all-targets --features fluxion/testing -- --test-threads=1

# Run the full Fluxion test surface with lazy-mem enabled.
test-fluxion-lazy-mem:
  cd {{ workspace_dir }} && cargo test -p fluxion --all-targets --features fluxion/testing,fluxion/lazy-mem -- --test-threads=1

# Build/load kFlux TEST_MODE, run full Fluxion suite, then unload. Self-contained.
test-fluxion-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --all-targets --features fluxion/testing -- --test-threads=1

# Build/load kFlux TEST_MODE, run Fluxion suite with lazy-mem, then unload.
test-fluxion-lazy-mem-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --all-targets --features fluxion/testing,fluxion/lazy-mem -- --test-threads=1

# Run the full hyperflux-vmm test surface.
test-vmm:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --all-targets -- --test-threads=1

# Run the full hyperflux-vmm test surface with lazy-mem enabled.
test-vmm-lazy-mem:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --all-targets --features lazy-mem -- --test-threads=1

# Run only hyperflux-vmm library/unit tests.
test-vmm-unit:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --lib -- --test-threads=1

# Run hyperflux-vmm integration tests, including FluxOS-backed coverage.
test-vmm-integration:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --tests -- --test-threads=1

# Run the FluxOS and guest-app integration suites owned by hyperflux-vmm.
test-fluxos:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_net --test fluxos_tcache -- --test-threads=1

# Build/load kFlux TEST_MODE, run FluxOS-backed suites, then unload. Self-contained.
test-fluxos-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p hyperflux-vmm --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_net --test fluxos_tcache -- --test-threads=1

# Run hf-ctl unit and CLI tests.
test-hf-ctl:
  cd {{ workspace_dir }} && cargo test -p hf-ctl --all-targets -- --test-threads=1

# Build/load kFlux TEST_MODE, run focused live kFlux tests, then unload. Self-contained.
test-kflux-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --features fluxion/testing live_kflux -- --test-threads=1

# Compile the hyperflux-vmm test surface without running it.
vmm-test-no-run:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --no-run -- --test-threads=1

# Backwards-compatible alias for the full VMM test surface.
vmm-test:
  @just test-vmm

# ---------- Full Feature Matrix ----------

# Run the complete test matrix: default features, then lazy-mem. Covers all code paths.
test-full-matrix:
  #!/usr/bin/env bash
  set -euo pipefail
  echo "=== [1/2] default features ==="
  just test-all
  echo ""
  echo "=== [2/2] lazy-mem ==="
  just test-all-lazy-mem

# Run the complete test matrix with kFlux live: default, then lazy-mem. Maximum coverage.
test-full-matrix-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  echo "=== [1/2] default features + kFlux ==="
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing -- --test-threads=1
  echo ""
  echo "=== [2/2] lazy-mem + kFlux ==="
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing,fluxion/lazy-mem -- --test-threads=1
