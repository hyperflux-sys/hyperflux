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

# Build the kFlux kernel module.
build-kflux:
  cd {{ kflux_dir }} && make

# Backwards-compatible alias for the kFlux module build.
kflux-build:
  @just build-kflux

# Format all host-side workspace crates.
fmt:
  cd {{ workspace_dir }} && cargo fmt --all

# Run the full automated Rust test surface.
test:
  @just test-all

# Run every workspace unit, integration, and doc test.
test-all:
  cd {{ workspace_dir }} && cargo test --workspace --all-targets -- --test-threads=1

# Run the full test surface with live kFlux integration enabled.
test-all-live:
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets -- --test-threads=1

# Run tests for the shared protocol/types crate.
test-common:
  cd {{ workspace_dir }} && cargo test -p hyperflux-common --all-targets -- --test-threads=1

# Run the full Fluxion test surface.
test-fluxion:
  cd {{ workspace_dir }} && cargo test -p fluxion --all-targets -- --test-threads=1

# Run Fluxion tests with live /dev/kflux paths enabled.
test-fluxion-live:
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --all-targets -- --test-threads=1

# Run the full hyperflux-vmm test surface.
test-vmm:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --all-targets -- --test-threads=1

# Run only hyperflux-vmm library/unit tests.
test-vmm-unit:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --lib -- --test-threads=1

# Run hyperflux-vmm integration tests, including FluxOS-backed coverage.
test-vmm-integration:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --tests -- --test-threads=1

# Run the FluxOS and guest-app integration suites owned by hyperflux-vmm.
test-fluxos:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_net -- --test-threads=1

# Run the FluxOS-backed suites with live kFlux integration enabled.
test-fluxos-live:
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p hyperflux-vmm --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_net -- --test-threads=1

# Run hf-ctl unit and CLI tests.
test-hf-ctl:
  cd {{ workspace_dir }} && cargo test -p hf-ctl --all-targets -- --test-threads=1

# Run focused live kFlux tests through Fluxion.
test-kflux-live:
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion live_kflux -- --test-threads=1

# Compile the hyperflux-vmm test surface without running it.
vmm-test-no-run:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --no-run -- --test-threads=1

# Backwards-compatible alias for the full VMM test surface.
vmm-test:
  @just test-vmm
