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

# Verify the repo-local DPDK build used by Fluxion's optional dpdk-net feature.
dpdk-check:
  {{ workspace_dir }}/scripts/build-dpdk.sh --check

# Build the repo-local DPDK submodule for Packet AF_PACKET live runs.
dpdk-build:
  {{ workspace_dir }}/scripts/build-dpdk.sh --build

# Remove generated repo-local DPDK build artifacts.
dpdk-clean:
  {{ workspace_dir }}/scripts/build-dpdk.sh --clean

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

# Backwards-compatible alias for the default lazy-mem test surface.
test-all-lazy-mem:
  @just test-all

# Run every workspace test with eager allocation (`lazy-mem` disabled).
test-all-eager:
  cd {{ workspace_dir }} && cargo test --workspace --all-targets --no-default-features --features fluxion/testing -- --test-threads=1

# Build/load kFlux TEST_MODE, run the full test surface, then unload. Self-contained.
test-all-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing -- --test-threads=1
  just test-colocation-short

# Backwards-compatible alias for the default lazy-mem live surface.
test-all-lazy-mem-live:
  @just test-all-live

# Build/load kFlux TEST_MODE, run the eager test surface, then unload.
test-all-eager-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --no-default-features --features fluxion/testing -- --test-threads=1

# Run tests for the shared protocol/types crate.
test-common:
  cd {{ workspace_dir }} && cargo test -p hyperflux-common --all-targets -- --test-threads=1

# Run the full Fluxion test surface (no kFlux required).
test-fluxion:
  cd {{ workspace_dir }} && cargo test -p fluxion --all-targets --features fluxion/testing -- --test-threads=1

# Backwards-compatible alias for the default lazy-mem Fluxion surface.
test-fluxion-lazy-mem:
  @just test-fluxion

# Run the full Fluxion test surface with eager allocation.
test-fluxion-eager:
  cd {{ workspace_dir }} && cargo test -p fluxion --all-targets --no-default-features --features fluxion/testing -- --test-threads=1

# Build/load kFlux TEST_MODE, run full Fluxion suite, then unload. Self-contained.
test-fluxion-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --all-targets --features fluxion/testing -- --test-threads=1

# Backwards-compatible alias for the default lazy-mem Fluxion live surface.
test-fluxion-lazy-mem-live:
  @just test-fluxion-live

# Run the privileged Packet AF_PACKET live validation helper.
test-packet-live:
  {{ workspace_dir }}/scripts/run-packet-af-packet-live.sh

# Run a short non-root Packet networking benchmark over HostSocket + same-host Packet.
bench-packet-smoke:
  {{ repo_root }}/eval/run.sh packet-net smoke host-packet -- cargo run --manifest-path eval/packet-net/Cargo.toml -- --mode all --smoke

# Run repeated short non-root Packet networking benchmarks and aggregate variance.
bench-packet-repeat repeat="3":
  {{ repo_root }}/eval/run.sh packet-net smoke-repeat host-packet -- cargo run --manifest-path eval/packet-net/Cargo.toml -- --mode all --smoke --repeat {{ repeat }}

# Run the full non-root Packet networking benchmark over HostSocket + same-host Packet.
bench-packet:
  {{ repo_root }}/eval/run.sh packet-net full host-packet -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode all

# Run repeated throughput-focused same-host Packet benchmarks with RTT disabled.
bench-packet-throughput-repeat repeat="3" bulk="8388608":
  {{ repo_root }}/eval/run.sh packet-net throughput-repeat packet-same-host -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode packet-same-host --repeat {{ repeat }} --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run repeated same-host Packet throughput with guest-side progress profiling enabled.
bench-packet-profile-repeat repeat="5" bulk="67108864":
  {{ repo_root }}/eval/run.sh packet-net profile-repeat packet-same-host -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode packet-same-host --repeat {{ repeat }} --profile --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run a privileged Packet networking benchmark against DPDK AF_PACKET.
bench-packet-live:
  {{ repo_root }}/eval/run.sh packet-net live af-packet -- {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh

# Run repeated privileged Packet networking benchmarks against DPDK AF_PACKET.
bench-packet-live-repeat repeat="3":
  {{ repo_root }}/eval/run.sh packet-net live-repeat af-packet -- {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh --repeat {{ repeat }}

# Run repeated throughput-focused AF_PACKET benchmarks with RTT disabled.
bench-packet-live-throughput-repeat repeat="3" bulk="8388608":
  {{ repo_root }}/eval/run.sh packet-net live-throughput-repeat af-packet -- env HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh --repeat {{ repeat }} --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run repeated AF_PACKET throughput with guest-side progress profiling enabled.
bench-packet-live-profile-repeat repeat="5" bulk="67108864":
  {{ repo_root }}/eval/run.sh packet-net live-profile-repeat af-packet -- env HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh --repeat {{ repeat }} --profile --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run the workload-facing Packet networking gate over AF_PACKET.
gate-packet-workload:
  {{ repo_root }}/eval/run.sh packet-net-workload gate af-packet -- {{ workspace_dir }}/scripts/run-packet-net-workload-gate.sh

# Build/load kFlux TEST_MODE, run Fluxion suite with eager allocation, then unload.
test-fluxion-eager-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --all-targets --no-default-features --features fluxion/testing -- --test-threads=1

# Run the full hyperflux-vmm test surface.
test-vmm:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --all-targets -- --test-threads=1

# Backwards-compatible alias for the default lazy-mem hyperflux-vmm surface.
test-vmm-lazy-mem:
  @just test-vmm

# Run the full hyperflux-vmm test surface with eager allocation.
test-vmm-eager:
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --all-targets --no-default-features -- --test-threads=1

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

# Run the complete test matrix: default lazy-mem, then eager. Covers both code paths.
test-full-matrix:
  #!/usr/bin/env bash
  set -euo pipefail
  echo "=== [1/2] default lazy-mem ==="
  just test-all
  echo ""
  echo "=== [2/2] eager (--no-default-features) ==="
  just test-all-eager

# Run the complete test matrix with kFlux live: default lazy-mem, then eager.
test-full-matrix-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  echo "=== [1/2] default lazy-mem + kFlux ==="
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --features fluxion/testing -- --test-threads=1
  echo ""
  echo "=== [2/2] eager (--no-default-features) + kFlux ==="
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test --workspace --all-targets --no-default-features --features fluxion/testing -- --test-threads=1

# ---------- Colocation Short-Variant Smoke Regression ----------

# Colocation short-variant smoke regression (30 s scenario, pattern A, affinity).
#
# Build-cascade prerequisite: Step 1 runs `cargo test --no-run` for hyperflux-vmm,
# which triggers hyperflux-vmm/build.rs to cascade-compile the guest ELFs (LC
# microservice, adversarial, TPC-H).  This MUST precede colocation-runner because
# the runner boots real VMs that load those ELFs.  Requires kFlux to be loaded
# (satisfied automatically when called from `just test-all-live`; for standalone
# use run `just kflux-setup` first).
#
# Evaluator note: colocation-evaluate is invoked in single-snapshot (not --aggregate) mode.
# In single-snapshot mode, zero harvest events produces a vacuous pass (exit 0) —
# all four G sub-guarantees are vacuously true when no harvest events fired.  The
# short variant is a pipeline smoke test; the gate is that colocation-runner completes
# and writes a snapshot containing both lc_a and q1 telemetry, NOT that the
# harvest policy triggered within the 30 s window.
test-colocation-short:
  #!/usr/bin/env bash
  set -euo pipefail
  # Step 1: pre-build guest ELFs via hyperflux-vmm build.rs cascade.
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --no-run --tests
  # Step 2: build TPC-H guest ELFs from their crate dir so .cargo/config.toml
  # supplies the bare-metal linker script.
  cd {{ guest_apps_dir }}/tpch_q1 && cargo build --bin tpch_q1_continuous --bin tpch_q1_continuous_query --target x86_64-unknown-none --release
  # Step 3: build scenario release binaries.
  cd {{ repo_root }} && cargo build --manifest-path eval/scenarios/Cargo.toml --release
  # Step 4: run the short-variant colocation scenario (30 s, pattern A, affinity).
  cd {{ repo_root }}
  TPCH_DATASET_DIR=eval/tpch/dataset/sf-0.01 timeout 120 \
    ./eval/scenarios/target/release/colocation-runner \
      --config eval/scenarios/colocation-canonical-short.json \
      --actuation affinity --lc-pattern a
  # Step 5: locate most-recent snapshot.
  # Single-snapshot mode: N_harvest == 0 is a vacuous pass — see evaluator note above.
  SNAPSHOT=""
  while IFS= read -r candidate; do
    [[ "$candidate" =~ /[0-9]{8}T[0-9]{6}Z$ ]] || continue
    if [[ -z "$SNAPSHOT" || "$candidate" -nt "$SNAPSHOT" ]]; then
      SNAPSHOT="$candidate"
    fi
  done < <(find results/colocation-canonical-short -mindepth 2 -maxdepth 2 -type d 2>/dev/null)
  if [[ -z "$SNAPSHOT" ]]; then
    echo "[test-colocation-short] ERROR: no snapshot found under results/colocation-canonical-short/" >&2
    exit 1
  fi
  # Step 6: offline-derive donor_throughput + recovery_point.
  # Must precede colocation-evaluate — the evaluator prefers derived/harvest-enriched.jsonl
  # when present. Harmless on zero-harvest snapshots (no-op with exit 0).
  ./eval/scenarios/target/release/snapshot-derive "$SNAPSHOT"
  # Step 7: evaluate the (now enriched) snapshot.
  ./eval/scenarios/target/release/colocation-evaluate "$SNAPSHOT"

# ---------- Colocation Full External-Daemon Gate ----------

# Four-run colocation gate against a real fluxion + kflux stack.
# Defaults to Packet networking over AF_PACKET for workload VMs; set
# COLOCATION_NET_MODE=host-socket for the legacy proxy path.
#
# Wraps `scripts/run-colocation-gate.sh`. Default variant is `short`
# (4 × 30 s ≈ 4 min). Use `just gate-colocation full` for the
# full 4 × 120 s gate (~12 min). The script:
#   1. ensures kflux is loaded (sudo only if not already loaded),
#   2. starts a private `fluxion` daemon on a per-run socket,
#   3. invokes colocation-runner --fluxion-socket for each of
#      {affinity, kflux} × {a, b},
#   4. aggregates verdict via `colocation-evaluate --aggregate`,
#   5. tears down only what it started (preserves pre-existing
#      kflux/fluxion state).
gate-colocation variant="short":
  {{ repo_root }}/scripts/run-colocation-gate.sh {{ variant }}

# Run the colocation gate through the legacy HostSocket proxy for explicit ablations.
gate-colocation-host-socket variant="short":
  COLOCATION_NET_MODE=host-socket {{ repo_root }}/scripts/run-colocation-gate.sh {{ variant }}
