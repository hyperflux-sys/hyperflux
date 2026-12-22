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

# Build all HyperFlux components: host-side Rust crates and kFlux.
build: build-host build-kflux

# Build all host-side Rust workspace crates in release mode.
build-host:
  cd {{ workspace_dir }} && cargo build --workspace --release

# Build all host-side workspace crates in debug mode.
build-debug:
  cd {{ workspace_dir }} && cargo build

# Backwards-compatible alias for the host-side Rust workspace build.
build-workspace: build-host

# Build only the shared protocol/types crate.
build-common:
  cd {{ workspace_dir }} && cargo build -p hyperflux-common

# Build only the VMM library and its binaries.
build-vmm:
  cd {{ workspace_dir }} && cargo build -p hyperflux-vmm

# Build only the Fluxion daemon.
build-fluxion:
  cd {{ workspace_dir }} && cargo build -p fluxion

# Build Fluxion release binary with the optional repo-local DPDK AF_PACKET backend.
build-fluxion-dpdk:
  #!/usr/bin/env bash
  set -euo pipefail
  if ! {{ workspace_dir }}/scripts/build-dpdk.sh --check >/dev/null 2>&1; then
    {{ workspace_dir }}/scripts/build-dpdk.sh --build
  fi
  DPDK_PKG_CONFIG_PATH="$({{ workspace_dir }}/scripts/build-dpdk.sh --print-pkg-config-path)"
  cd {{ workspace_dir }}
  PKG_CONFIG_PATH="${DPDK_PKG_CONFIG_PATH}" cargo build -p fluxion --release --features dpdk-net

# Build Fluxion release binary with the repo-local DPDK mlx5 PCI PMD enabled.
build-fluxion-dpdk-mlx5:
  #!/usr/bin/env bash
  set -euo pipefail
  if ! {{ workspace_dir }}/scripts/build-dpdk.sh --check --drivers all >/dev/null 2>&1; then
    {{ workspace_dir }}/scripts/build-dpdk.sh --build --drivers all
  fi
  DPDK_PKG_CONFIG_PATH="$({{ workspace_dir }}/scripts/build-dpdk.sh --print-pkg-config-path --drivers all)"
  cd {{ workspace_dir }}
  PKG_CONFIG_PATH="${DPDK_PKG_CONFIG_PATH}" cargo build -p fluxion --release --features dpdk-net

# Verify the repo-local DPDK build used by Fluxion's optional dpdk-net feature.
dpdk-check:
  {{ workspace_dir }}/scripts/build-dpdk.sh --check

# Build the repo-local DPDK submodule for Packet AF_PACKET live runs.
dpdk-build:
  {{ workspace_dir }}/scripts/build-dpdk.sh --build

# Build the repo-local DPDK submodule with the Mellanox/NVIDIA mlx5 PCI PMD.
dpdk-build-mlx5:
  {{ workspace_dir }}/scripts/build-dpdk.sh --build --drivers all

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

# Build only kFlux (production); clean stale artifacts after kernel changes.
build-kflux:
  #!/usr/bin/env bash
  set -euo pipefail
  cd {{ kflux_dir }}
  target_dir="${KDIR:-/lib/modules/$(uname -r)/build}"
  target_release="$(<"${target_dir}/include/config/kernel.release")"
  if [[ -f kflux.ko ]]; then
    module_release="$(modinfo -F vermagic kflux.ko 2>/dev/null | awk '{print $1}' || true)"
    if [[ "${module_release}" != "${target_release}" ]]; then
      echo "[build-kflux] kernel changed: ${module_release:-unknown} -> ${target_release}; cleaning"
      make clean
    fi
  fi
  make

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
  # Grant the current user's group rw access to /dev/kflux.
  # Use the numeric GID: passing the name lets chgrp resolve it again, and a
  # local group sharing the name of a directory account's group wins that
  # second lookup, leaving the device owned by a group the user is not in.
  sudo -n chgrp "$(id -g)" /dev/kflux
  sudo -n chmod 660 /dev/kflux
  echo "[kflux-setup] /dev/kflux ready (TEST_MODE)"

# Unload the kFlux module if it is currently loaded.
kflux-teardown:
  #!/usr/bin/env bash
  set -euo pipefail
  if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    echo "[kflux-teardown] unloading kflux..."
    for attempt in {1..20}; do
      if sudo -n rmmod kflux 2>/tmp/kflux-rmmod.err; then
        rm -f /tmp/kflux-rmmod.err
        break
      fi
      if [[ "${attempt}" -eq 20 ]]; then
        cat /tmp/kflux-rmmod.err >&2 || true
        rm -f /tmp/kflux-rmmod.err
        exit 1
      fi
      sleep 0.1
    done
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
test-all: test-fluxos-unit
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

# Run one-VM and multi-VM Packet validation over a physical mlx5 DPDK PCI PMD.
test-packet-mlx5-live:
  {{ workspace_dir }}/scripts/run-packet-mlx5-live.sh

# Check physical mlx5 Packet validation prerequisites without mutating host state.
test-packet-mlx5-live-preflight:
  {{ workspace_dir }}/scripts/run-packet-mlx5-live.sh --preflight-only

# Run the narrower one-VM physical mlx5 DPDK PCI smoke test.
test-packet-mlx5-smoke:
  HF_PACKET_PCI_TEST_FILTER=packet_pci_guest_host_live {{ workspace_dir }}/scripts/run-packet-mlx5-live.sh

# Run a short non-root Packet networking benchmark over same-host Packet.
bench-packet-smoke:
  {{ repo_root }}/eval/run.sh packet-net smoke host-packet -- cargo run --manifest-path eval/packet-net/Cargo.toml -- --mode all --smoke

# Run repeated short non-root Packet networking benchmarks and aggregate variance.
bench-packet-repeat repeat="3":
  {{ repo_root }}/eval/run.sh packet-net smoke-repeat host-packet -- cargo run --manifest-path eval/packet-net/Cargo.toml -- --mode all --smoke --repeat {{ repeat }}

# Run the Cloud Hypervisor CPU-hotplug benchmark.
bench-core-realloc-cloud-hypervisor:
  {{ repo_root }}/bench/core-realloc/cloud-hypervisor-hotplug.sh

# Run the Kata CPU-hotplug benchmark (KATA_BACKEND=qemu|clh|dragonball...).
bench-core-realloc-kata:
  {{ repo_root }}/bench/core-realloc/kata-hotplug.sh

# Run HyperFlux vCPU schedule/deschedule core-allocation benchmark.
bench-core-realloc-hyperflux:
  {{ repo_root }}/bench/core-realloc/hyperflux-core-alloc.sh

# Measure cross-VM transfer through fresh recipient application progress.
bench-core-transfer-hyperflux:
  {{ repo_root }}/bench/core-realloc/hyperflux-cross-vm.sh

# Check workload selection, socket replay, and core-reallocation summaries without KVM.
test-core-realloc-harness:
  python3 -m unittest discover -s {{ repo_root }}/bench/core-realloc/tests -v
  bash -n {{ repo_root }}/bench/core-realloc/hyperflux-core-alloc.sh {{ repo_root }}/bench/core-realloc/hyperflux-cross-vm.sh

# Install Cloud Hypervisor release binaries under /opt for hotplug benchmarks.
install-cloud-hypervisor:
  {{ repo_root }}/bench/core-realloc/install-cloud-hypervisor.sh

# Install Kata Containers static release under /opt with per-backend shim wrappers.
install-kata:
  {{ repo_root }}/bench/core-realloc/install-kata.sh

# Install Kata runtime-rs under /opt/kata-rs for Dragonball/QEMU/CLH ablations.
install-kata-rs:
  INSTALL_KATA_GO=0 INSTALL_KATA_RS=1 {{ repo_root }}/bench/core-realloc/install-kata.sh

# Install or refresh the full Kata backend-ablation surface.
install-kata-full-ablation:
  KATA_FULL_ABLATION=1 {{ repo_root }}/bench/core-realloc/install-kata.sh

# Run the full non-root Packet networking benchmark over same-host Packet.
bench-packet:
  {{ repo_root }}/eval/run.sh packet-net full host-packet -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode all

# Run repeated throughput-focused same-host Packet benchmarks with RTT disabled.
bench-packet-throughput-repeat repeat="3" bulk="8388608":
  {{ repo_root }}/eval/run.sh packet-net throughput-repeat packet-same-host -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode packet-same-host --repeat {{ repeat }} --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run repeated same-host Packet throughput with guest-side progress profiling enabled.
bench-packet-profile-repeat repeat="5" bulk="67108864":
  {{ repo_root }}/eval/run.sh packet-net profile-repeat packet-same-host -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode packet-same-host --repeat {{ repeat }} --profile --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run repeated multi-vCPU, multi-flow same-host Packet throughput with profiling enabled.
bench-packet-multiflow-profile-repeat repeat="3" bulk="67108864" vcpus="4" connections="4":
  {{ repo_root }}/eval/run.sh packet-net multiflow-profile-repeat packet-same-host -- cargo run --release --manifest-path eval/packet-net/Cargo.toml -- --mode packet-same-host --repeat {{ repeat }} --profile --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 131071 --throughput-payload-mode pattern --packet-vcpus {{ vcpus }} --packet-guaranteed-vcpus {{ vcpus }} --packet-spinning-vcpus {{ vcpus }} --packet-priority latency-critical --multi-flow-connections {{ connections }} --skip-zero-core

# Run a bounded multi-vCPU, multi-flow Packet matrix and fail on unstable/unsafe results.
bench-packet-multiflow-matrix repeat="3" bulk="67108864" cases="1x1,2x2,4x4":
  {{ repo_root }}/eval/run.sh packet-net multiflow-matrix packet-same-host -- python3 {{ repo_root }}/eval/packet-net/scripts/run-multiflow-matrix.py --no-profile --repeat {{ repeat }} --bulk-bytes {{ bulk }} --cases {{ cases }}

# Fast multi-flow Packet matrix for regression checks.
test-packet-multiflow-matrix cases="2x2,4x4":
  {{ repo_root }}/eval/run.sh packet-net multiflow-matrix-smoke packet-same-host -- python3 {{ repo_root }}/eval/packet-net/scripts/run-multiflow-matrix.py --no-profile --repeat 2 --bulk-bytes 8388608 --cases {{ cases }} --max-cv 0.50 --min-throughput-mibps 250 --skip-scale-check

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

# Run a privileged Packet networking benchmark against a physical mlx5 DPDK PCI PMD.
bench-packet-mlx5-live:
  {{ repo_root }}/eval/run.sh packet-net live mlx5-pci -- {{ workspace_dir }}/scripts/run-packet-mlx5-bench-live.sh

# Check physical mlx5 Packet benchmark prerequisites without mutating host state.
bench-packet-mlx5-live-preflight:
  {{ workspace_dir }}/scripts/run-packet-mlx5-bench-live.sh --preflight-only

# Run repeated mlx5 PCI throughput with guest-side progress profiling enabled.
bench-packet-mlx5-live-profile-repeat repeat="5" bulk="67108864":
  {{ repo_root }}/eval/run.sh packet-net live-profile-repeat mlx5-pci -- env HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-mlx5-bench-live.sh --repeat {{ repeat }} --profile --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384

# Run and validate repeated physical mlx5 PCI throughput against Packet/DPDK guardrails.
bench-packet-mlx5-live-profile-gate repeat="3" bulk="67108864":
  #!/usr/bin/env bash
  set -euo pipefail
  {{ repo_root }}/eval/run.sh packet-net live-profile-gate mlx5-pci -- bash -lc 'set -euo pipefail; env -u PKG_CONFIG_PATH RUST_LOG=error HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-mlx5-bench-live.sh --repeat {{ repeat }} --profile --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384; python3 {{ repo_root }}/eval/packet-net/scripts/check-packet-summary.py "${EVAL_RUN_DIR}/repeat-summary.json" --mode packet-dpdk-pci --require-bottleneck-verdict --require-normal-mtu --allow-classification network-limited --max-tx-full-p50 64 --max-tx-full-max 128 --min-throughput-mibps 150'

# Fast physical mlx5 PCI Packet regression gate. Still privileged and KVM-backed.
test-packet-mlx5-live-gate repeat="2" bulk="8388608":
  #!/usr/bin/env bash
  set -euo pipefail
  {{ repo_root }}/eval/run.sh packet-net live-gate-smoke mlx5-pci -- bash -lc 'set -euo pipefail; env -u PKG_CONFIG_PATH RUST_LOG=error HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-mlx5-bench-live.sh --repeat {{ repeat }} --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384; python3 {{ repo_root }}/eval/packet-net/scripts/check-packet-summary.py "${EVAL_RUN_DIR}/repeat-summary.json" --mode packet-dpdk-pci --require-bottleneck-verdict --require-normal-mtu --forbid-classification host-limited --min-throughput-mibps 125'

# Run and validate repeated AF_PACKET throughput against hard Packet guardrails.
bench-packet-live-profile-gate repeat="3" bulk="67108864":
  #!/usr/bin/env bash
  set -euo pipefail
  {{ repo_root }}/eval/run.sh packet-net live-profile-gate af-packet -- bash -lc 'set -euo pipefail; env -u PKG_CONFIG_PATH RUST_LOG=error HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh --repeat {{ repeat }} --profile --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384; python3 {{ repo_root }}/eval/packet-net/scripts/check-packet-summary.py "${EVAL_RUN_DIR}/repeat-summary.json" --mode packet-af-packet --require-bottleneck-verdict --require-normal-mtu --allow-classification network-limited --max-tx-full-p50 64 --max-tx-full-max 128 --min-throughput-mibps 150'

# Fast AF_PACKET live regression gate. Still privileged and KVM-backed.
test-packet-live-gate repeat="2" bulk="8388608":
  #!/usr/bin/env bash
  set -euo pipefail
  {{ repo_root }}/eval/run.sh packet-net live-gate-smoke af-packet -- bash -lc 'set -euo pipefail; env -u PKG_CONFIG_PATH RUST_LOG=error HF_PACKET_BENCH_SMOKE=0 {{ workspace_dir }}/scripts/run-packet-net-bench-live.sh --repeat {{ repeat }} --split-throughput --rtt-warmup 0 --rtt-iters 0 --payloads 8 --bulk-bytes {{ bulk }} --chunk-size 16384; python3 {{ repo_root }}/eval/packet-net/scripts/check-packet-summary.py "${EVAL_RUN_DIR}/repeat-summary.json" --mode packet-af-packet --require-bottleneck-verdict --require-normal-mtu --forbid-classification host-limited --min-throughput-mibps 125'

# Run the workload-facing Pattern-C colocation scenario over Packet AF_PACKET.
run-colocation-pattern-c:
  {{ repo_root }}/eval/run.sh colocation pattern-c af-packet -- env COLOCATION_TIMEOUT_SECONDS=180 {{ repo_root }}/scripts/run-colocation-scenario.sh pattern-c

# Run Pattern A through the external Packet AF_PACKET colocation path and
# validate hard Packet networking guardrails. The colocation verdict is diagnostic
# evidence here; use `run-colocation short` for the strict colocation gate.
run-colocation-pattern-a-packet-gate:
  #!/usr/bin/env bash
  set -euo pipefail
  {{ repo_root }}/eval/run.sh colocation pattern-a af-packet -- bash -lc 'set -euo pipefail; scenario_status=0; env -u PKG_CONFIG_PATH RUST_LOG=error COLOCATION_RUN_MATRIX=affinity:a COLOCATION_TIMEOUT_SECONDS=180 {{ repo_root }}/scripts/run-colocation-scenario.sh short || scenario_status=$?; python3 {{ repo_root }}/eval/scenarios/scripts/check-colocation-packet-gate.py "${EVAL_RUN_DIR}/summary.json"; if [[ "$scenario_status" -ne 0 ]]; then echo "[colocation-packet-gate] scenario exited $scenario_status; the colocation verdict is diagnostic for this Packet gate"; fi'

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

# Run FluxOS's own unit tests on the host. `cargo test` skips them: the crate sets `test = false`.
test-fluxos-unit:
  cd {{ workspace_dir }} && cargo test --manifest-path hyperflux-fluxos/Cargo.toml --target x86_64-unknown-linux-gnu --lib -- --test-threads=1

# Run FluxOS's unit tests, then the FluxOS and guest-app suites owned by hyperflux-vmm.
test-fluxos: test-fluxos-unit
  cd {{ workspace_dir }} && cargo test -p hyperflux-vmm --test fluxos_api --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_tcache -- --test-threads=1

# Build/load kFlux TEST_MODE, run FluxOS-backed suites, then unload. Self-contained.
test-fluxos-live:
  #!/usr/bin/env bash
  set -euo pipefail
  trap 'just kflux-teardown' EXIT
  just kflux-setup
  cd {{ workspace_dir }} && HF_KFLUX_INTEGRATION=1 cargo test -p hyperflux-vmm --test fluxos_api --test fluxos_boot --test fluxos_control_plane --test fluxos_core_reallocation --test fluxos_guest_apps --test fluxos_heap --test fluxos_tcache -- --test-threads=1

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

# Colocation short-variant smoke regression through the live Packet path.
#
# Packet is the default workload network now, so this recipe must not invoke
# colocation-runner directly in-process. The scenario script starts Fluxion with
# AF_PACKET, passes --fluxion-socket, builds the required guest ELFs, and runs
# the same external-daemon path used by workload Packet evaluations.
test-colocation-short:
  COLOCATION_RUN_MATRIX=affinity:a {{ repo_root }}/scripts/run-colocation-scenario.sh short

# ---------- Colocation External-Daemon Scenarios ----------

# Colocation scenario runner against a real fluxion + kflux stack.
# Uses Packet networking over AF_PACKET for workload VMs.
#
# Wraps `scripts/run-colocation-scenario.sh`. Default variant is `short`
# (4 × 30 s ≈ 4 min). Use `just run-colocation full` for the
# full 4 × 120 s gate (~12 min). The script:
#   1. ensures kflux is loaded when a kflux run is selected,
#   2. starts a private `fluxion` daemon on a per-run socket,
#   3. invokes colocation-runner --fluxion-socket for each selected run,
#   4. evaluates verdict via `colocation-evaluate`,
#   5. tears down only what it started (preserves pre-existing
#      kflux/fluxion state).
run-colocation variant="short":
  {{ repo_root }}/scripts/run-colocation-scenario.sh {{ variant }}
