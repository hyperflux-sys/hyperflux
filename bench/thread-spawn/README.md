# Thread-Spawn Latency Benchmarks

This directory is the canonical home for every thread-spawn latency benchmark:

- `run.sh`: pthread, Go, and Tokio comparators across host, Docker, QEMU/KVM,
  and Firecracker.
- `hyperflux/run.sh`: HyperFlux FluxOS uThread spawn latency inside a
  single-vCPU guest.

Both surfaces measure the same lifecycle metrics:

- `spawn_call`
- `spawn_to_entry`
- `spawn_join_roundtrip`

Comparator results are nanoseconds and write `UNIT=ns`.

## Quick Start

```bash
cd /path/to/hyperflux

# Native/runtime comparators: pthread, Go, Tokio
SAMPLES=1000 WARMUP=30 \
  bench/thread-spawn/run.sh --environment host --runtime all

# HyperFlux uThread spawn
bench/thread-spawn/hyperflux/run.sh
```

## Native Comparator Suite

`bench/thread-spawn/run.sh` runs native/runtime comparators. It builds the
selected workloads from `workloads/`, pins the process or VM to `BENCH_CPU`,
and writes nanosecond results.

### Environments

- `host`: runs the optimized binaries directly under `taskset -c BENCH_CPU`.
- `docker`: runs the same benchmark bundle in an Ubuntu container with
  `docker run --cpuset-cpus`.
- `qemu`: boots a one-vCPU QEMU/KVM guest pinned to `BENCH_CPU`.
- `firecracker`: boots a one-vCPU Firecracker microVM pinned to `BENCH_CPU`.

QEMU and Firecracker use a shared minimal ext4 rootfs by default. The guest init
reads benchmark settings from the kernel command line, runs the benchmark,
emits a base64 tar result payload on serial, and powers off. VM boot time is
recorded in metadata but is not part of the spawn metrics. Set
`THREAD_SPAWN_VM_BOOT_MODE=initrd` to use the same guest tree as an initramfs
instead of an ext4 rootfs.

The Firecracker runner treats the serial result marker as the benchmark
completion boundary and terminates the Firecracker process after the payload is
available. This avoids charging guest-halt behavior or Firecracker process
shutdown latency to the per-runtime suite wall time.

### Commands

```bash
bench/thread-spawn/run.sh \
  --environment host \
  --runtime all \
  --samples 1000 \
  --warmup 30 \
  --bench-cpu 2
```

Supported values:

- `--environment host|docker|qemu|firecracker|all`
- `--runtime pthread|go|tokio|all`

Useful environment variables:

- `SAMPLES`, `WARMUP`, `BENCH_CPU`, `SKIP_BUILD`
- `THREAD_SPAWN_VM_MEMORY_MB`, `THREAD_SPAWN_VM_TIMEOUT_SECONDS`
- `THREAD_SPAWN_QEMU_KERNEL`
- `THREAD_SPAWN_QEMU_ASSETS_DIR`
- `THREAD_SPAWN_FIRECRACKER_KERNEL`
- `THREAD_SPAWN_FIRECRACKER_BIN`
- `THREAD_SPAWN_KERNEL`
- `THREAD_SPAWN_FIRECRACKER_ASSETS_DIR`
- `THREAD_SPAWN_VM_BOOT_MODE=rootfs|initrd`
- `THREAD_SPAWN_ROOTFS`
- `THREAD_SPAWN_ROOTFS_MB`
- `FIRECRACKER_BIN`
- `THREAD_SPAWN_BUSYBOX`

For QEMU, the harness defaults to the repo-local
`bench/qemu-assets/vmlinuz`. If that file is missing, `run-qemu.sh` invokes
`bench/qemu-assets/prepare-kernel.sh` to copy `/boot/vmlinuz-$(uname -r)` into
the asset directory with readable permissions. Set `THREAD_SPAWN_QEMU_KERNEL`
only when you want to override that default.

For Firecracker, the harness defaults to the repo-local assets:
`bench/firecracker-assets/bin/firecracker` and
`bench/firecracker-assets/vmlinux`. If the binary is missing,
`run-firecracker.sh` invokes `bench/firecracker-assets/build-firecracker.sh`.
If the kernel is missing, it invokes
`bench/firecracker-assets/download-kernel.sh`. Set `FIRECRACKER_BIN`,
`THREAD_SPAWN_FIRECRACKER_BIN`, or `THREAD_SPAWN_FIRECRACKER_KERNEL` only when
you want to override those defaults.

### Results

Results are saved under:

```text
results/thread-spawn/<timestamp>/
```

Per environment/runtime:

```text
env/<environment>/<runtime>/run.log
env/<environment>/<runtime>/raw_<config>.csv
env/<environment>/<runtime>/aggregated.csv
env/<environment>/<runtime>/metadata.env
```

Suite-level:

```text
aggregated.csv
metadata.env
run.log
comparison.csv   # only when HyperFlux results are merged
```

The suite-level `aggregated.csv` schema is:

```text
environment,runtime,config,metric,min,p50,p90,p99,max,baseline_overhead,unit
```

Leaf `aggregated.csv` files keep the older schema:

```text
config,metric,min,p50,p90,p99,max,baseline_overhead
```

## HyperFlux uThread Suite

`bench/thread-spawn/hyperflux/run.sh` runs the FluxOS uThread spawn benchmark
inside a single-vCPU HyperFlux guest. It reports joinable and detached uThread
spawn costs for warmed `steady_hot` and zero-probe-warmup `first_n` scenarios.
See [`hyperflux/README.md`](hyperflux/README.md) for the full schema and
interpretation notes.

Results are saved under:

```text
results/thread-spawn/hyperflux/<timestamp>/
```

Important files:

```text
aggregated.csv          # nanoseconds
aggregated_cycles.csv   # raw guest TSC cycles
first_n.csv             # first 32 early samples per metric, nanoseconds
first_n_cycles.csv      # first 32 early samples per metric, cycles
tcache_state.csv        # decoded thread/stack/join tcache state
metadata.env            # TSC source, sample counts, host settings
```

## HyperFlux Comparison

Run a native comparator suite, run the HyperFlux suite, then merge the two
result directories:

```bash
SAMPLES=1000 WARMUP=30 \
  bench/thread-spawn/run.sh --environment host --runtime all

bench/thread-spawn/hyperflux/run.sh

bench/thread-spawn/compare-hyperflux.sh \
  --thread-spawn results/thread-spawn/<timestamp> \
  --uthread results/thread-spawn/hyperflux/<timestamp>
```

If the HyperFlux `metadata.env` contains `TSC_KHZ` or `HOST_TSC_KHZ`, the
comparison script uses it automatically. Fresh `hyperflux/run.sh` results write
that metadata automatically. For older cycle-valued results without metadata,
pass `--tsc-khz`.

The merged `comparison.csv` includes a `spawn_kind` column; non-HyperFlux rows
use `native`, while HyperFlux rows use `joinable` or `detached`.

## Dependencies

```bash
bench/thread-spawn/install-deps.sh --check
bench/thread-spawn/install-deps.sh --check --environment qemu
bench/thread-spawn/install-deps.sh --check --environment firecracker
```

The dependency script checks and reports by default. To install the selected
host dependencies on an apt-based Ubuntu/Debian host, pass `--install`:

```bash
bench/thread-spawn/install-deps.sh --install --environment all
bench/thread-spawn/install-deps.sh --install --environment qemu
bench/thread-spawn/install-deps.sh --install --environment firecracker
```

`--install` uses Docker's official apt repository flow for Docker, distro
packages for QEMU/KVM and VM image tools, the local `bench/qemu-assets/`
script to prepare a readable QEMU kernel, and the local
`bench/firecracker-assets/` scripts to build the Firecracker binary and
download the Firecracker benchmark kernel.
