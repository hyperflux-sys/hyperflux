# VM Cold-Start Experiment

This directory measures cold-start latency for the same hello-world VM matrix used by `eval/mem-overhead`.

The shared guest apps, host runners, Unikraft build path, and runtime launch adapters live under `eval/common`. This keeps the memory-footprint and cold-start experiments on the same runtime/app surface instead of maintaining two copies.

## What It Measures

For most targets, one sample is:

1. create a fresh VM/container process,
2. wait until the hello guest emits its readiness marker,
3. record host monotonic time from launch start to marker observation,
4. terminate and destroy the VM/container.

This is a cold-start benchmark: every measured iteration creates a new VM instance. It does not reuse VM processes, Firecracker API sockets, QEMU processes, Kata containers, or Unikraft instances.

Two targets use runtime-specific measurement boundaries:

- `hyperflux` delegates to the existing canonical cold-start benchmark at `bench/vm-startup/run.sh`, which starts Fluxion/kFlux outside the measured metric, disables warm-pool reuse, and rejects non-cold samples.
- `dandelion` uses `eval/common/host-runners/dandelion-kvm-runner` to call Dandelion's KVM engine directly. The timed primary metric is fresh Dandelion KVM engine start through `EngineEnd` for an uncached local hello function, so `Kvm::new`, `create_vm`, and `create_vcpu` are included while Dandelion's HTTP frontend, BSON serialization, dispatcher channel, response serialization, and post-completion shutdown are excluded.

## Targets

The target names match `eval/mem-overhead`:

- `nanvix`
- `hyperlight`
- `cloud-hypervisor`
- `kata-dragonball`
- `kata-qemu`
- `dandelion`
- `unikraft-qemu`
- `unikraft-kvm`
- `unikraft-firecracker`
- `firecracker`
- `hyperflux`

Linux-based VMMs use the shared static `/init` from `eval/common/guests/linux/hello_init.c`. Unikraft uses `eval/common/guests/unikraft-hello`. Hyperlight, Nanvix, Dandelion, and HyperFlux use technology-specific minimal hello paths for the same reasons as the memory-overhead experiment.

Dandelion sample files additionally retain `vm_start_to_engine_end_ns`, `parse_to_engine_end_ns`, `queue_roundtrip_ns`, `load_to_engine_end_ns`, and `engine_ns` so the direct KVM boundary can be audited against the excluded runner/control-plane path.

Each run writes `measurement-audit.csv`, which records the exact timing boundary for every target and calls out service startup exclusions.

## Usage

List targets:

```bash
make -C eval/cold-start list
```

Run the full matrix:

```bash
make -C eval/cold-start run OUT=results/$(date -u +%Y%m%dT%H%M%SZ)
```

Call the runner directly:

```bash
eval/cold-start/scripts/run-matrix.py --targets all --out eval/cold-start/results/latest --iterations 10 --warmup 2
```

Build missing local artifacts from vendored source:

```bash
eval/cold-start/scripts/run-matrix.py --targets hyperlight,unikraft-kvm --build --out eval/cold-start/results/build-check
```

## Output

- `summary.csv`: one row per target with min/mean/p50/p90/p95/p99 latency in nanoseconds.
- `manifest.json`: host facts, configuration, target metadata, and full result objects.
- `measurement-audit.csv`: per-target timing boundary, inclusions, exclusions, and caveats.
- `<target>/samples.csv`: raw per-iteration status and latency.
- `<target>/result.json`: per-target metadata and summary.

The headline latency column is `p50_ns` for typical cold start and `p99_ns` for tail cold start. For small smoke runs, percentile columns collapse toward the max sample; use at least tens of samples for meaningful percentiles.
