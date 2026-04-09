# uthread-spawn benchmark

Measures the latency of uThread spawning and execution within FluxOS guests. This benchmark isolates the overhead of the user-level thread scheduler, specifically the stack and thread structure allocation paths through the Tcache.

## What it measures

The benchmark measures three key lifecycle metrics across three distinct Tcache configurations. Each configuration represents a different state of the thread and stack caches to isolate specific allocation costs.

The measurement is performed across 1000 samples (compiled into the probe binaries) on a single vCPU.

## Tcache state definitions

The benchmark uses three configurations that differ in their pre-measurement preparation of the per-vCPU `TcacheLocal` magazines (`loaded` and `previous`):

- `cold`: Natural post-FluxOS-boot state. No explicit warmup is performed. The probe starts measuring immediately after `run_bench` is entered, with whatever magazine state the FluxOS runtime reached during its own initialization. Fully draining the local magazines is not possible through the public `spawn()` API because spawn only adds items to the cache.
- `warm_fast`: A single `spawn()`/`join()` pair runs before measurement. This fetches a full magazine from the shared depot into `loaded` and then pushes the freed items back, leaving `loaded` non-null with `rounds() > 0`. Asserted via `has_loaded()` before measurement.
- `warm_slow`: A batch of `3 * DEFAULT_MAGAZINE_SIZE` threads are spawned concurrently (handles stored in an `alloc::vec::Vec<JoinHandle>`), then all joined. The consecutive allocations drain and refetch `loaded` multiple times, and the consecutive frees fill `loaded` enough to trigger a `loaded ↔ previous` swap. Asserted via `has_previous()` before measurement.

The warm_slow batching is important: alternating `spawn()`/`join()` pairs would never populate `previous`, because each matched alloc/free returns items to the same magazine position. Only batched allocation (followed by batched freeing) produces the magazine pressure required to trigger a swap.

## Metrics

Each configuration reports the following metrics in TSC cycles, which are then converted to nanoseconds:

- `spawn_call`: The time from the `spawn()` call to the `spawn()` return. This isolates the cost of allocation and enqueuing the new thread into the runqueue.
- `spawn_to_entry`: The time from the `spawn()` call to the first instruction executed by the worker thread. This includes the `spawn()` cost plus the scheduler's dispatch latency on the same vCPU.
- `spawn_join_roundtrip`: The full lifecycle duration from the `spawn()` call until the `JoinHandle::join()` return.

## Probe binaries

The benchmark builds three distinct guest binaries, one for each Tcache configuration:

1. `uthread_spawn_probe_cold`: Configures the guest environment to force Tcache misses.
2. `uthread_spawn_probe_warm_fast`: Warms the local Tcache before starting measurements.
3. `uthread_spawn_probe_warm_slow`: Sets up a magazine swap scenario for the allocation path.

## Running

The script is self-contained and handles building the host-side tools, guest probes, and setting up the environment.

```bash
# Default: 1000 samples, 1 vCPU, 32 MB
./bench/uthread-spawn/run.sh

# Custom guest memory
MEMORY_MB=64 ./bench/uthread-spawn/run.sh

# Skip build or setup phases
SKIP_BUILD=1 SKIP_SETUP=1 ./bench/uthread-spawn/run.sh
```

## Output format

Results are saved to `results/uthread-spawn/<timestamp>/`.

- `run.log`: Console output from the benchmark run.
- `raw_<config>.json`: Full raw metrics collected from the guest for each configuration.
- `aggregated.csv`: Summarized statistics for all metrics and configurations.

The `aggregated.csv` uses the following schema:
`config,metric,min,p50,p90,p99,max,baseline_overhead`

## Interpreting results

- **Monotonic Invariants**: Within a single metric, values should follow the order `min <= p50 <= p90 <= p99 <= max`.
- **Config Ordering**: The script checks the order `cold >= warm_slow >= warm_fast` on `p50` and warns if violated. In practice the three configs cluster closely (within ~1–2% of each other) because the per-spawn cost is dominated by scheduler dispatch and context-switch work, not tcache magazine access. Treat ordering violations as informational, not as bench failures.
- **Baseline Subtraction**: Each result includes a `baseline_overhead` value representing the minimal TSC measurement cost (raw `rdtscp → rdtscp` delta). You can subtract this from the metrics to get the pure logic cost.

## Caveats

- **Single vCPU**: Measurements are taken on a single vCPU to avoid cross-core scheduling noise and focus on the local scheduler logic.
- **Sample Count**: The 1000-sample limit is fixed in the probe binaries. A single shared `SAMPLE_BUFFER` is reused across the three metrics (baseline, call, entry, join) since they are measured sequentially.
- **Cold semantics**: `cold` does not force a drained tcache — it measures the natural state that exists after FluxOS boot. Fully draining requires direct access to `TcacheLocal` internals not exposed through the public `spawn()` API.
- **Config clustering**: The three configs typically produce very similar measurements because per-spawn cost is dominated by scheduler and context-switch work rather than tcache magazine access.
- **Measurement Overhead**: A baseline overhead is reported; results are more accurate when this is considered.
- **RDTSC / RDTSCP**: High-precision measurement requires that the VMM exposes the RDTSCP CPUID feature to the guest (via `KVM_SET_CPUID2`) and that the host does not trap `rdtsc`. `bench/uthread-spawn/run.sh` invokes `require_rdtsc_passthrough` before running.

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `MEMORY_MB` | `32` | Guest memory in MB |
| `SKIP_BUILD` | `0` | Skip building host and guest binaries if set to `1` |
| `SKIP_SETUP` | `0` | Skip kflux and fluxion setup if set to `1` |
