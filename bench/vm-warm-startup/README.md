# vm-warm-startup benchmark

Measures VM startup latency through the **warm path**: pre-warmed VM shells with
persistent vCPU threads, pre-populated EPT tables, and lazy memory commitment.

This complements [`vm-startup/`](../vm-startup/README.md), which measures
cold-start latency with the same default lazy-memory build but without warm-pool
reuse.

## What it measures

The same `startup_latency_probe` guest binary as `vm-startup`, measuring
host-to-guest latency from Fluxion's `create` handling to the first guest
scheduler tick. The difference is *how* the VM is created and booted:

| Aspect | `vm-startup` (cold) | `vm-warm-startup` (warm) |
|---|---|---|
| Memory allocation | `mmap MAP_ANONYMOUS` (lazy, default) | `mmap MAP_ANONYMOUS` (lazy, default) |
| EPT state | Empty — every page faults on first access | Pre-populated by warmup guest |
| vCPU threads | `spawn_vcpu_threads` (~1-5 ms) | `boot_warm` condvar wake (~10 µs) |
| VM shell | Fresh KVM VM per iteration | Recycled from warm pool |
| Warm-pool reuse | Disabled | Enabled |
| Shell reset | Fresh VM allocation | Allocation-strategy-specific reset + page table rebuild |

## How it works

1. **Build** — fluxion and hf-ctl are built with default features, which
   include `lazy-mem`.
2. **Pool priming** — before any timed iteration, `POOL_PRIME` create→boot→destroy
   cycles run. The destroy path calls `warm_pool.retire()`, which cleans the
   shell in the background and then puts it back into the pool.
3. **Benchmark loop** — each iteration calls `hf-ctl create` (which hits
   `warm_pool.acquire()`), boots the probe, collects probe timestamps via
   `hf-ctl bench-metrics --name <vm>`, and destroys the VM. Before the next
   create it waits until `recycling_vms` in `hf-ctl info` is 0, so the shell is
   back in the pool.

If a Fluxion daemon is already running, the script checks that warm-pool
reuse is enabled and fails closed on mismatch instead of silently reusing a
daemon configured for cold-path startup.

## Running

```bash
# Default: 100 iterations, 5 warmup, 3 pool-prime cycles, 1 vCPU, 32 MB
./bench/vm-warm-startup/run.sh

# Custom configuration
ITERATIONS=200 WARMUP=10 POOL_PRIME=5 MEMORY_MB=64 ./bench/vm-warm-startup/run.sh

# Skip build (use pre-built binaries)
SKIP_BUILD=1 ./bench/vm-warm-startup/run.sh

# Skip setup (kflux and fluxion already running)
SKIP_SETUP=1 ./bench/vm-warm-startup/run.sh

# Override the host Cargo target dir used for fluxion/hf-ctl builds
BENCH_CARGO_TARGET_DIR=/tmp/hf-bench-warm ./bench/vm-warm-startup/run.sh
```

> **Note:** Loading kflux and starting fluxion require `sudo`. The script will
> prompt for your password if needed.

## Comparing with cold-start results

Run both benchmarks on the same machine and compare:

```bash
# Cold-start baseline (lazy-mem, no warm pool)
./bench/vm-startup/run.sh

# Warm-start (lazy-mem + pre-warmed pool)
./bench/vm-warm-startup/run.sh
```

> **Important:** The cold and warm scripts use separate Cargo target
> directories for host binaries, so neither build overwrites the other's
> `fluxion`/`hf-ctl` artifacts. Set `BENCH_CARGO_TARGET_DIR=...` to use another
> directory.

The warm path should show measurably lower p50 and p99, primarily from:
- Eliminated KVM first-entry overhead (~6.4 ms on cold EPT)
- Thread wake vs spawn (~10 µs vs ~1-5 ms)
- Reusing pre-warmed shells instead of cold VM construction

## Output

```
[vm-warm-startup] === Phase 1: Building binaries (default lazy-mem) ===
...
[vm-warm-startup] === Phase 3: Priming warm pool (3 cycles) ===
[vm-warm-startup] pool prime 1/3 done
[vm-warm-startup] pool prime 2/3 done
[vm-warm-startup] pool prime 3/3 done
[vm-warm-startup] warm pool primed
[vm-warm-startup] === Phase 4: Running benchmark ===
[vm-warm-startup] iterations=100 warmup=5 pool_prime=3 vcpus=1 memory_mb=32
[vm-warm-startup] warmup 1/5: 12300 ns (discarded)
...
[vm-warm-startup] iter 6/100: 11200 ns
...
[vm-warm-startup] === Results (n=95, errors=0) ===
[vm-warm-startup] min=10100 max=18400 mean=11500 p50=11200 p99=17300 n=95
[vm-warm-startup] all values in nanoseconds
```

Raw per-iteration values are saved to `results/vm-warm-startup/<timestamp>/raw_ns.txt`
when the `results/` directory exists at the repo root.

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `ITERATIONS` | `100` | Total boot iterations (including warmup) |
| `WARMUP` | `5` | Iterations discarded from statistics |
| `POOL_PRIME` | `3` | Create-destroy cycles to populate warm pool before timing |
| `VCPUS` | `1` | Number of vCPUs per VM |
| `MEMORY_MB` | `32` | Guest memory in MB |
| `SKIP_BUILD` | `0` | Set to `1` to skip building binaries |
| `SKIP_SETUP` | `0` | Set to `1` to skip kflux/fluxion setup (assumes already running) |
| `BENCH_CARGO_TARGET_DIR` | `hyperflux/target/bench-vm-startup-warm` | Cargo target dir for host-side benchmark binaries (`fluxion`, `hf-ctl`) |
| `HF_CTL` | auto-detected | Path to the hf-ctl binary |
| `FLUXION_SOCKET` | `/var/run/fluxion.sock` | Fluxion daemon socket path |
