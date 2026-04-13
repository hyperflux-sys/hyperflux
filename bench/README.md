# hyperflux benchmarks

End-to-end latency and throughput benchmarks for the hyperflux/fluxion VM stack.

## Self-contained execution

Each benchmark script handles its own setup and teardown:

1. **Builds** all required binaries (fluxion, hf-ctl, guest probes)
2. **Loads** the kflux kernel module if not already present
3. **Starts** the fluxion daemon if not already running
4. **Runs** the benchmark loop
5. **Cleans up** on exit (stops fluxion, unloads kflux — only what it started)

This requires `sudo` for kflux and fluxion. Set `SKIP_BUILD=1` or `SKIP_SETUP=1`
to skip individual phases if you already have binaries built or infrastructure running.

All scripts source `bench/lib/common.sh` for shared setup, teardown, and statistics helpers.
Startup-oriented scripts also validate the warm-pool mode of any already-running
Fluxion daemon and fail closed on a mismatch instead of silently reusing the
wrong mode.

## Benchmarks

| Directory | What it measures |
|---|---|
| [`vm-startup/`](vm-startup/README.md) | Cold-path startup latency with default lazy memory and warm-pool reuse disabled |
| [`vm-warm-startup/`](vm-warm-startup/README.md) | Warm-path startup latency with default lazy memory and pre-warmed VM shells |
| [`core-realloc/`](core-realloc/README.md) | Latency to reallocate vCPUs across VMs under the orchestrator |
| [`park-wake/`](park-wake/README.md) | Round-trip latency to park a vCPU and wake it onto a new physical core |
| [`uthread-spawn/`](uthread-spawn/README.md) | uThread spawn latency under cold/warm-fast/warm-slow tcache states (single vCPU) |

## Running a benchmark

Each benchmark is a self-contained shell script. Example:

```bash
cd /path/to/hyperflux
ITERATIONS=200 MEMORY_MB=64 bench/vm-startup/run.sh
```

Raw results are saved to `results/vm-startup/<timestamp>/` when the `results/` directory exists.

## Adding a new benchmark

1. Create `bench/<name>/` with `run.sh` and `README.md`.
2. Source `../lib/common.sh` at the top of `run.sh`.
3. Add `trap bench_cleanup EXIT` for automatic teardown.
4. Call `ensure_kflux` and `ensure_fluxion` (auto-build, auto-start) or the
   check-only `require_kflux`/`require_fluxion` variants.
5. Use `build_cargo_binary` / `build_guest_binary` for build phases.
6. Use `compute_stats` to summarise raw nanosecond values at the end.
7. Document what the benchmark measures and how to interpret results in `README.md`.
