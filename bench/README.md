# hyperflux benchmarks

End-to-end latency and throughput benchmarks for the hyperflux/fluxion VM stack,
plus host-side comparator benchmarks used to interpret FluxOS measurements.

## Self-contained execution

VM-stack benchmark scripts handle their own setup and teardown:

1. **Builds** all required binaries (fluxion, hf-ctl, guest probes)
2. **Loads** the kflux kernel module if not already present
3. **Starts** the fluxion daemon if not already running
4. **Runs** the benchmark loop
5. **Cleans up** on exit (stops fluxion, unloads kflux — only what it started)

This requires `sudo` for kflux and fluxion. Set `SKIP_BUILD=1` or `SKIP_SETUP=1`
to skip individual phases if you already have binaries built or infrastructure running.
Host-side comparator benchmarks do not start Fluxion or load kFlux; they build
and run their local benchmark program directly.

All scripts source `bench/lib/common.sh` for shared setup, teardown, and statistics helpers.
Startup-oriented scripts also validate the warm-pool mode of any already-running
Fluxion daemon and fail closed on a mismatch instead of silently reusing the
wrong mode.

kFlux is the default and expected actuation backend for benchmark and
evaluation runs. The affinity backend remains available only as an explicit
fallback/debug path via per-script options such as `--actuation affinity` or
`FLUXION_ACTUATION_BACKEND=affinity`.

## Host preparation

Before a measurement session, put the host into a deterministic, low-jitter
state and capture a reproducibility snapshot with `scripts/perf-prep.sh`:

```bash
scripts/perf-prep.sh check        # audit only (read-only); non-zero on FAIL
sudo scripts/perf-prep.sh prepare # apply tuning; snapshots prior state
# ... run benchmarks ...
sudo scripts/perf-prep.sh restore # roll back to the pre-prepare snapshot
```

`prepare` pins the governor to `performance`, keeps turbo off, locks frequency,
disables the NMI watchdog and NUMA balancing, sets THP to `never`, steers IRQs
and the writeback workqueue onto NUMA node1 (housekeeping), and asserts RDTSC
passthrough and the C-state cmdline before mutating. Every report is written to
`results/perfprep/`. Design and rationale:
see the comments in `scripts/perf-prep.sh`.

## Benchmarks

| Directory | What it measures |
|---|---|
| [`vm-startup/`](vm-startup/README.md) | Cold-path startup latency with default lazy memory and warm-pool reuse disabled |
| [`vm-warm-startup/`](vm-warm-startup/README.md) | Warm-path startup latency with default lazy memory and pre-warmed VM shells |
| [`core-realloc/`](core-realloc/README.md) | Motivation baselines for conventional Cloud Hypervisor and selectable Kata-backend CPU hotplug latency |
| [`park-wake/`](park-wake/README.md) | Round-trip latency to park a vCPU and wake it onto a new physical core |
| [`thread-spawn/`](thread-spawn/README.md) | Canonical thread-spawn latency suite: pthread, Go, Tokio, and HyperFlux uThread spawn |
| [`memcached-hyperflux-local-switch/`](memcached-hyperflux-local-switch/README.md) | Two-VM HyperFlux memcached latency with guest loadgen traffic over Packet same-host switching |
| [`mini-colocation/`](mini-colocation/README.md) | Small one-LC/one-BE wrapper for Firecracker-alone LC runs, HyperFlux LC+TPC-H colocation, and load sweeps |
| [`fluxos-contention/`](fluxos-contention/README.md) | Cost of the FluxOS allocator, spawn and wakeup paths as all vCPUs of one guest use them at once |
| [`layout-sensitivity/`](layout-sensitivity/README.md) | How much memcached + x264 colocation results move when FluxOS guests are linked at different layouts |
| `webserver-linux/` | Direct Linux baseline for the shared minimal HTTP/1.1 LC workload, driven by host wrk2 |
| `webserver-hyperflux/` | HyperFlux-native minimal HTTP/1.1 LC workload over Packet AF_PACKET, driven by host wrk2 |
| `fc-webserver/` | Firecracker VM baseline running the same Linux webserver binary, driven by host wrk2 |
| `hyperflux-x264/` | HyperFlux-native best-effort x264-like encode workload over Packet AF_PACKET, driven by the closed-loop x264 driver |
| `fc-x264/` | Firecracker VM baseline running the same x264 Linux server, driven by the closed-loop x264 driver |

## Thread-spawn comparator units

The canonical `thread-spawn` comparator suite writes `UNIT=ns` in
`metadata.env`, and its `aggregated.csv` values are nanoseconds. Leaf outputs
preserve the older per-benchmark schema, while the suite-level CSV adds
`environment,runtime,...,unit`.

`thread-spawn/hyperflux` writes nanoseconds in `aggregated.csv`, with an
extra `spawn_kind` column that separates `joinable` from `detached` uThread
spawns. It also preserves the guest probe's raw TSC-cycle values in
`aggregated_cycles.csv`. The conversion is:

```text
ns = cycles * 1,000,000 / host_tsc_khz
```

`bench/thread-spawn/hyperflux/run.sh` queries Fluxion's calibrated startup
value through `hf-ctl tsc-freq` and records it as `TSC_KHZ`,
`HOST_TSC_KHZ`, and `HOST_TSC_FREQ_HZ` in `metadata.env`. The helper
`bench/thread-spawn/compare-hyperflux.sh` accepts both older cycle-valued
HyperFlux runs and newer nanosecond-valued runs. Its merged output includes
`spawn_kind`, using `native` for pthread/Go/Tokio rows.

## Running a benchmark

Each benchmark is a self-contained shell script. Example:

```bash
cd /path/to/hyperflux
ITERATIONS=200 MEMORY_MB=64 bench/vm-startup/run.sh
```

Raw results are saved to `results/<benchmark>/<timestamp>/`.

## Adding a new benchmark

1. Create `bench/<name>/` with `run.sh` and `README.md`.
2. Source `../lib/common.sh` at the top of `run.sh`.
3. Add `trap bench_cleanup EXIT` for automatic teardown if the script starts
   kFlux or Fluxion.
4. Call `ensure_kflux` and `ensure_fluxion` only for VM-stack benchmarks; host
   comparators should avoid privileged setup.
5. Use `build_cargo_binary` / `build_guest_binary` for build phases.
6. Use `compute_stats` to summarise raw nanosecond values at the end.
7. Document what the benchmark measures and how to interpret results in `README.md`.

For thread-spawn latency benchmarks specifically, add the implementation under
`bench/thread-spawn/`.
