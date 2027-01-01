# Benchmarks

Benchmarks of one mechanism or one program. Larger experiments that combine them
are in [`eval/`](../eval/README.md).

New here? Start with [Reproducing the benchmarks](../docs/reproducing.md). It
covers machine setup, host tuning, inputs and a first run.

## Mechanisms

| Directory | What it measures |
| --- | --- |
| [`vm-startup/`](vm-startup/README.md) | Time to start a VM from nothing |
| [`vm-warm-startup/`](vm-warm-startup/README.md) | Time to start a VM from the pool of prepared ones |
| [`core-realloc/`](core-realloc/README.md) | Time to add and remove a core: HyperFlux, Cloud Hypervisor and Kata |
| [`core-realloc/cross-vm.md`](core-realloc/cross-vm.md) | Time to move a core from one VM to another |
| [`thread-spawn/`](thread-spawn/README.md) | Thread creation in FluxOS, pthreads, Go and Tokio |
| [`fluxos-contention/`](fluxos-contention/README.md) | Cost of FluxOS allocation, spawn and wakeup when every vCPU of a guest uses them at once |
| [`time-slice/`](time-slice/README.md) | What it costs when threads of a VM take turns on a vCPU, and how to choose the time slice |
| [`file-read/`](file-read/README.md) | What reading files costs in a VM, and where the time goes |
| [`layout-sensitivity/`](layout-sensitivity/README.md) | How far memcached + x264 results move when the guests are linked at different layouts |

## Program pairs

[`mini-colocation/`](mini-colocation/README.md) runs one latency-critical program,
alone or beside one best-effort program, on HyperFlux, Firecracker or Cloud
Hypervisor. Most experiments in `eval/` call it.

## Single programs

| Program | HyperFlux | Firecracker | Cloud Hypervisor | Linux without a VM |
| --- | --- | --- | --- | --- |
| Memcached | `memcached-hyperflux/`, [`memcached-hyperflux-local-switch/`](memcached-hyperflux-local-switch/README.md) (VM to VM) | [`fc-memcached/`](fc-memcached/README.md) | [`ch-memcached/`](ch-memcached/README.md) | `memcached-linux/` |
| Web server | `webserver-hyperflux/` | `fc-webserver/` | | `webserver-linux/` |
| Video encoder | [`hyperflux-x264/`](hyperflux-x264/README.md) | [`fc-x264/`](fc-x264/README.md) | [`ch-x264/`](ch-x264/README.md) | |
| TPC-H Q1 | [`hyperflux-tpch/`](hyperflux-tpch/README.md) | [`fc-tpch/`](fc-tpch/README.md) | | |

The Firecracker, Cloud Hypervisor and Linux runners for Memcached start stock
memcached. Set `MEMCACHED_SERVER=ours` to run [the server of the HyperFlux
guest](../hyperflux/apps/memcached_hyperflux/README.md) instead, to compare systems
with the same server code. `MEMCACHED_SERVER_MODEL=epoll` makes that server share
connections between threads.

[`tpch-open-loop/`](tpch-open-loop/README.md) runs both TPC-H versions over a range
of loads. [`firecracker-assets/`](firecracker-assets/README.md) and `qemu-assets/`
hold scripts that fetch or build guest kernels.

## Running a benchmark

Most `run.sh` scripts take their options as environment variables:

```bash
ITERATIONS=200 MEMORY_MB=64 bench/vm-startup/run.sh
```

HyperFlux benchmarks build what they need, load kFlux, start Fluxion, measure, and
then stop what they started. This needs `sudo`. Results go to
`results/<benchmark>/<timestamp>/`.

| Setting | Effect |
| --- | --- |
| `SKIP_BUILD=1` | Use the programs you already built |
| `SKIP_SETUP=1` | Use a kFlux module and Fluxion that are already running (startup benchmarks) |
| `ACTUATION_BACKEND=affinity` | Use the fallback instead of kFlux, for debugging only |

The startup benchmarks use `FLUXION_ACTUATION_BACKEND` for the last one. They also
stop if a running Fluxion has the wrong warm-pool setting for the benchmark.

## Thread-spawn units

`thread-spawn/` reports nanoseconds. The HyperFlux part measures TSC cycles in the
guest, converts them with the frequency that `hf-ctl tsc-freq` reports, and keeps
the raw cycles in `aggregated_cycles.csv`:

```text
ns = cycles * 1,000,000 / host_tsc_khz
```

Its `spawn_kind` column separates `joinable` from `detached` threads.

## Adding a benchmark

1. Create `bench/<name>/` with a `run.sh` and a `README.md` that says what is
   measured, from which event to which.
2. Source `bench/lib/common.sh` and set `trap bench_cleanup EXIT`.
3. Call `ensure_kflux` and `ensure_fluxion` only if the benchmark runs VMs on
   HyperFlux.
4. Name each VM, and talk to Fluxion through `bench_hf_ctl`, `bench_run_vm` and
   `bench_save_hf_ctl`, which report a command that fails.
5. Build with `build_cargo_binary` and `build_guest_binary`, and summarize with
   `compute_stats`.
6. Add it to the tables above and to [the guide](../docs/reproducing.md).
