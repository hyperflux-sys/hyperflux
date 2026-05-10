# pthread-create-join benchmark

This directory is a compatibility wrapper. The canonical implementation lives in
[`../thread-spawn/`](../thread-spawn/README.md), under
`workloads/pthread/`.

Measures Linux kernel-backed thread lifecycle latency for:

```text
pthread_create(empty_worker) -> worker entry -> pthread_join
```

This is the closest host-side kernel-thread comparator for the HyperFlux
`hyperflux-uthread-spawn` benchmark.

## Metrics

The benchmark reports nanoseconds for the same lifecycle metrics used by
`bench/hyperflux-uthread-spawn`:

- `spawn_call`: time from immediately before `pthread_create()` to immediately after it returns.
- `spawn_to_entry`: time from immediately before `pthread_create()` to the first timestamp recorded inside the worker.
- `spawn_join_roundtrip`: time from immediately before `pthread_create()` to `pthread_join()` return.

Per-iteration synchronization setup is outside the timed interval. The process
is run under `taskset -c ${BENCH_CPU}` so the created pthread inherits one-CPU
affinity.

## Running

From repo root:

```bash
SAMPLES=1000 WARMUP=30 bench/pthread-create-join/run.sh
```

From `bench/`:

```bash
SAMPLES=1000 WARMUP=30 ./pthread-create-join/run.sh
```

Install/check dependencies explicitly:

```bash
bench/pthread-create-join/install-deps.sh
```

To run pthread across host, Docker, QEMU, and Firecracker, use:

```bash
bench/thread-spawn/run.sh --environment all --runtime pthread
```

## Environment

| Variable | Default | Description |
|---|---:|---|
| `SAMPLES` | `1000` | Measured samples after warmup |
| `WARMUP` | `30` | Untimed warmup iterations |
| `BENCH_CPU` | `2` if present, else `0` | CPU used by `taskset` |
| `SKIP_BUILD` | `0` | Skip C++ rebuild when set to `1` |

## Output

Results are saved to `results/thread-spawn/<timestamp>/env/host/pthread/`
when run through this wrapper.

- `run.log`: console output.
- `raw_pthread.csv`: per-sample raw measurements in nanoseconds.
- `aggregated.csv`: `config,metric,min,p50,p90,p99,max,baseline_overhead`.
- `metadata.env`: run metadata with `UNIT=ns`.
