# tokio-task-spawn benchmark

This directory is a compatibility wrapper. The canonical implementation lives in
[`../thread-spawn/`](../thread-spawn/README.md), under `workloads/tokio/`.

Measures Tokio task lifecycle latency on a current-thread runtime:

```text
tokio::spawn(async {}) -> task entry -> JoinHandle.await
```

The current-thread runtime plus `taskset -c ${BENCH_CPU}` is the headline mode
because the HyperFlux `hyperflux-uthread-spawn` benchmark runs on one guest vCPU.

## Metrics

- `spawn_call`: time from immediately before `tokio::spawn()` to immediately after it returns.
- `spawn_to_entry`: time from immediately before `tokio::spawn()` to the first timestamp recorded inside the spawned task.
- `spawn_join_roundtrip`: time from immediately before `tokio::spawn()` to `JoinHandle.await` completion.

Per-iteration `Arc<AtomicU64>` setup is outside the timed interval.

## Running

From repo root:

```bash
SAMPLES=1000 WARMUP=30 bench/tokio-task-spawn/run.sh
```

From `bench/`:

```bash
SAMPLES=1000 WARMUP=30 ./tokio-task-spawn/run.sh
```

Install/check dependencies explicitly:

```bash
bench/tokio-task-spawn/install-deps.sh
```

To run Tokio across host, Docker, QEMU, and Firecracker, use:

```bash
bench/thread-spawn/run.sh --environment all --runtime tokio
```

## Environment

| Variable | Default | Description |
|---|---:|---|
| `SAMPLES` | `1000` | Measured samples after warmup |
| `WARMUP` | `30` | Untimed warmup iterations |
| `BENCH_CPU` | `2` if present, else `0` | CPU used by `taskset` |
| `SKIP_BUILD` | `0` | Skip Cargo rebuild when set to `1` |

## Output

Results are saved to `results/thread-spawn/<timestamp>/env/host/tokio/` when
run through this wrapper.

- `run.log`: console output.
- `raw_tokio_current_thread.csv`: per-sample raw measurements in nanoseconds.
- `aggregated.csv`: `config,metric,min,p50,p90,p99,max,baseline_overhead`.
- `metadata.env`: run metadata with `UNIT=ns`.
