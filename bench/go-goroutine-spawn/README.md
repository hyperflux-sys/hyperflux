# go-goroutine-spawn benchmark

This directory is a compatibility wrapper. The canonical implementation lives in
[`../thread-spawn/`](../thread-spawn/README.md), under `workloads/go/`.

Measures Go goroutine spawn and completion latency under single-core execution.

The benchmark reports two configs:

- `goroutine_channel`: `go func(){...}()` with completion by closing a channel.
- `goroutine_waitgroup`: `go func(){...}()` with completion through `sync.WaitGroup`.

`run.sh` sets `GOMAXPROCS=1` and runs the binary under `taskset -c ${BENCH_CPU}`
so the headline mode matches the one-vCPU HyperFlux uThread benchmark.

## Metrics

- `spawn_call`: time from immediately before the `go` statement to immediately after it returns.
- `spawn_to_entry`: time from immediately before the `go` statement to the first timestamp recorded inside the goroutine.
- `spawn_join_roundtrip`: time from immediately before the `go` statement to channel receive or `WaitGroup.Wait()` completion.

Per-iteration channel and WaitGroup setup is outside the timed interval.

## Running

From repo root:

```bash
SAMPLES=1000 WARMUP=30 bench/go-goroutine-spawn/run.sh
```

From `bench/`:

```bash
SAMPLES=1000 WARMUP=30 ./go-goroutine-spawn/run.sh
```

Install/check dependencies explicitly:

```bash
bench/go-goroutine-spawn/install-deps.sh
```

To run Go across host, Docker, QEMU, and Firecracker, use:

```bash
bench/thread-spawn/run.sh --environment all --runtime go
```

## Environment

| Variable | Default | Description |
|---|---:|---|
| `SAMPLES` | `1000` | Measured samples after warmup |
| `WARMUP` | `30` | Untimed warmup iterations |
| `BENCH_CPU` | `2` if present, else `0` | CPU used by `taskset` |
| `SKIP_BUILD` | `0` | Skip Go rebuild when set to `1` |

## Output

Results are saved to `results/thread-spawn/<timestamp>/env/host/go/` when run
through this wrapper.

- `run.log`: console output.
- `raw_goroutine_channel.csv`: per-sample raw channel measurements in nanoseconds.
- `raw_goroutine_waitgroup.csv`: per-sample raw WaitGroup measurements in nanoseconds.
- `aggregated.csv`: `config,metric,min,p50,p90,p99,max,baseline_overhead`.
- `metadata.env`: run metadata with `UNIT=ns`.
