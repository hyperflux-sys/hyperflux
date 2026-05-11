# hyperflux-uthread-spawn benchmark

Measures HyperFlux FluxOS uThread spawn latency inside a single-vCPU guest.
The benchmark reports two spawn kinds:

- `joinable`: existing `spawn() -> JoinHandle` semantics, including the pooled
  `JoinState` needed for `JoinHandle::join()`.
- `detached`: `spawn_detached()` semantics, with no `JoinState` allocation. Use
  this for the closest comparison to Go goroutine or Tokio task spawn.

Each spawn kind has two explicit scenarios:

- `steady_hot`: optimized warm-path creation latency. For cross-runtime spawn
  comparison, use the `detached,steady_hot` rows.
- `first_n`: zero-probe-warmup early-sample behavior. Each metric runs in a
  separate VM, so `spawn_call`, `spawn_to_entry`, and `spawn_join_roundtrip`
  each start from their own post-boot guest state.

The previous three-cache-state surface is retired because the probe's internal
warmup made those rows converge and easy to misinterpret.

## What it measures

Each scenario reports 1000 measured samples, summarized as percentiles:

- `spawn_call`: time from spawn call to spawn return.
- `spawn_to_entry`: time from spawn call to the first instruction in the worker
  uThread.
- `spawn_join_roundtrip`: for `joinable`, full lifecycle time through
  `JoinHandle::join()` return; for `detached`, spawn through probe-local worker
  completion.

Detached completion waits use FluxOS `yield_to_ready()`, which lets already
ready local work run before requeueing the polling parent. This keeps detached
`spawn_to_entry` from measuring an eager parent requeue ahead of the spawned
worker.

`steady_hot` performs the optimized loaded-tcache prep and then 30 untimed
spawn/join warmups before each measured metric. `first_n` performs no prep and
no internal warmup.

## Running

```bash
# Default: 1 vCPU, 32 MB guest memory
./bench/hyperflux-uthread-spawn/run.sh

# Custom guest memory
MEMORY_MB=64 ./bench/hyperflux-uthread-spawn/run.sh

# Skip build or setup phases
SKIP_BUILD=1 SKIP_SETUP=1 ./bench/hyperflux-uthread-spawn/run.sh
```

The runner builds one guest binary, `uthread_spawn_probe`, and configures it via
boot environment variables:

- `HF_UTHREAD_SPAWN_MODE=steady_hot|first_n`
- `HF_UTHREAD_SPAWN_METRIC=all|spawn_call|spawn_to_entry|spawn_join_roundtrip`
- `HF_UTHREAD_SPAWN_KIND=joinable|detached`

Manual probe boots default to `joinable` + `steady_hot` + `all`.

## Output format

Results are saved to `results/hyperflux-uthread-spawn/<timestamp>/`.

- `aggregated.csv`: percentile summaries in nanoseconds.
- `aggregated_cycles.csv`: the same summaries in raw guest TSC cycles.
- `first_n.csv`: first 32 zero-probe-warmup samples per metric in nanoseconds.
- `first_n_cycles.csv`: first 32 early samples per metric in cycles.
- `tcache_state.csv`: decoded tcache snapshots at `initial`, `after_prep`,
  `after_warmup`, and `after_measure`.
- `raw_<run>.json`: raw `hf-ctl bench-metrics` JSON for each VM run.
- `metadata.env`: TSC source, unit metadata, sample counts, and host settings.

`aggregated.csv` schema:

```csv
spawn_kind,config,metric,min,p50,p90,p99,max,baseline_overhead
```

Expected rows are:

- 2 spawn kinds x `steady_hot` x 3 metrics
- 2 spawn kinds x `first_n` x 3 metrics

`first_n.csv` schema:

```csv
spawn_kind,config,metric,sample,ns
```

`tcache_state.csv` schema:

```csv
spawn_kind,config,metric,stage,thread_has_loaded,thread_has_previous,thread_rounds,stack_has_loaded,stack_has_previous,stack_rounds,join_has_loaded,join_has_previous,join_rounds,packed
```

## Interpreting results

- Use `detached,steady_hot` for the main spawn comparison against Go goroutines
  or Tokio tasks.
- Use `joinable,steady_hot` to measure the cost of HyperFlux's `JoinHandle`
  semantics.
- Use `first_n.csv` to inspect how the first 32 samples move from post-boot
  guest state toward the hot path.
- `first_n` percentile rows are summarized from zero-warmup samples and should
  not be compared directly to warmed Go/Tokio rows without that caveat.
- `baseline_overhead` is the measured `rdtscp -> rdtscp` cost. It is converted
  to nanoseconds in `aggregated.csv` and kept as cycles in
  `aggregated_cycles.csv`.

## Caveats

- The benchmark uses a single vCPU to focus on the local scheduler path.
- Full raw 1000-sample export is intentionally omitted because the guest metrics
  block has finite probe capacity.
- `first_n` captures only the first 32 raw samples per metric.
- `first_n` is not a forcibly drained tcache state. It skips probe warmup, but
  FluxOS boot may already leave loaded thread/stack magazines. Check
  `tcache_state.csv` for the actual starting state.
- Cycle-to-nanosecond conversion uses Fluxion's calibrated startup TSC
  frequency, queried with `hf-ctl tsc-freq`.
