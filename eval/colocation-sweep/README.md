# Colocation Sweep Harness

This harness runs one-LC/one-BE HyperFlux colocation load sweeps through the
existing `bench/mini-colocation` wrapper.

## Workload Matrix

| Case | LC app | BE app | Default sweep |
| --- | --- | --- | --- |
| `memcached-tpch` | HyperFlux memcached, YCSB-B | TPC-H Q1 continuous | 10K-100K ops/s |
| `webserver-tpch` | HyperFlux webserver, `compute_iters=32000` | TPC-H Q1 continuous | 10K-70K req/s, step 10K |
| `tpch-x264` | TPC-H Q1 open-loop | x264 closed-loop | 50-500 queries/s, step 50 |

The upper bounds suit a 32-core server CPU with TPC-H SF-0.1. Use the rate flags
to find the limits of another host.

## Run

```bash
eval/colocation-sweep/run.sh
```

Useful shorter smoke:

```bash
eval/colocation-sweep/run.sh \
  --memcached-rates "10000" \
  --webserver-rates "10000" \
  --tpch-rates "10" \
  --measure 5
```

The harness uses clean windows:

```text
prime -> drain -> measure -> cooldown
```

Only `measure` contributes to LC latency summaries. Results land under
`eval/colocation-sweep/results/<timestamp>/`.

## Outputs

| File | Purpose |
| --- | --- |
| `run.env` | Exact sweep configuration and chosen upper bounds |
| `<case>/sweep-summary.csv` | Per-rate delegated mini-colocation result roots |
| `summary.csv` | One row per case/rate with LC median/p50, p99, p999 and measured-window LC/BE active-core summary |
| `core_usage.csv` | Measured-window allocation-snapshot active-core records for both LC and BE VMs |

Each delegated rate keeps the generated mini-colocation `scenario.json`,
snapshot `manifest.json`, raw `telemetry.jsonl`, workload summaries, and runner
logs.

## Knobs

```bash
eval/colocation-sweep/run.sh --help
```

Important overrides:

- `--case memcached-tpch|webserver-tpch|tpch-x264`
- `--memcached-rates`, `--webserver-rates`, `--tpch-rates`
- `--prime-rate` for memcached/webserver clean-window priming and
  `--tpch-prime-rate` for TPC-H Q1 priming
- `--tpch-sf` and `--tpch-dataset-dir`
- `--actuation kflux|affinity`
- `--strict` to stop at the first failed rate
- `--extract-only --out-root <existing-run>` to regenerate `summary.csv` and
  `core_usage.csv`

## Independent repeated campaigns

See [the repetition workflow](../common/REPETITIONS.md) for five-run campaigns,
seeded ordering, immutable attempts, paired isolated references, resume and
analysis-only commands. Existing workload launch and reset paths are retained.
