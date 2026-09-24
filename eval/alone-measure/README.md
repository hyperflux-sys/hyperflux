# Alone Measure Harness

This harness measures the LC applications alone, with no colocated BE VM, using
the existing `bench/mini-colocation` `hyperflux-alone` mode.

## Matrix

| App | Default offered loads | LC shape |
| --- | --- | --- |
| `memcached` | 10K-100K ops/s | guaranteed 8 cores, max 8 vCPUs |
| `webserver` | 10K-70K req/s, step 10K | guaranteed 8 cores, max 8 vCPUs |
| `tpch` | 50-500 queries/s, step 50 | guaranteed 8 cores, max 8 vCPUs |

Each app/load is run twice:

| Setting | Meaning |
| --- | --- |
| `nospin` | `guaranteed_cores=8`, `spinning_vcpus=0` |
| `spin8` | `guaranteed_cores=8`, `spinning_vcpus=8` |

TPC-H defaults to SF-0.1. If the dataset is missing, the harness generates it
under `eval/tpch/dataset/sf-0.1/`.

## Run

```bash
eval/alone-measure/run.sh
```

Useful smoke:

```bash
eval/alone-measure/run.sh \
  --memcached-rates "10000" \
  --webserver-rates "10000" \
  --tpch-rates "10" \
  --measure 5
```

Run one cell:

```bash
eval/alone-measure/run.sh --app memcached --setting spin8 --memcached-rates "50000"
```

The harness uses clean windows:

```text
prime -> drain -> measure -> cooldown
```

Only `measure` contributes to the latency summaries.

## Outputs

Results land under `eval/alone-measure/results/<timestamp>/`.

| File | Purpose |
| --- | --- |
| `run.env` | Exact sweep configuration |
| `<app>/<setting>/sweep-summary.csv` | Per-rate delegated `mini-colocation` result roots |
| `summary.csv` | One row per app/setting/rate with p50, p99, p999 latency and LC active-core summary |
| `core_usage.csv` | Measured-window allocation snapshots for the LC VM |

Each delegated rate keeps the generated `scenario.json`, snapshot
`manifest.json`, raw telemetry, workload `summary.json`, and runner logs.

Regenerate derived CSVs from an existing run:

```bash
eval/alone-measure/run.sh --extract-only --out-root eval/alone-measure/results/<timestamp>
```

## Independent repeated campaigns

See [the repetition workflow](../common/REPETITIONS.md) for five-run campaigns,
seeded ordering, immutable attempts, paired isolated references, resume and
analysis-only commands. Existing workload launch and reset paths are retained.
