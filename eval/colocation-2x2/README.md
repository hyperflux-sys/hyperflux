# HyperFlux 2x2 Colocation Experiment

This harness runs the controlled 2 LC + 2 BE experiment:

- LC1: HyperFlux memcached, burst during `lc1_burst`
- LC2: HyperFlux webserver, burst during `lc2_burst`
- BE1: TPC-H Q1 continuous/query-barrier at SF-0.1
- BE2: HyperFlux x264 closed-loop encoder

All phases after warmup are measured. The cooldown phases use low positive
load, not zero load, so LC latency and throughput remain observable while the
allocator has time to return cores to BE work before the next LC burst.

Run from this directory or from the repo root:

```bash
eval/colocation-2x2/run.sh
```

Useful overrides:

```bash
COLOCATION_RUN_MATRIX=kflux:a eval/colocation-2x2/run.sh
COLOCATION_BOUNDED_CORES=19 eval/colocation-2x2/run.sh
COLOCATION_SNAPSHOT_ROOT=/tmp/hf-2x2 eval/colocation-2x2/run.sh
```

The run script writes a snapshot under:

```text
eval/colocation-2x2/results/colocation-2x2-full/<timestamp>/
```

Plot-ready CSVs are derived under:

```text
<snapshot>/derived/colocation-2x2/
  core_usage.csv
  app_timeseries.csv
  harvest_events.csv
  phase_windows.csv
```
