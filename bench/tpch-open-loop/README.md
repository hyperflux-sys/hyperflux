# TPC-H Q1 Open-Loop Backend Sweep

Runs the same host open-loop `tpch-driver` against:

- `firecracker`: `bench/fc-tpch/run.sh`
- `hyperflux`: `bench/hyperflux-tpch/run.sh`

Example:

```bash
LOADS="50 100 200" DURATION=5 CONNECTIONS=4 \
  bench/tpch-open-loop/sweep.sh
```

The sweep writes `summary.csv` under `results/tpch-open-loop/<timestamp>/`.
Each per-backend run also keeps the full driver JSON summary and telemetry log.
HyperFlux runs use kFlux by default; set `ACTUATION_BACKEND=affinity` only for
fallback/debug on machines without kFlux.
