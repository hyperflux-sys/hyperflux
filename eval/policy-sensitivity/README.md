# Policy sensitivity

Measures how sensitive HyperFlux is to its three core-allocation settings. It
sweeps one setting at a time around the current code defaults:

| Axis | Default | Sweep |
|---|---:|---|
| `FLUXION_MIN_HOLD_US` | 100 us | `0 25 50 100 200 500` |
| `FLUXION_POLL_US` | 10 us | `0 5 10 20 50 100` |
| `FLUXION_COOLDOWN_MS` | 500 ms | `0 50 100 250 500 1000` |

Both LC workloads use the existing HyperFlux mini-colocation path with a TPC-H
best-effort donor and clean-window phases. The measured phase is the only phase
included in latency, throughput, core-allocation, and policy-counter summaries.

## Full Run

```bash
eval/policy-sensitivity/run.sh
```

Default output:

- `eval/policy-sensitivity/results/<timestamp>/metrics.csv`
- `eval/policy-sensitivity/results/<timestamp>/metrics-median.csv`
- `eval/policy-sensitivity/results/<timestamp>/run-manifest.csv`
- `eval/policy-sensitivity/results/<timestamp>/summary.md`

The full run has 108 trials: 2 LC workloads x 3 axes x 6 values x 3 repetitions.

## Local Smoke

```bash
eval/policy-sensitivity/run.sh --quick
```

`--quick` shortens phases and keeps only the default point on each axis. It is a
harness validation mode, not a measurement.

## Extraction Only

```bash
eval/policy-sensitivity/run.sh \
  --extract-only \
  --out-root eval/policy-sensitivity/results/<timestamp>
```
