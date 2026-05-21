# HyperFlux TPC-H Q1 Open-Loop Benchmark

Runs the FluxOS `tpch_q1` guest through Fluxion Packet networking and drives it
from the host with the same `eval/tpch` open-loop `tpch-driver` used by the
Firecracker baseline.

```bash
RATE_RPS=100 DURATION=10 CONNECTIONS=4 \
  bench/hyperflux-tpch/run.sh
```

Useful knobs:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `TPCH_DATASET_DIR` | `eval/tpch/dataset/sf-0.01` | Column-binary dataset exposed as attached dir `data` |
| `RATE_RPS` | `100` | Poisson open-loop target request rate |
| `DURATION` | `10` | Load duration in seconds |
| `CONNECTIONS` | `4` | Persistent driver TCP connections |
| `VM_MAX_CORES` | `8` | HyperFlux VM max vCPUs and Q1 workers per request |
| `VM_GUARANTEED_CORES` | `8` | Guaranteed vCPU floor for the standalone comparison |
| `VM_SPINNING_VCPUS` | `0` | Spinning floor; default keeps the no-spinning policy |
| `VM_ALLOWED_CORES` | `0-7` | VM physical-core placement |
| `VM_MEMORY_MB` | `1024` | VM memory size |
| `ACTUATION_BACKEND` | `kflux` | Fluxion actuation backend; set `affinity` for fallback-only debugging |

Results land under `results/hyperflux-tpch/<timestamp>/`, including
`driver/summary.json`, `driver/telemetry.jsonl`, Fluxion telemetry, VM metrics,
and serial output.
