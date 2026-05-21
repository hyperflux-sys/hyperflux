# Firecracker TPC-H Q1 Open-Loop Baseline

Runs the shared Linux/Firecracker TPC-H Q1 server in a Firecracker VM and drives
it from the host with `eval/tpch`'s open-loop `tpch-driver`.

```bash
RATE_RPS=100 DURATION=10 CONNECTIONS=4 \
  bench/fc-tpch/run.sh
```

Useful knobs:

| Variable | Default | Meaning |
| --- | ---: | --- |
| `TPCH_DATASET_DIR` | `eval/tpch/dataset/sf-0.01` | Column-binary dataset copied into the rootfs as `/data` |
| `RATE_RPS` | `100` | Poisson open-loop target request rate |
| `DURATION` | `10` | Load duration in seconds |
| `CONNECTIONS` | `4` | Persistent driver TCP connections |
| `FC_VCPUS` | `8` | Firecracker vCPU count |
| `WORKERS` | `$FC_VCPUS` | Q1 worker threads spawned per request |
| `FC_CORES` | `0-7` | CPU mask for the Firecracker process |
| `FC_VCPU_CORES` | unset | Optional per-vCPU thread pin list |
| `FC_REBUILD_ROOTFS` | `1` | Rebuild the rootfs before each run |

Results land under `results/fc-tpch/<timestamp>/`, including
`driver/summary.json`, `driver/telemetry.jsonl`, the Firecracker config, and
serial logs.
