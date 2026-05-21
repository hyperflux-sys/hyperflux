# Firecracker x264 Best-Effort Baseline

Runs the shared `x264-linux` server inside Firecracker and drives it with
`eval/x264`'s closed-loop driver. Each connection has one encode request in
flight, matching the best-effort workload model.

```bash
bench/fc-x264/run.sh
```

Useful knobs:

- `CONNECTIONS=4`
- `DURATION=10`
- `WIDTH=352 HEIGHT=288 FRAMES=8`
- `QP=26 SEARCH_RANGE=16`
- `FC_VCPUS=8 FC_CORES=0-7`

Results are written to `results/fc-x264/<timestamp>/`.
