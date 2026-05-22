# HyperFlux x264 Best-Effort Benchmark

Runs the shared `x264-hyperflux` FluxOS server as a best-effort VM over Packet
networking and drives it with `eval/x264`'s closed-loop driver. The encode
kernel and wire protocol are shared with the Firecracker/Linux server in
`hyperflux/apps/x264/x264-common`.

```bash
bench/hyperflux-x264/run.sh
```

Useful knobs:

- `CONNECTIONS=4`
- `DURATION=10`
- `WIDTH=352 HEIGHT=288 FRAMES=8`
- `QP=26 SEARCH_RANGE=16`
- `WORKERS=8` (defaults to `VM_MAX_CORES`)
- `VM_MAX_CORES=8 VM_GUARANTEED_CORES=1`
- `ACTUATION_BACKEND=kflux`

Results are written to `results/hyperflux-x264/<timestamp>/`.
