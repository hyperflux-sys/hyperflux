# HyperFlux Memcached Local-Switch Benchmark

This benchmark runs two HyperFlux VMs on Packet same-host switching:

- server VM: `memcached_hyperflux`, default `10.77.0.40`, 8 max/guaranteed/spinning vCPUs
- loadgen VM: `memcached_loadgen_hyperflux`, default `10.77.0.41`, 4 max/guaranteed/spinning vCPUs

The load generator uses the same shared YCSB operation generator, Zipf key
selection, Poisson pacing, warmup semantics, and summary writer as the host
`memcached-driver`. The measured request stream is VM-to-VM. The host only
participates in Packet setup and in the post-run drain on port `11212`.

## Run

```bash
RATE_RPS=64000 \
SERVER_ALLOWED_CORES=16-23 \
LOADGEN_ALLOWED_CORES=24-27 \
bench/memcached-hyperflux-local-switch/run.sh
```

Useful knobs:

- `RATE_RPS`: offered load, typically `64000` or `100000`
- `DURATION`: measured seconds
- `CONNECTIONS`: loadgen guest connections, default `16`
- `SERVER_ALLOWED_CORES`: server placement set, default `16-23`
- `LOADGEN_ALLOWED_CORES`: loadgen placement set, default `24-27`
- `FLUXION_SERVICE_CORES`: optional `taskset` set for Fluxion
- `SERVER_MAX_CORES`, `SERVER_GUARANTEED_CORES`, `SERVER_SPINNING_VCPUS`
- `LOADGEN_CORES` or the explicit `LOADGEN_MAX_CORES`,
  `LOADGEN_GUARANTEED_CORES`, `LOADGEN_SPINNING_VCPUS`
- `FLUXION_PACKET_ACTIVE_RX_KICK` and `FLUXION_PACKET_HALTED_RX_KICK`
  default to `0`; Packet progress is scheduler/softirq-driven by default.

Outputs are written under `results/memcached-hyperflux-local-switch/<timestamp>/`.
The host drain tool writes the driver-compatible `driver/summary.json` and
`driver/raw/latency.csv`.
