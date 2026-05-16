# Firecracker Memcached Baseline

This benchmark runs upstream memcached inside a Firecracker microVM and drives it
from the host with the shared `eval/memcached` binary-protocol generator. It is
intended as the VM-isolated Linux baseline between bare-metal upstream
memcached and the HyperFlux-native memcached guest.

The lane does not modify `deps/memcached`. It builds upstream through
`eval/memcached/scripts/build-upstream.sh`, packages the resulting host-linked
binary plus dynamic libraries into an ext4 rootfs, boots Firecracker with one
TAP interface, and runs `memcached-driver` against the guest IP.

## Dependency Check

```bash
bench/fc-memcached/install-deps.sh --check
```

To install host packages on Ubuntu/Debian:

```bash
bench/fc-memcached/install-deps.sh --install
```

Firecracker assets default to:

- `bench/firecracker-assets/bin/firecracker`
- `bench/firecracker-assets/vmlinux`

Set `FIRECRACKER_BIN` or `FIRECRACKER_KERNEL` to override them.

## Run

```bash
bench/fc-memcached/run.sh
```

Canonical comparison knobs match the Linux and HyperFlux memcached lanes:

```bash
FC_VCPUS=8 \
FC_CORES=0-10 \
DRIVER_AFFINITY_CORES=12-15 \
RATE_RPS=64000 \
DURATION=30 \
CONNECTIONS=8 \
PIPELINE_WINDOW=1 \
bench/fc-memcached/run.sh
```

`FC_CORES` pins the Firecracker process. For a closer match to HyperFlux runs
that reserve separate service/control cores, use `FC_CORES=0-10` for an
8-vCPU VM so Firecracker's VMM/device work is not forced to compete only with
the 8 vCPU cores. The runner also supports optional per-thread affinity:

```bash
FC_CORES=0-10 \
FC_VCPU_CORES=0-7 \
FC_SERVICE_CORES=8-10 \
bench/fc-memcached/run.sh
```

Outputs are written under `results/fc-memcached/<timestamp>/`:

- `driver/summary.json`
- `driver/raw/latency.csv`
- `firecracker.json`
- `serial.log`
- `firecracker.stderr.log`
- `run.env`

## Guest Loopback Mode

Set `FC_GUEST_LOOPBACK=1` to package `memcached-driver` into the guest and run
both load generation and upstream memcached over guest `127.0.0.1`. This removes
the host TAP/virtio-net data path from the measured RTT. The runner still creates
the TAP device for the Firecracker network device, but the benchmark traffic does
not use it.

For an 8-vCPU memcached server plus four dedicated load-generator vCPUs:

```bash
FC_GUEST_LOOPBACK=1 \
FC_MEMORY_MB=4096 \
FC_MEMCACHED_ROOTFS_MB=1024 \
FC_VCPUS=12 \
THREADS=8 \
FC_CORES=16-29 \
FC_VCPU_CORES=16-27 \
FC_SERVICE_CORES=28-29 \
GUEST_MEMCACHED_CPUS=0-7 \
GUEST_DRIVER_CPUS=8-11 \
CONNECTIONS=16 \
PIPELINE_WINDOW=1 \
RATE_RPS=100000 \
DURATION=30 \
bench/fc-memcached/run.sh
```

`GUEST_MEMCACHED_CPUS` and `GUEST_DRIVER_CPUS` are guest CPU IDs. They map onto
physical cores through `FC_VCPU_CORES`; in the example above, memcached runs on
physical cores 16-23 and the load generator runs on physical cores 24-27.
Guest-loopback summaries and raw latency CSVs are extracted from the writable
rootfs with `debugfs` after the guest halts.

## Networking

The runner creates a private host-only TAP link:

- host: `172.31.250.1/30`
- guest: `172.31.250.2/30`
- interface: `TAP_NAME=fcmc$(id -u)`

No NAT or external network is required for the benchmark. The TAP device is
deleted on exit.

By default, `run.sh` uses this fixed TAP profile:

- `TAP_TUNING_PRESET=frozen`
- `TAP_TXQUEUELEN=default`
- `TAP_QDISC=fq_codel`
- `TAP_ETHTOOL_FEATURES="gro off gso off tso off rx off tx off"`

Use `TAP_TUNING_PRESET=stock` to leave the host TAP qdisc/offload defaults
untouched. Use `TAP_TUNING_PRESET=custom` when sweeping individual TAP knobs.

## Calibration

Run a small concurrency sweep with:

```bash
bench/fc-memcached/calibrate.sh
```

Useful overrides:

- `FC_CAL_RATES=64000,100000`
- `FC_CAL_PIPELINES=1,4,8,16`
- `FC_CAL_DURATION=10`
- `FC_CAL_CONNECTIONS=8`
- `FC_CORES=0-10`
- `DRIVER_AFFINITY_CORES=12-15`

The script writes `calibration.csv` plus one normal run directory per case
under `results/fc-memcached-calibration/<timestamp>/`.

## TAP Tuning

The runner records TAP state in each result directory:

- `tap-link-before.txt` / `tap-link-after.txt`
- `tap-qdisc-before.txt` / `tap-qdisc-after.txt`
- `tap-ethtool-before.txt` / `tap-ethtool-after.txt`

Available knobs:

- `TAP_TUNING_PRESET=frozen|stock|custom`
- `TAP_TXQUEUELEN=default|1000|5000|...`
- `TAP_QDISC=default|fq|fq_codel|...`
- `TAP_ETHTOOL_FEATURES="gro off gso off tso off rx off tx off"`
- `TAP_ETHTOOL_STRICT=0|1`

Run the bounded tuning sweep with:

```bash
bench/fc-memcached/tune-network.sh
```

It writes `network-tuning.csv` plus per-case run artifacts under
`results/fc-memcached-network-tuning/<timestamp>/`.
