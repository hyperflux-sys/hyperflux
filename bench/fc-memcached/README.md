# Firecracker Memcached Baseline

This benchmark runs memcached inside Firecracker microVMs and drives it
with the shared `eval/memcached` binary-protocol generator. The
HyperFlux local-switch comparator is the two-VM mode in `run-two-vm.sh`: one
Firecracker VM runs memcached and a second Firecracker VM runs the load
generator.

`MEMCACHED_SERVER=ours` runs the server of the HyperFlux guest, built for Linux,
instead of stock memcached. `MEMCACHED_SERVER_MODEL=thread|epoll` sets how it
handles connections. The timing settings below apply to both servers; ours has no
`socket` time and uses the kernel's for it.

By default this lane builds the local `deps/memcached` checkout through
`eval/memcached/scripts/build-upstream.sh`, packages the resulting host-linked
binary plus dynamic libraries into an ext4 rootfs, and boots Firecracker with
TAP networking. `run.sh` is the one-server-VM lane driven from the host;
`run-two-vm.sh` is the VM-to-VM lane.

The Firecracker scripts enable `MEMCACHED_BINARY_RESPONSE_TIMING=1` by default
inside the guest. That adds binary-protocol timing extras compatible with the
shared driver:

- `server_rx_ready_*`: guest socket-readiness timestamp
- `server_recv_done_*`: full request available in memcached
- `server_exec_*`: memcached handler execution
- `server_reply_start_*`: just before memcached invokes `sendmsg`

`SERVER_TIMING_RX_SOURCE=kernel` is the default. It boots a patched Firecracker
guest kernel that stamps the Linux socket timestamp in `sock_def_readable()`;
memcached reads that timestamp before `recv()`, so `server_rx_ready_*` starts at
the guest-kernel read-ready wakeup point instead of at userspace handler entry.
The runner builds `bench/firecracker-assets/vmlinux-memcached-timing` on demand
with `bench/firecracker-assets/build-memcached-timing-kernel.sh`.

For diagnostics, `SERVER_TIMING_RX_SOURCE=event` stamps the request at libevent
delivery, and `SERVER_TIMING_RX_SOURCE=socket` reads the `SIOCGSTAMPNS` packet
timestamp after the read.

Firecracker reports these fields as nanoseconds by passing
`--server-tsc-khz 1000000` to the driver. Set `SERVER_TIMING=0` to disable the
extension for compatibility checks.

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
- `bench/firecracker-assets/vmlinux-memcached-timing` for kernel-internal
  memcached timing
- `bench/firecracker-assets/vmlinux` for non-kernel timing modes

Set `FIRECRACKER_BIN` or `FIRECRACKER_KERNEL` to override them.

## Timing Validation

Run the reproducible timing check with:

```bash
bench/fc-memcached/validate-server-timing.sh
```

It boots a short Firecracker memcached run, then verifies
`server_timing_samples`, `server_rx_ready_timing_samples`, and the raw latency
CSV all contain one nonzero guest timing sample per measured request.
Set `VALIDATE_TWO_VM=1` to include the VM-to-VM load-generator path.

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

## Two-VM Firecracker Mode

Use this mode for comparisons against HyperFlux two-VM local-switch results.
It boots two independent Firecracker VMs on a private host bridge:

- server VM: memcached, default IP `172.31.251.2`
- loadgen VM: `memcached-driver`, default IP `172.31.251.3`
- host bridge: `172.31.251.1/24`

Default host-core placement avoids server/loadgen overlap:

- server vCPUs: host CPUs `16-23`
- loadgen vCPUs: host CPUs `24-27`
- Firecracker service threads: host CPUs `8-11`

Example:

```bash
RATE_RPS=100000 \
DURATION=30 \
CONNECTIONS=16 \
PIPELINE_WINDOW=1 \
bench/fc-memcached/run-two-vm.sh
```

Useful overrides:

- `SERVER_FC_VCPUS`, `SERVER_FC_VCPU_CORES`, `SERVER_FC_SERVICE_CORES`
- `LOADGEN_FC_VCPUS`, `LOADGEN_FC_VCPU_CORES`, `LOADGEN_FC_SERVICE_CORES`
- `SERVER_IP`, `LOADGEN_IP`, `BRIDGE_NAME`, `SERVER_TAP`, `LOADGEN_TAP`
- `RATE_RPS`, `DURATION`, `CONNECTIONS`, `PIPELINE_WINDOW`
- `FC_INSTALL_BRIDGE_FORWARD_RULES=0` to skip temporary `iptables`
  forwarding rules when the host bridge is already allowed to forward

Outputs are written under `results/fc-memcached-two-vm/<timestamp>/`:

- `driver/summary.json`
- `driver/raw/latency.csv`
- `server-firecracker.json`
- `loadgen-firecracker.json`
- `server-serial.log`
- `loadgen-serial.log`
- `run.env`

## Guest Loopback Mode

Set `FC_GUEST_LOOPBACK=1` to package `memcached-driver` into the guest and run
both load generation and upstream memcached over guest `127.0.0.1`. This removes
the host TAP/virtio-net data path from the measured RTT. The runner still creates
the TAP device for the Firecracker network device, but the benchmark traffic does
not use it.

Guest loopback is a single-VM best-case control only. It is not a valid
two-VM Firecracker baseline for HyperFlux local-switch experiments because the
load generator and memcached do not cross a VM boundary.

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

Run the sweep on your own machine before you change the profile. The best setting
depends on the kernel, the load and the number of connections.

To measure time inside the guest, from a readable socket to the reply, use the
`server_rx_ready_to_reply_start_*` fields in the summaries.
