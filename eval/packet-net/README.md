# Packet Networking Benchmark

`eval/packet-net` is the repeatable performance harness for HyperFlux networking.
It compares Packet paths only:

- `packet-same-host`: two Packet VMs switched locally by Fluxion.
- `packet-af-packet`: Packet VMs through the DPDK AF_PACKET live backend.
- `packet-dpdk-pci`: Packet VMs through a physical DPDK PCI PMD such as
  Mellanox/NVIDIA mlx5.

Use the `just` wrappers so output lands in the standard results layout:

```bash
just bench-packet-smoke
just bench-packet-repeat
just bench-packet-throughput-repeat
just bench-packet-profile-repeat
just bench-packet-multiflow-profile-repeat
just bench-packet-multiflow-matrix
just test-packet-multiflow-matrix
just bench-packet
just bench-packet-live
just bench-packet-live-repeat
just bench-packet-live-throughput-repeat
just bench-packet-live-profile-repeat
just bench-packet-live-profile-gate
just test-packet-live-gate
just bench-packet-mlx5-live
just bench-packet-mlx5-live-profile-repeat
just bench-packet-mlx5-live-profile-gate
just test-packet-mlx5-live-gate
```

Throughput-oriented wrappers run release host binaries by default. Smoke
wrappers keep the faster debug build path for quick development checks.

Each run writes:

- `raw_samples.jsonl`: one RTT, throughput, or zero-core sample per line.
- `summary.json`: percentile, throughput, zero-core, and Packet counter summary.
- `summary.md`: human-readable summary.
- `fluxion-info-before.json` / `fluxion-info-after.json`: daemon snapshots keyed by mode.
- `serial-<mode>-<vm_id>.log`: guest serial output captured during the run.

The benchmark has two throughput phases. `upload` measures sender-to-receiver
completion and includes the receiver's upload ACK. `download` measures the
client's validated receive path. Repeated runs (`--repeat N`, or the repeat
Just targets) write child `repeat-XX/` runs plus `repeat-summary.json` and
`repeat-summary.md` with min/p50/p90/max aggregates for throughput, zero-core
latency, PacketService counters, active-vCPU wake suppression, zero-core wake
demand, and DPDK burst counters.

Throughput chunks default to Caladan's `TCP_WIN` (`0x1ffff` bytes) and are capped
there so the standard same-host comparison exercises Caladan-sized TCP
window-budget sends. The guest peers keep RTT payloads on the old 16 KiB
stack-buffer path, and callers can still pass `--chunk-size 16384` when they
intentionally want the legacy chunk-shape diagnostic.

Summaries include a compact `bottleneck_verdict`:

- `clean`: Packet guardrails were clean; use the workload gate to decide whether
  to stop optimizing.
- `network-limited`: Packet drops, guest TX-ring-full, or DPDK partial/unsent TX
  were observed.
- `host-limited`: host-side peer I/O is below the synthetic warning floor while
  Packet/guest counters are clean.
- `guest-runtime-limited`: Packet/DPDK counters are clean but guest Packet
  progress counters point at runtime cadence.

Pass `--split-throughput` to run upload and download as separate benchmark
sessions. This is mainly for AF_PACKET profiling: it gives independent
phase-level PacketService, DPDK, and guest profile deltas for the two host-facing
directions instead of one combined upload+download counter window. The
`bench-packet-live-profile-repeat` wrapper enables this split by default.

For multi-shard same-host validation, use:

```bash
just bench-packet-multiflow-profile-repeat 3 67108864 4 4
just bench-packet-multiflow-matrix
just test-packet-multiflow-matrix
```

`bench-packet-multiflow-profile-repeat` runs one selected vCPU/flow shape with
the same Caladan-window chunk and LC scheduler surface as the matrix wrapper.
`bench-packet-multiflow-matrix` runs a bounded production-mode matrix such as
`1x1,2x2,4x4`, parses each `repeat-summary.json`, and writes
`matrix-summary.json` / `matrix-summary.md`, including whether guest Packet
profiling was enabled. Production-mode matrices keep guest Packet profiling
disabled so throughput is not distorted by diagnostic counter updates. The
matrix fails on Packet drops, queued RX-dispatch fallback, excessive
TX-ring-full p50/max, high throughput coefficient of variation, or severe
non-monotonic scaling. `test-packet-multiflow-matrix` is the faster smoke
version for regression runs and adds a conservative p50 throughput floor.

The same-host matrix defaults to the settings of a Caladan LC runtime:
`runtime_priority lc`, `runtime_guaranteed_kthreads=N`, and
`runtime_spinning_kthreads=N`. Omitted `--packet-guaranteed-vcpus` and
`--packet-spinning-vcpus` therefore both mean the current case's vCPU count.
For zero-spin A/Bs or Caladan BE runs, set `--packet-priority`,
`--packet-guaranteed-vcpus`, and `--packet-spinning-vcpus` explicitly, for
example `--packet-priority best-effort --packet-guaranteed-vcpus 0
--packet-spinning-vcpus 0` when matching BE configs with no guaranteed or
spinning kthreads. `spinning_vcpus` is separate from Packet resident-hold or
idle-poll windows.

Packet same-host runs use Fluxion's Caladan-style TX active-lane hints by
default, so the host drains only lanes that FluxOS marked after publishing TX
descriptors. Set `FLUXION_PACKET_TX_ACTIVE_HINTS=0` only for A/B runs against
the older full-lane-scan behavior.

Pass `--profile` directly, or use the `*-profile-repeat` Just targets, to
enable guest-side Packet progress counters. Profiling is opt-in because it
updates shared-memory counters on hot smoltcp/RX/TX paths. Profile summaries
include guest poll iterations, budget exhaustion, active-poll iterations,
RX frames consumed, TX frames published, and TX-ring-full events.

For intermittent same-host transfer stalls, enable guest benchmark progress
tracing without enabling Packet profile counters:

```bash
HF_NET_BENCH_TRACE_PROGRESS=1 \
HF_NET_BENCH_TRACE_EVERY=2097152 \
python3 eval/packet-net/scripts/run-multiflow-matrix.py \
  --repeat 3 --bulk-bytes 8388608 --cases 4x4 --skip-scale-check \
  --out results/packet-net/$(date -u +%F)/diag-trace-4x4
```

The harness forwards `HF_NET_BENCH_TRACE_PROGRESS` and
`HF_NET_BENCH_TRACE_EVERY` to `net_bench_client` and `net_bench_server`. The
guest serial logs then show per-connection/session bulk start, upload/download
phase transitions, and byte progress. Keep this off for production throughput
gates because serial tracing perturbs timing.

The live AF_PACKET path requires `/dev/kvm`, passwordless or cached `sudo`, and
Fluxion built with the optional `dpdk-net` feature. By default the live helper
uses the repo-local DPDK submodule at `hyperflux/deps/dpdk`; run
`just dpdk-build` to build it explicitly, or let `just bench-packet-live` build
it on demand. The live helpers intentionally ignore host DPDK installs and use
the self-contained repo-local build. The live helper creates a
temporary `hf-pkt-host`/`hf-pkt-dpdk` veth pair and removes it on exit.
It also reserves and pins a Linux host-peer core by default so host-to-guest and
guest-to-host phases do not contend with Fluxion or VM vCPU cores; override with
`HF_PACKET_HOST_CORE`, or provide `HF_PACKET_ALLOWED_CORES` when you need a
custom core partition.
The live helper runs smoke by default; set `HF_PACKET_BENCH_SMOKE=0` when
passing explicit benchmark sizes such as the throughput-repeat Just target.
Use `test-packet-live-gate` for the faster production-mode AF_PACKET regression
gate, or `bench-packet-live-profile-gate` for the full diagnostic AF_PACKET
guardrail check with guest profiling enabled. Both run split-throughput live
benchmarks and then validate `repeat-summary.json` with
`eval/packet-net/scripts/check-packet-summary.py`. The gate fails on Packet
drops, direct-RX fallback (`guest_rx_dispatch_*`), DPDK partial/unsent TX,
missing bottleneck verdicts, `network-limited` or `host-limited` classifications,
missing/zero throughput rows, p50 throughput below 125 MiB/s, or Packet VM
snapshots that are missing explicit normal-MTU evidence or report jumbo
enabled/effective MTU above 1500. The benchmark driver also rejects default gate
runs unless Fluxion reports `mtu=max_mtu=1500` and exactly one RX/TX queue;
`summary.json` records the same proof in `dpdk_backends`, and the gate requires
it. The fast smoke gate keeps guest profiling off and requires zero guest
TX-ring-full events. The full 64 MiB live profile gate allows bounded TX-ring
backpressure (`p50 <= 64`, `max <= 128`) because the single-lane Packet ABI
currently has a 64-slot guest TX ring and keeps its stricter 150 MiB/s
diagnostic throughput floor; it still reports the `network-limited` verdict in
the generated gate summary.

Jumbo MTU is opt-in on the same host-side/copy-based DPDK path, not a direct
path. Set both `HF_PACKET_DPDK_MTU` and `HF_PACKET_VM_MTU` to the requested
MTU, for example `9000`, and use `--require-dpdk-mtu 9000
--require-packet-mtu 9000` when validating a jumbo summary. The AF_PACKET and
mlx5 wrappers also set the Linux peer link MTU for full runs and restore it on
exit.

The physical mlx5 path uses `packet-dpdk-pci` and the same benchmark summary
format. It requires a Linux peer interface on the same L2 as the DPDK NIC:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enp111s0f1 \
just test-packet-mlx5-live
```

The correctness helper runs the one-VM physical smoke proof first, then the
multi-VM MAC-demux/local-switching/external-forwarding live test. After that,
run the benchmark harness:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enp111s0f1 \
just bench-packet-mlx5-live
```

For a two-machine direct-link lab, use `HF_PACKET_REMOTE_PEER` instead of
`HF_PACKET_HOST_IFACE`. The mlx5 correctness and benchmark wrappers add
`10.77.0.1/24` temporarily to `HF_PACKET_REMOTE_IFACE` (default `ens1np0`) over
SSH and remove the temporary address on exit. The benchmark wrapper also copies
the freshly built `packet-net-bench` binary to `/tmp` on the remote host and
runs its hidden Rust host-peer mode there; set `HF_PACKET_REMOTE_BENCH_BIN` to
reuse a preinstalled helper.

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_REMOTE_PEER=peer-host \
HF_PACKET_REMOTE_IFACE=ens1np0 \
HF_PACKET_ALLOW_CONFIGURED_PCI=1 \
HF_PACKET_MANAGE_HUGEPAGES=1 \
just bench-packet-mlx5-live
```

The wrapper fails closed if the PCI function or host peer carries a default
route, if the PCI netdev has IPv4 addresses, or if the host peer is already
configured outside the benchmark subnet. The explicit overrides are
`HF_PACKET_ALLOW_DEFAULT_ROUTE_IFACE=1`,
`HF_PACKET_ALLOW_DEFAULT_ROUTE_PCI=1`,
`HF_PACKET_ALLOW_CONFIGURED_HOST_IFACE=1`, and
`HF_PACKET_ALLOW_CONFIGURED_PCI=1`. Run the non-mutating preflight first when
setting up a lab host:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enp111s0f1 \
just bench-packet-mlx5-live-preflight
```

The preflight checks interface safety and local AF_PACKET/mlx5 DPDK artifacts
without adding addresses, firewall rules, offload changes, builds, or VMs. The
physical PCI path uses real 2MiB hugepages; reserve them before the run or set
`HF_PACKET_MANAGE_HUGEPAGES=1` to let the wrapper temporarily raise
`nr_hugepages` and restore it on exit. When both the host peer and PCI netdev
already have IPv4 addresses, the wrapper sends a raw ARP probe from the peer to
the PCI netdev during preflight/full setup. A probe failure means the selected
peer is not on the same physical L2/VLAN as the DPDK NIC; use
`HF_PACKET_SKIP_L2_PROBE=1` only when this current-host probe is not meaningful
for the setup. If a live run still times out with `Info.dpdk.rx_frames == 0`,
the selected peer is not delivering ARP/SYN frames to the DPDK NIC, so check
physical L2/VLAN wiring and `HF_PACKET_HOST_IFACE` before debugging Packet or
FluxOS. Fluxion also reports DPDK ethdev hardware counters such as
`eth_rx_missed`, `eth_rx_errors`, `eth_rx_nombuf`, and `eth_tx_errors`; the
profile gate treats nonzero values as network-limited because they indicate
PMD/NIC-level drops or errors rather than guest behavior. Use
`test-packet-mlx5-live-gate` for fast production-mode physical-NIC regression
checks, or the mlx5 profile gate for repeatable diagnostic Packet/DPDK
guardrails:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enp111s0f1 \
just bench-packet-mlx5-live-profile-gate
```

To check Packet networking under a bounded colocation workload, run:

```bash
just run-colocation-pattern-c
just run-colocation-pattern-a-packet-gate
```

That wrapper starts an external Fluxion with AF_PACKET, boots the short
colocation workload with Packet VM IPs (`10.77.0.40+` by default), enables guest
Packet profiling, runs `snapshot-derive`/`colocation-evaluate`, and writes
`derived/packet-net-workload-verdict.json` into the scenario snapshot.
The workload gate uses a bounded core pool by default
(`COLOCATION_CORE_POLICY=bounded`, `COLOCATION_BOUNDED_CORES=14`)
so LC burst pressure has to exercise real core transfers instead of absorbing
idle host-wide cores. Set `COLOCATION_CORE_POLICY=host-wide` or provide
`COLOCATION_ALLOWED_CORES` explicitly for exploratory runs.
`run-colocation-pattern-a-packet-gate` does the same with LC Pattern A. It runs
the `affinity:a` short scenario through the same external AF_PACKET path and
then validates `summary.json` with
`eval/scenarios/scripts/check-colocation-packet-gate.py`. That gate requires the
hard Packet networking symptoms to be absent and records the colocation verdict as
diagnostic context. Non-network diagnostic classifications such as
`guest-runtime-limited` remain visible in the generated
`colocation-packet-gate.json` / `.md` without being treated as Packet
correctness failures. Use `run-colocation short` when the strict colocation policy
gate is the target.
