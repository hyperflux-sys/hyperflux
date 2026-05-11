# Packet Networking Benchmark

`eval/packet-net` is the repeatable performance harness for HyperFlux networking.
It compares:

- `host-socket`: the host socket proxy baseline.
- `packet-same-host`: two Packet VMs switched locally by Fluxion.
- `packet-af-packet`: Packet VMs through the DPDK AF_PACKET live backend.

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

`bench-packet-multiflow-profile-repeat` runs one selected vCPU/flow shape.
`bench-packet-multiflow-matrix` runs a bounded matrix such as
`1x1,2x2,4x4`, parses each `repeat-summary.json`, and writes
`matrix-summary.json` / `matrix-summary.md`. The matrix fails on Packet drops,
queued RX-dispatch fallback, excessive TX-ring-full p50/max, high throughput
coefficient of variation, or severe non-monotonic scaling.
`test-packet-multiflow-matrix` is the faster smoke version for regression runs.

Pass `--profile` directly, or use the `*-profile-repeat` Just targets, to
enable guest-side Packet progress counters. Profiling is opt-in because it
updates shared-memory counters on hot smoltcp/RX/TX paths. Profile summaries
include guest poll iterations, budget exhaustion, active-poll iterations,
RX frames consumed, TX frames published, and TX-ring-full events.

The live AF_PACKET path requires `/dev/kvm`, passwordless or cached `sudo`, and
Fluxion built with the optional `dpdk-net` feature. By default the live helper
uses the repo-local DPDK submodule at `hyperflux/deps/dpdk`; run
`just dpdk-build` to build it explicitly, or let `just bench-packet-live` build
it on demand. `HF_DPDK_PKG_CONFIG_PATH` and `PKG_CONFIG_PATH` remain available
as overrides when testing a different DPDK install. The live helper creates a
temporary `hf-pkt-host`/`hf-pkt-dpdk` veth pair and removes it on exit.
It also reserves and pins a Linux host-peer core by default so host-to-guest and
guest-to-host phases do not contend with Fluxion or VM vCPU cores; override with
`HF_PACKET_HOST_CORE`, or provide `HF_PACKET_ALLOWED_CORES` when you need a
custom core partition.
The live helper runs smoke by default; set `HF_PACKET_BENCH_SMOKE=0` when
passing explicit benchmark sizes such as the throughput-repeat Just target.
Use `bench-packet-live-profile-gate` for the full live AF_PACKET guardrail
check, or `test-packet-live-gate` for the faster regression gate. These run the
profiled split-throughput live benchmark and then validate `repeat-summary.json`
with `eval/packet-net/scripts/check-packet-summary.py`. The gate fails on Packet
drops, direct-RX fallback (`guest_rx_dispatch_*`), DPDK partial/unsent TX,
missing bottleneck verdicts, or missing/zero throughput rows. The fast smoke
gate requires zero guest TX-ring-full events. The full 64 MiB live profile gate
allows bounded TX-ring backpressure (`p50 <= 64`, `max <= 128`) because the
single-lane Packet ABI currently has a 64-slot guest TX ring; it still reports
the `network-limited` verdict in the generated gate summary.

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
