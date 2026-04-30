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
just bench-packet
just bench-packet-live
just bench-packet-live-repeat
just bench-packet-live-throughput-repeat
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
latency, PacketService counters, and DPDK burst counters.

The live AF_PACKET path requires `/dev/kvm`, passwordless or cached `sudo`, and
Fluxion built with the optional `dpdk-net` feature. By default the live helper
uses the repo-local DPDK submodule at `hyperflux/deps/dpdk`; run
`just dpdk-build` to build it explicitly, or let `just bench-packet-live` build
it on demand. `HF_DPDK_PKG_CONFIG_PATH` and `PKG_CONFIG_PATH` remain available
as overrides when testing a different DPDK install. The live helper creates a
temporary `hf-pkt-host`/`hf-pkt-dpdk` veth pair and removes it on exit.
The live helper runs smoke by default; set `HF_PACKET_BENCH_SMOKE=0` when
passing explicit benchmark sizes such as the throughput-repeat Just target.
