# Packet Networking Benchmark

`eval/packet-net` is the repeatable performance harness for HyperFlux networking.
It compares:

- `host-socket`: the host socket proxy baseline.
- `packet-same-host`: two Packet VMs switched locally by Fluxion.
- `packet-af-packet`: Packet VMs through the DPDK AF_PACKET live backend.

Use the `just` wrappers so output lands in the standard results layout:

```bash
just bench-packet-smoke
just bench-packet
just bench-packet-live
```

Each run writes:

- `raw_samples.jsonl`: one RTT, throughput, or zero-core sample per line.
- `summary.json`: percentile, throughput, zero-core, and Packet counter summary.
- `summary.md`: human-readable summary.
- `fluxion-info-before.json` / `fluxion-info-after.json`: daemon snapshots keyed by mode.
- `serial-<mode>-<vm_id>.log`: guest serial output captured during the run.

The live AF_PACKET path requires `/dev/kvm`, passwordless or cached `sudo`, and
`PKG_CONFIG_PATH` pointing at `libdpdk.pc` (default:
`/opt/mellanox/dpdk/lib/x86_64-linux-gnu/pkgconfig`). It creates a temporary
`hf-pkt-host`/`hf-pkt-dpdk` veth pair and removes it on exit.
