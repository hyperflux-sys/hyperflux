# Packet routing and DPDK operations

Consult this reference when changing PacketService batching/routing or preparing
a live Packet/DPDK run. Commands using `just` run from the repository root.



`dpdk-net` is optional. Default Fluxion builds do not require DPDK. When the
feature is enabled, `build.rs` resolves `libdpdk.pc` only from the repo-local
DPDK build at `hyperflux/deps/dpdk/build`. DPDK packet backends are linked from
the required repo-local static PMD archives, Caladan-style, so operators should
not point `PKG_CONFIG_PATH` at a host DPDK install. Fluxion passes a
process-specific DPDK EAL `--file-prefix=hyperflux-<pid>` so stale or concurrent
DPDK primary-process state does not collide on `/var/run/dpdk/rte/config`.

Supported external Packet backends:
- `--dpdk-af-packet-iface IFACE`: Linux-interface smoke/live path using the
  DPDK AF_PACKET PMD. Default RX/TX descriptors: 1024.
- `--dpdk-pci-addr PCI_ADDR`: physical PCI PMD path for Mellanox/NVIDIA mlx5
  poll-mode runs. Fluxion passes `-a PCI_ADDR,class=eth` unless `PCI_ADDR`
  already contains explicit DPDK devargs. Default RX/TX descriptors: 2048.

Both modes use one RX queue and one TX queue today, exposed as
`Info.dpdk.rx_queues == 1` and `Info.dpdk.tx_queues == 1`. The production path
is host-side, Caladan-iokernel-style: guest Packet frames still pass through
Fluxion, not through a guest direct path. RX borrows contiguous DPDK mbuf data
only for the synchronous PacketService callback before freeing mbufs; valid
non-contiguous mbufs copy into a per-burst scratch slot and are counted under
`rx_scratch_copied_*`. The VM RX boundary remains an explicit copy into Packet
shared memory. Normal PacketService RX delivery uses the VMM's lossless
`try_push_packet_rx_batch_to_lane()` path: ring-full suffix frames are copied
into Fluxion retry storage, while invalid/oversized frames are still
drop-accounted. The backend defaults to normal MTU (`NET_DEFAULT_MTU`, 1500).
Set `--dpdk-mtu N` to start the DPDK backend with a larger ethdev MTU and larger
mbuf data room; Packet VMs must also request the matching MTU
(`VmNetConfig.mtu`, or `HF_PACKET_VM_MTU` in the packet-net harness). Fluxion
admits a Packet VM only when its effective MTU is within the active DPDK backend
limit. `Info.dpdk.frame_capacity`,
`Info.packet_vms[*].effective_mtu`, and `Info.packet_vms[*].packet_buf_size`
are the observable evidence for jumbo runs.
`Info.dpdk` also includes DPDK ethdev hardware counters
(`eth_rx_missed`, `eth_rx_errors`, `eth_rx_nombuf`, `eth_tx_errors`,
packets/bytes) alongside Fluxion's software burst/copy counters, including
`rx_borrowed_*` and `rx_scratch_copied_*` for distinguishing the borrowed RX
path from fallback scratch-copy behavior. DPDK TX still copies into mbufs, but
the Rust-side `DpdkFrameRef` burst staging is fixed inline storage rather than
heap-backed `Vec` state. Treat nonzero hardware drop/error counters as
PMD/NIC-level evidence when debugging physical mlx5 runs.

PacketService flow steering is software-only and host-owned. Fluxion validates
guest flow-hash hints by recomputing the TCP hash before using them, learns
bounded per-VM flow-to-lane state from initial SYNs, and also installs a bounded
lane entry for a validated non-SYN hint after choosing the fallback lane. Unknown
non-SYN packets without a valid hint still use stable hash fallback without
allocating flow state. A small direct hint cache fronts the bounded flow map for
the hot path. Preserve the rule that guest hints are optimization hints, not
routing authority, and flow churn must remain bounded and visible through
`flow_state_evictions`.
PacketService also accepts Caladan-style descriptor-carried destination IPv4
hints from FluxOS Packet TX descriptors. The hint is default-on and only replaces
host frame parsing for target lookup: Fluxion still uses its host-owned IP
registry, rejects self-targets, and validates that the frame destination MAC
matches the registered target VM MAC before treating the packet as same-host.
Malformed frames or bad hints fall back to normal MAC/external routing. The
older default-off local IPv4 frame-parsing classifier was removed after
measurement; do not reintroduce frame-parsing target classification without a
new guarded 2x2/4x4 matrix.
Same-host local switching groups frames by target VM during the first
classification pass, preserving flow-hash hints for RX lane steering and
avoiding per-target rescans of mixed-target batches. The active-hint local path
uses retained-source leases for retained Packet TX buffers: the VMM advances the
source descriptor tail before Fluxion routing, Fluxion routes after dropping the
source backend lock, and retained host-release tokens are published only after
target copy/external enqueue finishes. If the source reaches a ring-backed
non-retained frame, the lease path stops before that descriptor and falls back to
the synchronous borrowed drain. The default active-hint drain can still deliver a
borrowed TX batch containing frames from multiple source lanes; when that
happens PacketService publishes TX-space progress for every valid `queue_id`
lane represented in the batch after the VMM callback returns. For retained TX
descriptors with the host-release hint, the VMM also publishes the source VM's
retained-TX release bit after the same callback returns; descriptor tail
advancement may happen earlier, but retained-buffer reuse does not. The VM RX
boundary remains an explicit copy into Packet shared memory. Trusted same-host
local RX descriptors are always marked checksum-unnecessary. This flag is a
descriptor property, not a route selector: retained active-hint
local routing must continue using the 64-frame lane-slice batcher while carrying
the constant RX flags through direct and fallback local target delivery. Packet
RX progress publication is edge-style per lane: successful host delivery
requests Packet RX progress when a lane transitions from empty to nonempty,
while duplicate publications to an already-nonempty lane are suppressed and
counted.
The retained active-lane drain uses the remaining 64-frame PacketService host
burst budget, not the caller's per-VM poll budget. Re-capping productive
retained lanes by `budget_per_vm` reintroduces the 2x2 fixed-cost asymmetry that
Caladan's `tx_burst()` avoids by draining a selected runtime queue into the
persistent 64-packet work unit until the burst fills or queues go empty.
Packet TX active-lane hints are advisory only and always on. They reduce empty
TX lane scans but never bypass descriptor validation or Fluxion routing
authority. PacketService may read a valid zero `NetPacketTxActivity` mask before
taking the source backend mutex because `drain_packet_tx_borrowed_active_hints()`
would return the same empty result; nonzero or invalid masks still enter the
VMM drain path. Do not replace this with active-source-set pruning: Caladan
polls active runtime threads and cheaply checks queues, it does not let a
volatile nonempty bit become source-set authority. Rejected staged TX handoff
diagnostics should stay removed: per-VM source-tail leasing and literal global
staged routing proved the Caladan ownership gap but either delayed ring-backed
ACK/control source refill or fragmented high-concurrency batches. The current
borrowable surface is retained-source leasing plus retained-control
host-release tokens. Future attempts should reduce route/classification fixed
cost or target-publication fragmentation while preserving the default path's
high-concurrency batch size and not reducing useful Packet work to one global
64-frame slice per VM scheduler loop.
`FLUXION_PACKET_FRAME_MIX_COUNTERS=1` is profiling-only; use it to
distinguish data-burst fragmentation from pure ACK/control traffic before
changing batching or reverting a Caladan-aligned queue-handoff optimization.
`Info.packet_service` also reports local-target/RX backend handoff bucket
distributions, RX backend lock-acquire and lane-flush counters, and direct
target-lane flush reasons (`end`, `target_switch`, `fallback`, `broadcast`, and
`lane_full`). It reports retained/ring TX frame classes plus
`vm_tx_host_released_retained_frames`, so use those counters to distinguish TCP
data retained by guest ACK lifetime from control frames released by host
handoff completion. Use those counters to attribute a regression to source
callback fragmentation, target grouping, RX-lane delivery splitting, lock churn,
or runtime progress before disabling a Caladan-aligned
active-set/gather/fixed-burst optimization.
For delivered RX batches whose target lane is already active, pending, or
halted-active, PacketService fast-suppresses the RX wake path instead of reading
guest wake-interest only to call the normal suppression logic. It still publishes
Packet RX progress on empty-to-nonempty transitions. `rx_wake_fast_suppressed`
should track the subset of `rx_wake_active_suppressed` / pending suppressions
that avoided the wake-interest snapshot.
When investigating a stalled same-host run, check
`Info.packet_vms[*].tx_activity` and
`Info.packet_vms[*].packet_lanes`: a queued TX descriptor with `active=false`
is an activity-hint bug, while clean TX state with queued RX descriptors points
at Packet runtime progress/residency instead. Same-host Packet progress should
rely on guest scheduler polling, runtime progress, yield boundaries, same-core
resume, and pool wakes rather than forced-preempt signals into already-active
lanes. The generic runtime timeshare preempt path follows Caladan's time-share
controller shape: active LC vCPU, runnable uThread work pending
(`runqueue_depth > 0`), current uThread elapsed past the configured quantum,
and a generation-coalesced runtime-yield request. Packet RX/TX/timer pressure is
already represented by the Packet congestion/progress path and must not by
itself create app-timeshare candidates, but Packet-mode VMs remain eligible when
they have runnable app/runtime uThreads.

Use `just dpdk-build` to build the pinned DPDK submodule for the AF_PACKET live
path. Use `just dpdk-build-mlx5` or `just build-fluxion-dpdk-mlx5` to build a
repo-local DPDK with AF_PACKET plus mlx5 PMDs; mlx5 requires rdma-core
development files (`libibverbs`, `libmlx5`), `libbsd-dev`, and the normal mlx5
kernel modules.
`just dpdk-check` verifies the local AF_PACKET `libdpdk.pc`, and
`hyperflux/scripts/build-dpdk.sh --check --drivers all` verifies that the local
build contains both AF_PACKET and mlx5 PMDs.

Physical mlx5 live validation is intentionally opt-in because it needs lab
wiring and can disrupt the chosen NIC. Run:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enpXsY \
just test-packet-mlx5-live
```

Run `just test-packet-mlx5-live-preflight` first to check the selected PCI
function, peer interface, and local AF_PACKET/mlx5 DPDK build without adding
addresses, firewall rules, offload changes, builds, or VMs. The PCI PMD path
uses real 2MiB hugepages by default; reserve them ahead of time or set
`HF_PACKET_MANAGE_HUGEPAGES=1` for a guarded full run that temporarily raises
`nr_hugepages` and restores it on exit.
`HF_PACKET_HOST_IFACE` must be a separate Linux peer interface on the same
physical L2/VLAN as the DPDK NIC. The helper adds `10.77.0.1/24` temporarily to
that peer and defaults to two ordered PCI live tests: first a one-VM physical
host-to-guest proof, then the multi-VM PCI live test covering guest-to-host
external forwarding, host-to-guest external forwarding, same-host local
switching, and stress traffic across multiple guest MAC/IP identities. Use
`just test-packet-mlx5-smoke` for the narrower one-VM-only bring-up path.
For two-machine direct-link labs, set `HF_PACKET_REMOTE_PEER` instead of
`HF_PACKET_HOST_IFACE`; the wrapper adds `10.77.0.1/24` to
`HF_PACKET_REMOTE_IFACE` (default `ens1np0`) over SSH and the live test runs the
Linux TCP peer on that remote host. If the test binary runs under `sudo`, pass or
let the wrapper infer `HF_PACKET_REMOTE_SSH_KEY` and `HF_PACKET_REMOTE_KNOWN_HOSTS`
so root can use the caller's SSH identity and known hosts.
It rejects default-route or preconfigured IPv4 interfaces by default; use the
documented `HF_PACKET_ALLOW_*` overrides only when that is intended.
When both the host peer and PCI netdev already have IPv4 addresses, the wrapper
also sends a raw ARP probe from the peer to the PCI netdev during preflight/full
setup. A probe failure means the selected peer is not on the same physical
L2/VLAN as the DPDK NIC; fix the wiring/peer selection before debugging Packet
or FluxOS. Use `HF_PACKET_SKIP_L2_PROBE=1` only when this current-host probe is
not meaningful for the setup. If a live run still times out and
`Info.dpdk.rx_frames == 0`, the DPDK NIC did not receive the peer's ARP/SYN
frames.

For performance measurements, use the Packet benchmark's physical PCI mode:

```bash
HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 \
HF_PACKET_HOST_IFACE=enpXsY \
just bench-packet-mlx5-live-profile-gate
```

`just bench-packet-mlx5-live-preflight` performs the equivalent non-mutating
benchmark preflight.
The benchmark wrapper runs `packet-net-bench --mode packet-dpdk-pci`, records
PacketService/DPDK phase deltas, and validates the repeated summary against the
same Packet/DPDK guardrails used by AF_PACKET live gates.
Like the correctness wrapper, the mlx5 benchmark wrapper supports
`HF_PACKET_REMOTE_PEER` for two-machine direct-link labs. In that mode it adds
`10.77.0.1/24` to the remote `HF_PACKET_REMOTE_IFACE` over SSH, runs the
benchmark's Rust host-side TCP peer on that machine by copying
`packet-net-bench` to `/tmp`, and removes both temporary remote artifacts during
cleanup. Set `HF_PACKET_REMOTE_BENCH_BIN` to reuse a preinstalled helper.
Colocation experiments with a remote load generator use a testbed profile
instead; see [eval/common/testbeds](../../../eval/common/testbeds/README.md).

Packet external TX is drained on Fluxion's scheduler dataplane thread. Keep the
default at one DPDK burst per fast pass unless a live A/B run proves otherwise:
unlike Caladan's runtime network-kthread overflow drain, a multi-burst loop here
can delay allocation work and worsen LC tail latency under AF_PACKET/DPDK
backpressure.
