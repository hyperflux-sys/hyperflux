# hyperflux-common

Host/guest shared ABI, memory geometry, and telemetry. Guest builds disable the
default `std` feature. Source definitions own numeric addresses, offsets, sizes,
versions, and limits; update both sides of an ABI change together.

## Source map

| Source | Use when changing |
| --- | --- |
| `src/layout.rs` | Memory geometry, BootInfo, boot config, stack/heap/network boundaries |
| `src/vmem.rs` | Page-table entries and flags |
| `src/control.rs` | Commands, status, metrics, capacity/deadline/progress blocks |
| `src/net.rs` | Packet descriptors, lane rings, releases, network layout |
| `src/attached_dir.rs` | Calls for files of the host, and their states |
| `src/host_events.rs` | How the host announces that something a thread waits for has happened |
| `src/telemetry.rs` | Harvest, workload, and allocation records |

The supported vCPU admission cap is `MAX_SUPPORTED_VCPUS`, not the larger
`MAX_VCPUS` geometry ceiling. Dynamic network-tail sizing follows lane count and
effective MTU; runtime heap bounds come from BootInfo, not the conservative
maximum-tail helper.

## Shared ownership

- The host publishes `command` and the guest takes it with one atomic swap
  (`VcpuControlBlock::take_command`); a separate read and clear would erase a newer
  command. `status` and scheduler metrics are guest-owned.
  vCPU identity and ABI version are initialization metadata. Queue delay is in
  nanoseconds.
- `VcpuControlBlock` stays one cache line and holds only what the planner decides by.
  Its reserved bytes are for such fields. Counters and timings that only people and
  tests read go to `VcpuStats`, which the planner does not touch.
- Runtime capacity and progress blocks are host-owned. The two kinds of deadlines are
  guest-owned: `PacketTimerDeadline` has the first Packet TCP timer of the VM, and
  `RuntimeYieldLane` has the first sleeper of each vCPU, written only by that vCPU.
  Seqlock readers need stable snapshots; dataplane reads must skip
  in-progress writers instead of spinning without bound.
- `RuntimeProgressLaneBlock` directs Packet work to the mapped scheduler lane.
  RX, TX-space, and timer sequences describe runtime progress, not runnable app work.
- In `HostEvents`, the host sets bits and any vCPU takes all of them. A bit stays until it
  is taken, so no wake can get lost, and raising one never wakes a vCPU by itself. What an
  event announces must be visible before the bit. The time in the block is only for the
  planner; the guest can change it, as it can the other times that it reports.
- A `CallList` links file calls that are all in guest memory, and the guest can change every
  link at any time. The host never follows one that it wrote itself. It checks each that the
  guest wrote, and stops after as many as there can be.
- Stack-clean and host-initialized-net BootInfo flags are one-time proofs consumed
  before app execution. Guest-mutable metadata cannot prove cleanliness on reentry.
- Guest probes contain raw guest TSC, normalized later by the host. Named startup
  markers belong to host state rather than `MetricsBlockHeader`.

## Packet lifetime and isolation

Every Packet arena is VM-private. Routing authority stays with Fluxion; flow-hash,
destination-IPv4, and activity hints remain advisory and require host validation.

RX descriptor consumption and RX buffer release are distinct. The host marks an
RX pool slot in use before delivery; FluxOS can retain that receiving VM's slot
until TCP/app receive finishes, then publishes its release bit. The host validates
against its in-use state and fails closed on invalid, stale, or duplicate releases.
Descriptor-tail advancement alone does not permit buffer reuse in the canonical
release-bitmap path.

Retained TCP data TX slots live until guest ACK state releases them. Host-released
control/ARP slots live until the synchronous host handoff completes and publishes
the TX release bit. Early descriptor-tail advancement never shortens retained
payload lifetime. These completion paths grant no cross-VM pointers or NIC ownership.

When modifying lifetimes, read the affected
[VMM backend](../hyperflux-vmm/docs/packet-backend.md) or
[guest runtime](../hyperflux-fluxos/docs/packet-runtime.md) contract.
`HarvestEvent` has a pinned C layout; `AllocationSnapshot` is host observability,
not a shared-memory ABI. Preserve that distinction in telemetry changes.
