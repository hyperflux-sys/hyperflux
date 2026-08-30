# fluxion

Fluxion: The HyperFlux IoKernel — manages VMs and performs microsecond-scale core reallocation.

## Purpose

A long-running daemon modeled after Caladan's iokernel that manages VMs with microsecond-scale core reallocation. Runs three long-lived threads:

- **Dataplane thread** (dedicated core): busy-polls VM metrics from shared memory and actuates core reallocation decisions via kFlux shm or `sched_setaffinity`.
- **Control thread** (separate core): Unix socket server for VM lifecycle management via `hf-ctl`.
- **Packet service**: `Packet` uses a Fluxion-owned packet service for VM IP/MAC uniqueness, Ethernet demux, same-host VM switching, network wake requests, and optional DPDK AF_PACKET I/O (`dpdk-net` feature). The old host-owned socket proxy is deprecated and not part of experiment paths.

For the architecture diagram, see the root [AGENTS.md](../../AGENTS.md).

## Modules

### main.rs

Daemon entry point:
- CLI parsing via `clap` (`control_core`, `dataplane_core`, `net_core`, `allowed_cores`, socket path)
- CPU topology scanning (sysfs)
- SIGUSR1 no-op handler installation (required for kFlux deactivation signals)
- Net reactor thread spawning + pinning
- Control thread spawning + pinning
- Dataplane thread pinning + loop entry

### control.rs

Unix socket control server:
- `ControlServer`: Listens on a Unix socket (default: `/var/run/fluxion.sock`)
- Protocol: one JSON line per request, one JSON line per response (Caladan's `control_add_client` pattern)
- Accepted connections are handled on per-client blocking threads so long-lived benchmark clients do not prevent separate `hf-ctl` commands from connecting; VM state mutation remains serialized through the dataplane `mpsc` command queue.
- `ApiCommand` enum: `Create`, `Boot`, `Destroy`, `List`, `Metrics`, `Info`, `Park`, `Wake`, `Deschedule`, `Schedule`, `SetCoreSet`, `CoreAllocCycle`
- VM identity is layered: `vm_id` is the compact, daemon-local lifecycle handle (PID-like and valid only for one Fluxion execution); `uuid` is the durable identity to preserve across persistence and migration; `name` is a unique, mutable human-facing alias; and `labels` are non-unique grouping metadata.
- Lifecycle commands accept an explicit selector object (`{"id": N}`, `{"uuid": "..."}`, or `{"name": "..."}`). Legacy bare-string names remain accepted on the wire for compatibility. Responses and `List` entries expose all identity fields, and `Info` exposes a per-process `daemon_uuid` so daemon-local IDs can be qualified in artifacts.
- `Boot` accepts optional `args` and `env` arrays; omitted fields default to empty.
- `Info` reports the calibrated singleton host TSC as `host_tsc_khz` and `host_tsc_freq_hz`; `hf-ctl tsc-freq` is the script-friendly query surface.
- `Info.packet_service`, `Info.packet_vms`, `Info.dpdk`, `Info.runtime_deadlines`, `Info.runtime_congestion`, and optional `Info.fast_pass_timing` expose Packet counters, retained-sweep enabled booleans, borrowed local-switch frames/bytes, RX batch sizes, VM TX drain lane-scan and burst buckets, fast empty-source skips, nonempty-lane RX progress suppressions, external-copy counts, bounded flow-steering state and eviction counts, full 64-lane Packet distribution arrays, per-VM ring high-water marks, Packet doorbell/suppression counters, drops, invalid descriptors, coalesced RX/TX-space wake requests, active-vCPU wake suppression, zero-core wake demand, runtime timer wake enqueues, Packet RX/TX/timer congestion observations, fast-rewake counters, DPDK-facing byte counters and backend metadata (`backend`, `driver_name`, `mtu`, `max_mtu`, descriptor counts, RX/TX queue counts), per-VM requested/effective MTU plus `jumbo_enabled`, per-VM `tx_activity` masks/counters, per-lane TX/RX queue snapshots for liveness triage, optional PacketService substage timing counters, and optional per-VM guest Packet profile counters for the packet-net harness.
- `Create` now accepts host-side scheduling knobs:
  - `name`: optional unique operator-facing alias; Fluxion generates one when omitted
  - `uuid`: optional durable identity supplied by a restore/migration path; otherwise Fluxion generates a UUIDv4
  - `labels`: optional non-unique key/value grouping metadata; `List` matches all supplied label filters
  - `guaranteed_cores`: reservation/floor admitted at create time
  - `spinning_vcpus`: guest voluntary-yield spin floor, injected as `HYPERFLUX_SPINNING_VCPUS` only when nonzero
  - `max_cores`: elastic ceiling (= num_vcpus, the canonical VM width)
  - `allowed_cores`: optional Linux-style per-VM placement constraint (`"1-4,7"`); absent/cleared preserves unconstrained placement
- `SetCoreSet` applies or clears a per-VM `allowed_cores` constraint on the dataplane thread, reassigning reservations before commit and parking/re-homing active vCPUs that are on now-disallowed cores.
- `InternalCommand`: wraps `ApiCommand` + oneshot response channel for async dispatch to dataplane
- Thread-safe via `mpsc` channel (control → dataplane)

### dataplane.rs

Caladan-style dataplane polling loop:
- `Dataplane`: Main struct holding managed VMs, orchestrator, kFlux handle, config
- `Dataplane::new(...) -> hyperflux_vmm::Result<Self>` calibrates the host TSC once through `hyperflux-vmm::host_tsc::calibrated_host_tsc_khz()` and fails startup if calibration fails. The resolved `HostTscKHz` is threaded into `WarmPool` and all `VmConfig` values as `HostTscSource::Fixed`.
- `run()`: Infinite busy-poll loop mirroring Caladan's `dataplane_loop()` and split into a **fast pass** (every iter) and a **slow pass** (TSC-gated to `OrchestratorConfig::poll_interval_us`), matching `IOKERNEL_POLL_INTERVAL` (`deps/caladan/iokernel/sched.c:785`) and `IAS_POLL_INTERVAL_US` (`deps/caladan/iokernel/ias.c:651-657`):
  - **Fast pass (every iter)** — latency-critical, control-fd / wake-delivery work that must not be gated:
    1. Process control commands (non-blocking `try_recv`)
    2. Update Packet wake activity; drain `PacketService` progress and wake requests; process network wake events
    3. Poll pending kFlux grants (10 ms deadline grain)
    4. Admit a single uncontended `BootPending` VM from a genuinely free core when no VM is already `Running`
  - **Slow pass (gated)** — batched metric sampling and policy decisions:
    1. Process runtime deadline wakes (analog of Caladan's `proc_timer_run`)
    2. Clean up stopped VMs; retry pending donor restores
    3. Collect metrics from all running VMs via shared memory; emit allocation snapshots if due
    4. Rebuild free-core pool; opportunistic Packet fast-rewake (`try_fast_rewake_packet_io`)
    5. Run orchestrator policy (`plan_reallocations_with_reserved`)
    6. Actuate decisions (kFlux fast path or `sched_setaffinity` fallback)
- `FLUXION_POLL_US=0` disables the gate entirely (every-iter policy — eval kill switch for A/B comparison against the pre-gate dataplane). The first slow pass always fires on loop entry regardless of the gate, preserving boot-time-fire.
- The Caladan-style compact TX lane polling path is always on. FluxOS publishes advisory TX activity bits after descriptor publication, and Fluxion drains only active lanes while still validating descriptors and routing authority. PacketService also reads the valid zero activity mask directly before taking the VMM backend mutex; invalid or nonzero masks fall back to the existing VMM drain/validation path. Count avoided empty backend visits with `vm_tx_fast_empty_source_skips`.
- The rejected hot-empty active-hint residency A/B has been removed after measurement. It reduced guest active-mark set edges but regressed production throughput by adding empty source/lane probes. Use `vm_tx_active_hint_cleared_lanes` and `vm_tx_active_hint_reactivated_lanes` to attribute the remaining active-hint clear/race path.
- Normal Packet TX polling keeps a Fluxion-owned rotating VM source cursor, mirroring Caladan's rotating `tx_burst()` runtime cursor at the VM-safe boundary. It only changes which VM source is scanned first on each PacketService pass; Fluxion still validates descriptors, owns routing, and copies into target VM RX slots.
- `FLUXION_PACKET_FRAME_MIX_COUNTERS=1` enables diagnostic-only Packet frame parsing that splits VM TX callbacks and same-host local-target flushes into TCP data, TCP control, and non-TCP frame counters. Default is off because it parses hot-path frames; the packet-net same-host `--profile` harness enables it while collecting attribution.
- PacketService always uses staged target-RX head publication in the coalesced target flush path: target RX copies complete while the target backend lock is held, staged heads publish before runtime progress/wake/retry accounting, and retained source tokens release only after target delivery copies complete. This is a VM-safe Caladan-aligned handoff cleanup; it does not change Fluxion routing authority or turn same-host VM traffic into directpath/zero-copy.
- Retained same-host target delivery accounts successful multi-lane target flushes as one host RX work unit while still copying/publishing each target lane ring explicitly. This matches Caladan's loopback batch accounting boundary without hiding per-lane `rx_staged_lane_flushes` / `rx_staged_head_publishes` or adding extra publish locks.
- `FLUXION_FAST_PASS_TIMING=1` enables diagnostic-only TSC timing buckets for Fluxion fast-pass sections and exports them as `Info.fast_pass_timing`. Leave it off for throughput gates: it samples around every fast-pass section and perturbs packet throughput. Use it to distinguish PacketService/pass-frequency costs from control, wake/kick, kFlux, boot-admission, and slow-pass policy costs.
- `FLUXION_PACKET_SERVICE_TIMING=1` enables diagnostic-only TSC timing buckets inside PacketService and exports source-drain, route, route substage (target lookup, RX lane selection, direct lane queueing, direct lane flush), target-RX-flush, and retained-release cycle counters through `Info.packet_service`. Leave it off for throughput gates; the packet-net `--profile` harness enables it for attribution runs.
- Retained-source local switching is the production Packet path. PacketService aggregates retained source leases across a source sweep, performs one bounded refill when the retained staged batch is nonempty but still below Caladan's 64-packet host burst target, routes after the sweep, and publishes retained source releases grouped by source VM after target delivery/retry storage. This keeps Fluxion in charge of routing and copies into target VM-owned Packet RX slots before visibility; it is Caladan-aligned batching, not directpath or cross-VM zero-copy. Do not change the refill bound without a guarded 2x2/4x4 matrix: spin-to-64 variants chase producer trickle and have failed liveness/throughput gates.
- Slow-pass free-core rebuild intentionally reuses `FixedBitSet` scratch for assigned, reserved-restore, pending-kFlux, and free-core state. Keep this path allocation-light and bitmap-based, matching Caladan's scheduler core-state discipline; do not reintroduce per-pass `HashSet`/`Vec` core-set construction without perf evidence and a guarded matrix.
- Slow-pass cadence is observable via the rate-limited `Dataplane loop pass rates` debug log and the final `Dataplane loop terminated` info summary at shutdown.
- `cmd_boot()` has scheduler-owned admission semantics:
  - `cmd_create()` is the guarantee-budget admission point
  - boot arms the VM with zero active cores and returns `BootPending`
  - the normal dataplane scheduler grants the first vCPU from the pool or via preemption
  - when kFlux is present, cold vCPU threads attach through `KFLUX_IOC_START` and wait for the scheduler's first grant
- Dataplane policy should reason on control-plane semantics, not raw enum spellings:
  - voluntary idle / explicit-wake wait (`Yielded`) still needs a host wake but is not reclaim-safe
  - forced reclaim completion (`Parked` after guest `ParkAck`) is reclaim-safe for donor transfer
- Dual-path actuation:
  - kFlux path: stages generation-tagged grants through shared memory; `Activating(core)` reserves the physical core until `complete_gen` promotes the vCPU to `Active(core)`
  - `actuate_via_affinity()`: uses `sched_setaffinity` syscall as fallback
- VM lifecycle commands: `cmd_create`, `cmd_boot`, `cmd_destroy`, `cmd_list`, `cmd_metrics`, `cmd_info`, `cmd_park`, `cmd_wake`, `cmd_set_core_set`, plus benchmark-grade `cmd_deschedule`/`cmd_schedule`/`cmd_core_alloc_cycle` surfaces that wait for host-visible park/wake completion
- `cmd_bench_metrics()` reports the canonical cold/warm comparison interval as active create work + host boot-prep work + guest boot work, and includes warm-path provenance so non-canonical warm samples can be bucketed separately
- Emits coarse `allocation_snapshot` telemetry through the same unified sink as harvest events so colocation analysis can correlate LC latency and BE throughput with actual per-VM active-core residency over time
- Scans Packet VMs' guest-owned `RuntimeDeadlineBlock` snapshots. A due deadline publishes `RuntimeProgressBlock` Packet timer progress; zero-core VMs are additionally converted into the same scheduler-owned external wake path as Packet RX. Future deadlines do not keep a vCPU active.

### managed_vm.rs

VM lifecycle wrapper for the dataplane:
- `ManagedVm`: Wraps `Vm` + `ControlPlane` + vCPU thread management
- `boot()`: Loads ELF, sets up vCPUs, spawns per-vCPU threads
- Startup benchmarking keeps raw host-side create/boot markers plus warm-path provenance on the `ManagedVm`; sub-phase durations are derived later in the metrics/report path rather than being backdated into a synthetic start timestamp
- `scheduling`: per-VM host policy (`guaranteed_cores`; elastic ceiling is derived from `num_vcpus`; `spinning_vcpus` is guest yield policy, not a host pin)
- `spawn_vcpu_threads()`: Creates threads per vCPU, records TIDs for kFlux, and arms zero-core admission before first `KVM_RUN`. Cold boots with 8+ vCPUs use the dedicated `VcpuThreadSpawner` helper as the parent thread so vCPU waiters inherit the VM-core startup affinity at birth without moving the control/dataplane thread; narrower cold boots keep the local spawn path to avoid the helper handoff cost. Helper failures fall back to applying the startup affinity mask after TIDs are known but before releasing the cold barrier. vCPU Rust thread stacks default to 512 KiB; set `FLUXION_VCPU_THREAD_STACK_KB=0` to use Rust's default stack for A/B or debugging. Optional scheduler-admission decomposition is gated by `FLUXION_STARTUP_ADMISSION_PROFILE=1`; production defaults leave the per-vCPU TSC slots unallocated and the slow-pass checkpoint TSC fences disabled. The startup mask preference is free reserved cores first, then free eligible cores, then the full eligible domain. The kFlux cold path waits for the initial scheduler-admission vCPU to publish real waiter readiness before `BootPending` is visible to the allocator.
- `vcpu_thread_main()`: Per-vCPU `KVM_RUN` loop with serial/control/net I/O handling and the shared `NetBackend`
- With the `testing` feature, the pre-`KVM_RUN` gate can hold the owner thread after a VM exit so live tests deterministically exercise forced-park requests delivered outside `KVM_RUN`; it is absent from production builds.
- `wait_shutdown()`: repeatedly aborts kFlux bootstrap/parked waiters and
  signals vCPU threads. Cold teardown waits for every thread to exit before
  joining; warm-origin teardown waits for every persistent thread to report
  parked before shell reuse.
- **Safety invariant**: `vm` field must be declared before `control` (drop ordering)
- `VmInfo`: Serializable snapshot for API responses
- `VmStatus`: `Created` → `BootPending` → `Running` → `Stopped`

### warm_pool.rs

Warm-pool release is the scrub point for reuse. `WarmPool::release()` must run full `Vm::reset()` before returning a shell to the pool; reset failure drops the shell. This reset is also the producer of the VMM clean-stack-pool assertion that the next ELF boot can consume through BootInfo after `load_elf()` finalizes the stack range.

### topology.rs

CPU topology scanner (sysfs):
- `Topology::scan()`: reads `/sys/devices/system/cpu/cpu*/topology/` for core_id, package_id, NUMA node
- `ht_sibling()`: finds hyperthreading sibling
- `auto_select_cores_with_net()`: picks control + dataplane + net-reactor cores
- `vm_cores_with_net()`: computes available VM cores (all except control + dataplane + net reactor)
- `parse_cpu_list_for_pool()`: strict Linux-style core-list parser for user-facing global/per-VM core sets; rejects malformed, empty, descending, and out-of-pool lists. `parse_cpu_list()` remains a legacy compatibility helper for sysfs-style best-effort parsing.
- `pin_thread_to_core()`: wraps `sched_setaffinity`

### vcpu_spawner.rs

Dedicated helper thread for cold vCPU thread birth. The helper is owned by
`Dataplane`, can move within the VM core pool, spawns batches through
`std::thread::Builder`, and returns ordinary `JoinHandle<()>` values to
`ManagedVm` so VM shutdown/join ownership stays unchanged.

## Dependencies

- `hyperflux-vmm`: VM creation, orchestrator, kFlux bindings, control plane
- `hyperflux-common`: shared types and constants
- `clap`: CLI argument parsing
- `serde` + `serde_json`: JSON serialization for the Unix socket protocol
- `tracing` + `tracing-subscriber`: structured logging

## Running

```bash
sudo ./target/release/fluxion                           # Auto-detect cores
sudo ./target/release/fluxion --control-core 0 --dataplane-core 1  # Explicit
sudo ./target/release/fluxion --allowed-cores "2-7"       # Restrict VM cores
```

**Note**: Root needed for kFlux access. Without kFlux, Fluxion falls back to `sched_setaffinity`.

## DPDK Packet Backend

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
development files (`libibverbs`, `libmlx5`) and the normal mlx5 kernel modules.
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
let the wrapper infer `HF_PACKET_REMOTE_SSH_KEY` so root can use the caller's SSH
identity.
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

Packet external TX is drained on Fluxion's scheduler dataplane thread. Keep the
default at one DPDK burst per fast pass unless a live A/B run proves otherwise:
unlike Caladan's runtime network-kthread overflow drain, a multi-burst loop here
can delay allocation work and worsen LC tail latency under AF_PACKET/DPDK
backpressure.

## Key Design Decisions

1. **Single-threaded dataplane ownership**: VM lifecycle and core-allocation decisions stay on the dataplane thread. Control and network threads communicate by channel/request publication rather than mutating VM state directly. Packet wake publication is scheduler-owned: PacketService coalesces RX/TX-space wake demand per VM, and the dataplane admits those requests through the normal external-wake path. Packet RX progress is published per lane on empty-to-nonempty RX ring transitions; further deliveries to an already nonempty lane suppress duplicate RX progress while wake and full-ring retry paths remain explicit. Packet TX is polled rather than doorbell-driven.
2. **Caladan-inspired threading**: separate control, dataplane, and communication cores.
3. **Graceful kFlux fallback**: if kFlux kernel module is unavailable, falls back to `sched_setaffinity`.
4. **Forced-preempt ownership**: the SIGUSR1 handler must be installed before
   spawning vCPU threads. With kFlux selected, Fluxion captures the donor's
   processed generation and expected TID before publishing the recipient, then
   asks kFlux to validate and signal exactly that owner. An `ESTALE` result is
   reconciled only after the donor is guest-visible quiescent; Fluxion never
   retargets the request. The affinity backend retains direct-TID notification.
5. **Scheduler-owned startup**: `guaranteed_cores` reserves the floor at create time, but the first active vCPU is assigned by the normal scheduler after boot reaches `BootPending`. There is no boot-core API.
6. **Fail-closed timebase**: Fluxion never guesses host TSC frequency from `/proc/cpuinfo`, sysfs, CPUID nominal leaves, or constants. A host that cannot self-calibrate its TSC is invalid for runtime experiments.
