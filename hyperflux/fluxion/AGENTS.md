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
- `Boot` accepts optional `args` and `env` arrays; omitted fields default to empty so old JSON clients remain valid.
- `Info` reports the calibrated singleton host TSC as `host_tsc_khz` and `host_tsc_freq_hz`; `hf-ctl tsc-freq` is the script-friendly query surface.
- `Info.packet_service`, `Info.packet_vms`, `Info.dpdk`, `Info.runtime_deadlines`, and `Info.runtime_congestion` expose Packet counters, borrowed local-switch frames/bytes, RX batch sizes, external-copy counts, per-VM ring high-water marks, Packet doorbell/suppression counters, drops, invalid descriptors, coalesced RX/TX-space wake requests, active-vCPU wake suppression, zero-core wake demand, runtime timer wake enqueues, Packet RX/TX/timer congestion observations, fast-rewake counters, DPDK-facing byte counters and backend metadata (`backend`, `driver_name`, `mtu`, `max_mtu`, descriptor counts, RX/TX queue counts), per-VM requested/effective MTU plus `jumbo_enabled`, and optional per-VM guest Packet profile counters for the packet-net harness.
- `Create` now accepts host-side scheduling knobs:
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
    2. Update Packet wake activity; drain `PacketService` progress / RX-kick / wake requests; process network wake events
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
- `wait_shutdown()`: Aborts kFlux bootstrap waiters and parked waiters via `KFLUX_IOC_ABORT_PARK`, sends SIGUSR1 to vCPU threads still in `KVM_RUN`, then joins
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
is host-side/copy-based, Caladan-iokernel-style: guest Packet frames still pass
through Fluxion, not through a guest direct path. The backend defaults to
normal MTU (`NET_DEFAULT_MTU`, 1500). Set `--dpdk-mtu N` to start the copy-based
DPDK backend with a larger ethdev MTU and larger mbuf data room; Packet VMs must
also request the matching MTU (`VmNetConfig.mtu`, or `HF_PACKET_VM_MTU` in the
packet-net harness). Fluxion admits a Packet VM only when its effective MTU is
within the active DPDK backend limit. `Info.dpdk.frame_capacity`,
`Info.packet_vms[*].effective_mtu`, and `Info.packet_vms[*].packet_buf_size`
are the observable evidence for jumbo runs.
`Info.dpdk` also includes DPDK ethdev hardware counters
(`eth_rx_missed`, `eth_rx_errors`, `eth_rx_nombuf`, `eth_tx_errors`,
packets/bytes) alongside Fluxion's software burst/copy counters. Treat nonzero
hardware drop/error counters as PMD/NIC-level evidence when debugging physical
mlx5 runs.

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

1. **Single-threaded dataplane ownership**: VM lifecycle and core-allocation decisions stay on the dataplane thread. Control and network threads communicate by channel/request publication rather than mutating VM state directly. Packet wake publication is scheduler-owned: PacketService coalesces RX/TX-space wake demand per VM, and the dataplane admits those requests through the normal external-wake path. Packet TX is polled rather than doorbell-driven.
2. **Caladan-inspired threading**: separate control, dataplane, and communication cores.
3. **Graceful kFlux fallback**: if kFlux kernel module is unavailable, falls back to `sched_setaffinity`.
4. **SIGUSR1 handler**: must be installed before spawning vCPU threads — kFlux uses SIGUSR1 to trigger VMExits.
5. **Scheduler-owned startup**: `guaranteed_cores` reserves the floor at create time, but the first active vCPU is assigned by the normal scheduler after boot reaches `BootPending`. There is no boot-core API.
6. **Fail-closed timebase**: Fluxion never guesses host TSC frequency from `/proc/cpuinfo`, sysfs, CPUID nominal leaves, or constants. A host that cannot self-calibrate its TSC is invalid for runtime experiments.
