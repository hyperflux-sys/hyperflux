# hyperflux-vmm

Multi-vCPU KVM-based VMM library.

## Purpose

Provides the host-side VMM library that creates and manages multi-vCPU virtual machines using Linux KVM, plus the core reallocation orchestrator and kFlux kernel module bindings. Used by the Fluxion IoKernel daemon and directly in integration tests.

## Key Abstractions

### Vm (vm.rs)
Main VM struct managing vCPUs and memory.
- `Vm::new(VmConfig)` - Create VM with specified vCPU count and memory (default 64MB / `0x4000000`). Validates memory layout via `MemoryLayout::validate()` to prevent stack/page-table overlap. `VmConfig::spinning_vcpus` defaults to `0`, must be `<= num_vcpus`, and is injected into guest boot env only when nonzero.
- `set_boot_config(args, env, config_blob)` - Rewrite boot metadata for a created VM before vCPU threads start; `load_elf()` finalizes stack-derived metadata during boot.
- `load_elf(&[u8]) -> Result<LoadedElf>` - Load guest ELF binary and set entry point
- `load_code(&[u8]) -> Result<()>` - Write raw bytes to `GUEST_CODE_START`
- `setup_vcpus()` - Initialize all vCPUs for long mode using entry point from loader. Re-validates per-vCPU stack bounds.
- **`Vm::run()`** - Run all vCPUs in parallel until VM exits. Returns `Result<VmOutput>` containing serial output and shutdown reason. Spawns a local host reactor thread so guest networking progress does not depend on incidental scheduler/control VMExits.
- `run_vcpu(id)` - Execute single vCPU until exit (pub(crate), for internal/unit testing only)
- `vcpu_state(id)` - Query vCPU state (`Dormant`, `Activating`, `Active`, `Parking`, `Parked`, `Yielded`)
- `needs_explicit_wake(id)` - True for any quiesced waiter behind the host-owned wake boundary
- `is_reclaim_safe_for_transfer(id)` - True only after the guest has acknowledged host reclaim (`ParkAck` → host `Parked`)
- `is_voluntary_idle(id)` - True for a voluntary idle/wait boundary (`Yielded`), which still requires explicit wake but is not reclaim-safe
- `activate(id)` / `activate_on_core(id, core_id)` - Synchronously activate for tests/fallback setup
- `wake_on_core(id, core_id)` / `complete_backend_wake(id)` - Stage and complete scheduler-owned backend activation (`Activating(core)` → `Active(core)`)
- `request_park(id)` - Request safe parking
- `deactivate(id)` - Transition from Parked/Yielded to Dormant
- `bounded_wait_park_ack(id, timeout)` - Wait for a guest `ParkAck` and then move the host lifecycle to `Parked`
- `core_assignment(id)` - Get physical core assigned to a vCPU
- `check_parked(id)` / `check_yielded(id)` - Poll vCPU control plane flags

**Clean stack-pool boot assertion**: `Vm` writes `BOOT_INFO_FLAG_STACK_POOL_CLEAN` only when the VMM has established that the final FluxOS stack-pool range is zero-filled. Fresh VMs and full `reset()` can assert it immediately; warm shells use `reset_warm()` only under a pre-cleaned-shell contract and advertise the flag when `load_elf()` / `finalize_layout()` rewrites BootInfo for the final `[binary_end, stack_pd_boundary)` range. Once guest execution may start, call `mark_guest_memory_dirty()` before any future metadata rewrite relies on the assertion.

**Host-initialized net-region boot assertion**: `Vm` writes `BOOT_INFO_FLAG_NET_REGION_HOST_INIT` together with the explicit dynamic net layout. `NetBackend::new_with_config_and_vcpus()` initializes the region before guest entry, and `reset()` / `reset_warm()` rebuild it after clearing the tail. FluxOS may use this one-time proof to validate host-published Packet metadata and skip guest-side boot-env net parsing plus redundant shared-region rewrites.

### ControlPlane (control.rs)
Busy-poll shared-memory control plane for vCPU coordination.
- `ControlPlane::new(num_vcpus, memory_base)` - Creates control plane over mmap'd guest memory
- `ControlPlane::empty()` - Placeholder for take/replace pattern (not for actual use)
- `request_park(id)` / `activate(id)` / `activate_on_core(id, core_id)` / `deactivate(id)` - State transitions
- `needs_explicit_wake(id)` / `is_reclaim_safe_for_transfer(id)` / `is_voluntary_idle(id)` - Semantic helpers that keep policy logic from matching raw `Yielded` / `Parked` spellings directly
- `read_metrics_snapshot(id)` - Read a named `VcpuControlMetrics` snapshot via volatile reads from shared `VcpuControlBlock`
- `read_runtime_deadline_snapshot()` / `try_read_runtime_deadline_snapshot()` - Read the guest-owned runtime-deadline block used for Packet TCP timer wakes; the fallible form ignores ABI mismatches for dataplane polling.
- Packet runtime-progress publication is lane-scoped when Fluxion has a valid Packet lane: `publish_runtime_progress_to_lane()` writes only that lane's progress block and returns `true`. It falls back to the global runtime-progress block only when the lane is unscoped, the lane block is unavailable, or the lane id is invalid.
- `read_metrics(id)` - Compatibility helper returning `(runqueue_depth, queue_delay_ns, yield_count, steal_count)`
- `bounded_wait_park_ack(id, timeout)` - Tight-loop poll for guest `ParkAck` with configurable timeout
- `handle_io_status(vcpu_id, status_byte)` - Process guest I/O port writes (CONTROL_PORT)
- `handle_mmio_write(addr, data)` / `handle_mmio_read(addr)` - Process guest MMIO to CONTROL_PLANE_BASE
- `core_assignment(id)` / `num_vcpus()` / `vcpu_state(id)` - Query state

**ABI note:** `ControlPlane::get_block()` asserts `CONTROL_PLANE_ABI_VERSION` so host reads fail closed on control-block ABI mismatches.

`ControlStatus::Running` is treated as guest acknowledgement that execution resumed. The host-owned lifecycle state remains authoritative, so a late `Running` status must not clear a newer `ParkRequest`.
`ControlStatus::Yield` means the guest entered a voluntary idle/explicit-wake boundary; it is not reclaim-safe. Only `ParkAck` makes a donor reclaim-safe for transfer.
`Activating(core)` reserves the physical core while kFlux/affinity admission is in flight, but it is not guest-visible active capacity until the backend completes the wake.

### Host TSC (host_tsc.rs)
Single runtime source of truth for host TSC timebase.
- `HostTscKHz` wraps a nonzero calibrated kHz value.
- `HostTscSource::{Auto, Fixed(HostTscKHz)}` makes VM configuration ownership explicit. `VmConfig::default()` uses `Auto` and must not perform calibration.
- `calibrated_host_tsc_khz()` is Linux/x86_64-only, measures three 500 ms serialized TSC samples against `CLOCK_MONOTONIC_RAW`, uses the stable median, and caches both success and failure for the process lifetime.
- Runtime code must fail closed on calibration failure. Do not add sysfs, CPUID frequency-leaf, `/proc/cpuinfo`, or hardcoded-frequency fallbacks.
- `host_tsc_now()` and `host_tsc_now_fence()` live here; do not reintroduce split TSC read helpers in `metrics.rs` or `control.rs`.

### Orchestrator (orchestrator.rs)
Multi-VM core reallocation policy engine (Caladan-style).
- `Orchestrator::new(OrchestratorConfig)` - Create with configurable thresholds
- `read_vm_metrics(vm_id, priority, control)` - Read metrics from a VM's control plane into `VmMetrics`, tagging it with the host-side priority class
- `plan_reallocations(vm_metrics)` - Run one policy iteration: identify donors/needers, produce `ReallocationDecision`s
- `plan_reallocations_with_constraints(vm_metrics, reserved_by_vm, allowed_by_vm)` - Same policy path with Fluxion-owned per-VM placement constraints; free-pool and donor grants only target cores allowed by the recipient VM.
- `replace_reserved_cores(old_reserved, count, candidate_cores)` - Atomically reassign a VM's reserved-floor cores for live placement-constraint changes, rolling back the global reservation bitmap on failure.
- `record_allocation(vm_id, vcpu_id, core_id)` - Track for hysteresis (with TTL expiry)

**Policy parameters** (`OrchestratorConfig`):
- `queue_delay_threshold_ns` (default: 5000ns) - threshold for needing more cores
- `donate_threshold_ns` (default: 1000ns) - below this, VM can donate
- `min_cores_per_vm` (default: 1) - never reduce below this
- `active_core_limit` (default: managed core count) - max active cores per VM at runtime
- `hysteresis_window` (default: 100ms) - anti-thrashing cooldown

**Data types**:
- `VmPriorityClass`: static host-side `latency_critical` / `best_effort` class used to rank needers and restrict BE-from-LC preemption
- `VcpuMetrics`: per-vCPU snapshot (state, core, active delay, inactive delay, depth, yields, steals)
- `VmMetrics`: aggregate VM metrics with `needs_cores()`, `has_stranded_work()`, `can_donate()`, `pick_donor_vcpu()`, `pick_dormant_vcpu()`
- `ReallocationDecision`: source VM+vCPU → target VM+vCPU + core
- `CoreAllocation`: hysteresis tracking record with timestamp

### KfluxHandle (kflux.rs)
Safe Rust bindings to the kFlux kernel module. Provides `start()` for bootstrap attach, generation-tagged `stage_activate()`, `grant_state()`, `cancel_pending_activate()`, compatibility `activate()`, `deactivate()`, `abort_park()`, typed `park()` results, and `spin_wait_complete()` via shared memory and IOCTLs. `capture_core_owner()` records the processed generation and expected TID before successor publication; `interrupt_core_owner()` validates that identity through the signal-only endpoint without consuming staged compatibility requests. See `kflux/AGENTS.md` for shared memory layout and safety rules.

**Safety**: `KfluxShmCore` layout must exactly match `struct kflux_shm_core` in `kflux.h`.

### NetBackend (net_backend.rs)
Passive shared-memory network backend for FluxOS VMs plus host reactor utilities.
- `NetBackend::new(guest_mem_base, guest_mem_size)` - Create backend over guest physical memory
- `NetBackend::new_with_config(..., VmNetConfig)` - Seed disabled networking or explicit `Packet` device metadata before guest boot
- `process_command_ring()` - Drain guest cold-path commands from the command ring
- `drain_tx()` - Read guest TX descriptors and send via host TCP sockets
- `drain_packet_tx_borrowed()` / `push_packet_rx_batch()` - hot Packet-mode Ethernet frame movement; local switching borrows source VM packet slots and batches the single isolation-boundary copy into target RX rings. Borrowed TX drain uses fixed inline ref batches and advances ordinary ring-backed guest TX tails only after callbacks return; callbacks must not retain refs. Borrowed refs and retained leases carry FluxOS descriptor hints (`flow_hash_hint`, `dst_ipv4_hint`) to Fluxion, but the VMM never treats hints as authority. Retained TX frames can advance the descriptor tail before callback because the source buffer has independent Packet-object lifetime: TCP data is released by guest TCP ACK state, while host-released control frames publish a retained-TX release bitmap bit only after the callback returns. `drain_packet_tx_retained_leased_active_hints()` leases only retained TX descriptors, commits those descriptor tails early, and returns `PacketTxHostRelease` tokens that Fluxion must publish with `publish_packet_tx_host_release_tokens()` only after routing/target copy completes; it stops before ring-backed descriptors so ACK/control frames do not suffer delayed source-tail refill. `drain_packet_tx_borrowed_active_hints()` is the compact fallback TX polling variant: it snapshots the guest `NetPacketTxActivity` lane mask, gathers borrowed refs across marked lanes into synchronous mixed-lane batches, validates descriptors normally, and clears a lane bit only after rechecking that the TX ring is empty. Active-hint drains fair-slice multiple busy lanes into the shared 64-frame callback batch, so one hot lane cannot monopolize the whole host work unit; a single active lane keeps the old full-drain behavior. Its inline borrowed-ref scratch is lazily initialized only for pushed entries, and pending source-tail commits are tracked by lane bitmask; keep those as host-local scratch optimizations only, never as permission to retain borrowed refs beyond the callback. If the activity block ABI is invalid, it falls back to full scanning. The rejected hot-empty active-hint residency A/B has been removed after measurement; use the active-hint clear/reactivate counters for the remaining empty-lane race attribution. `packet_tx_activity_addr()` exposes the stable activity-block address so Fluxion can avoid the backend mutex for a valid zero-mask empty-source check; nonzero or invalid masks still call back into this VMM drain path for descriptor validation. `packet_tx_activity_snapshot()` and `packet_lane_queue_snapshots()` are passive observability helpers for Fluxion `Info`; use them to distinguish activity-hint misses from guest Packet RX progress/residency stalls. Packet RX/TX queue-pressure busy time follows Caladan's consumer-progress semantics: refresh the lane's busy timestamp when the ring tail advances even if the ring remains nonempty, and clear it only when occupancy falls to zero. Target Packet RX buffers are selected from a per-lane host free pool and marked in-use before delivery; FluxOS later returns retained buffers through a per-lane release bitmap, and the VMM reclaims only bits that match host-owned in-use state. `try_push_packet_rx_batch_to_lane()` is the lossless Fluxion delivery primitive: it stops before ring-full or RX-free-pool exhaustion suffix frames and reports `consumed_frames` so Fluxion can retry without false guest drops. `stage_packet_rx_frame_batch_to_lane()` performs the same target RX copy and descriptor writes but defers publishing the RX ring head until `publish_staged_packet_rx_lane()`: source frame refs must stay valid until staging returns, target FluxOS cannot observe staged frames before publish, and PacketService must publish source release tokens plus runtime progress/wake/retry decisions only after the target head is published or after any retry suffix has been copied to owned storage. It drains RX release bitmaps lazily on host delivery: when the free-slot pool already has enough capacity for the bounded incoming batch, delivery skips the scan and counts `rx_release_scan_skips`; capacity queries and exhausted pools still drain and validate releases. The older `push_packet_rx_batch_to_lane()` path remains lossy for host RX callers that intentionally account full-ring/free-pool drops. Invalid Packet lane metadata, RX rings, or stale release bits fail closed and are counted, so borrowed-RX observability remains honest. `drain_packet_tx()` / `push_packet_rx()` remain convenience wrappers for tests and compatibility.
- `flush_reactor_housekeeping()` - Push pending RX data and completions into guest-visible rings
- `registered_fds()` / `handle_ready_fd(fd, events)` - Expose readiness-driven host I/O to the reactor
- `handles_port(port)` / `handle_io_out(port, data)` - Handle guest doorbell/control kicks
- `active_connections()` - Count active host TCP streams

The shared ABI is queue-group based: command ring, completion ring, legacy TX/RX descriptor rings, connection table, Packet lane rings, per-lane RX release bitmaps, per-lane retained-TX release bitmaps when retained TX slots exist, the guest TX active-lane hint block, and Packet arena. Packet arena slots are per-VM: normal MTU keeps 2 KiB slots, while jumbo MTU derives a larger aligned `packet_buf_size` from the effective MTU. Packet VMs are registered with Fluxion's packet service instead of binding guest-requested host ports. `VmNetConfig.mtu` is the workload request; `VmNetConfig.jumbo_frame` (`auto`, `enabled`, `disabled`) is the per-VM infrastructure policy, and `disabled` clamps the effective MTU to 1500 before layout/header/status publication. The VMM seeds Packet `NetRegionHeader`, `NetDeviceConfig`, status, wake/profile/activity blocks, Packet lane rings, RX release bitmaps, and TX release bitmaps before guest entry; FluxOS validates those host-published blocks when the BootInfo proof bit is present. The host-owned socket proxy remains deprecated legacy code and is not an experiment path.

### VCpu (vcpu.rs)
Individual vCPU wrapper.
- `setup_long_mode(pml4, rip, rsp)` - Configure x86_64 long mode
- `run()` - Execute until VM exit
- `inject_forced_preempt_interrupt()` / `request_interrupt_window()` / `interrupt_window_ready()` - Host-side async forced-preempt injection helpers for loaded donor reclaim
- Each vCPU gets a separate boot stack (16KB, grows downward from `STACK_TOP`)

### ForcedPreemption (vcpu.rs)
Per-vCPU pending-bit helper used by host vCPU threads to stage and inject the guest forced-preempt vector before re-entering `KVM_RUN`.

### Regs (regs.rs)
Low-level x86_64 register configuration for long mode (CR0, CR4, EFER, segment registers). See source for constant details.

### KvmContext (kvm.rs)
KVM initialization and VM creation.
- Validates KVM API version (12)
- Checks `KVM_CAP_USER_MEMORY` capability
- `create_vm()` - Create new VM file descriptor
- `supported_cpuid()` - Process-wide immutable cache for `KVM_GET_SUPPORTED_CPUID`; callers must still program the returned template into every vCPU with `KVM_SET_CPUID2`.

### MemoryRegion (memory.rs)
Guest physical memory management.
- Page-aligned allocation
- Identity-mapped 4-level page tables with 3-phase setup:
  1. Base infrastructure (PD[0]) with 4KB PT[0] for low GPA ranges (null guard, PT, BootInfo, Metrics, GDT, CP, boot stacks)
  2. Binary loaded at 0x200000, maps PD[1..B] as 2MB huge pages (RW)
  3. Stacks start after binary (PD[B+1..K]) with 4KB PTEs (thread stacks with guard pages, starts at binary_end_aligned)
  4. Huge page (2MB) mappings for heap (PD[K+1..N]) and network regions
- Single memory slot covering all guest memory

### Loader (loader.rs)
ELF binary loader using the `goblin` crate.
- Parses ELF headers and program headers
- Loads loadable segments into guest memory
- Extracts entry point address for vCPU initialization

### Startup metrics (metrics.rs)
- Guest probes remain raw guest TSC values captured in FluxOS and normalized to the host timeline only in host collection
- Host TSC conversion uses the resolved `HostTscKHz` from `host_tsc.rs`; `metrics.rs` only consumes the value for conversion and metrics-block publication.
- `StartupHostTimestamps` stores host-owned raw create/boot markers plus warm-path provenance for benchmark reporting
- `collect_metrics_with_startup()` combines guest probes with host raw markers to derive explicit startup sub-phases and the canonical benchmark latency
- `MetricsBlockHeader` is no longer used to export named boot timing markers; host-owned startup state is the only boot-timing source of truth

### VmExit
Exit reasons from `run_vcpu()`:
- `Halt` - Guest executed HLT (Idle yield)
- `Shutdown` - Triple fault or VM shutdown
- `IoOut` - Port I/O write (serial at `0x3f8`, control at `CONTROL_PORT`, shutdown at `SHUTDOWN_PORT`, net ports)
- `MmioWrite` / `MmioRead` - Memory-mapped I/O (control plane at `CONTROL_PLANE_BASE`)

### VmOutput
Result from `Vm::run()` containing VM execution output:
- `serial_output: String` - All serial output captured from guest (UART 0x3f8)
- `shutdown_reason: ShutdownReason` - Why the VM stopped (`Halted`, `Shutdown`, `Error(String)`)

**Note on Shutdown**: VM shutdown is triggered by the guest writing to `SHUTDOWN_PORT` (0x520), not by executing `HLT` on the BSP. All `HLT` instructions from the guest are treated as idle yields.

## Build System (build.rs)

The VMM's `build.rs` automatically builds FluxOS and all guest-app examples before compiling the VMM crate. See `hyperflux-guest-apps/AGENTS.md` for the full example list and instructions on adding new examples.

## Tests

```bash
cargo test -p hyperflux-vmm -- --test-threads=1
```

The crate owns both unit and integration coverage. Integration tests use
`Vm::run()` for parallel vCPU execution.

**Note**: `--test-threads=1` is required because KVM-based tests cannot run concurrently on the same machine.

### Unit Tests (110 tests in src/)

| Module          | Count | Description                                           |
| --------------- | ----- | ----------------------------------------------------- |
| `vm.rs`         | 20    | VM creation, vCPU setup, memory validation, boot-info, networking reset |
| `orchestrator.rs` | 15  | Policy engine, metrics aggregation, config, hysteresis |
| `net_backend.rs`  | 24  | Queue-group ABI backend, epoll reactor, command/completion handling |
| `control.rs`    | 27   | Control plane operations, lifecycle helpers, stale-status handling |
| `kflux.rs`      | 8     | SHM layout, ioctl constants, pending-abort bookkeeping |
| `loader.rs`     | 1     | ELF loading                                            |
| `memory.rs`     | 9     | Hybrid PT geometry and identity-mapping layout         |
| `metrics.rs`    | 6     | Probe parsing and startup phase reporting              |

### Integration Tests

| Test File | Scope |
|-----------|-------|
| `core_pinning.rs` | CPU affinity, vCPU lifecycle, bounded park-ack, thread-safety |
| `fluxos_api.rs` | Stable/advisory FluxOS API thread, sync, channel, configuration, cancellation, and timing coverage |
| `fluxos_core_reallocation.rs` | Orchestrator policy, metrics, hysteresis, constraints |
| `fluxos_control_plane.rs` | Parking, yield, forced-preempt, wake cycles, spinning-vCPU idle-wait policy |
| `fluxos_heap.rs` | 3-layer heap allocator validation |
| `fluxos_guest_apps.rs` | Guest threading, coordination, work stealing, closures |
| `page_alloc_logic.rs` | Page allocation logic |
| `fluxos_boot.rs` | Single/multi-vCPU boot |
| `fluxos_tcache.rs` | Stack/thread reuse, cross-vCPU, guard-page, OOM, churn |
| `common/mod.rs` | Test helpers for guest binary loading plus explicit `run_app_unmanaged*` and `run_app*_active_vcpus` execution modes |
