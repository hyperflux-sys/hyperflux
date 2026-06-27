# hyperflux-fluxos

FluxOS - Lightweight guest LibOS for HyperFlux.

## Purpose

A minimal library OS that runs inside HyperFlux VMs, providing:
- Cooperative multithreading with per-vCPU local schedulers plus a blocked-task foundation
- Stable guest-facing modules: `thread`, `sync`, `time`, `net`, `hint`, and logging macros
- Stable runtime-capacity reporting via `fluxos::runtime::{configured_vcpus,capacity,wait_for_capacity_change}`
- Stable boot/runtime config access via `fluxos::runtime::{args,env,env_var,config_blob}`
- Power APIs: `park()`, `park_timeout()`, `WaitQueue`, `Notify`, `Condvar`, `Semaphore`, `Barrier`
- Ergonomic `entry!` macro for guest application boot
- Safe parking protocol for vCPU management
- Async forced-preemption path for non-yielding donor reclaim
- Voluntary yield for idle core reclamation
- MMIO-based control plane communication with VMM
- Guest-side networking: typed `Ipv4Addr` / `SocketAddrV4`, blocking `TcpStream` / `TcpListener`, and `try_*` power-user methods
- Guest-local advisory extensions under `fluxos::advisory` and experimental hooks under `fluxos::experimental`

## Dual Role

FluxOS serves as both a **library crate** and a **minimal guest kernel**:
- **Library** (`lib.rs`): Exports threading/scheduling/networking APIs for guest applications in `hyperflux-guest-apps`
- **Kernel**: Manages vCPU state, hardware exceptions, and the control plane interface with Fluxion

## Building

```bash
rustup target add x86_64-unknown-none
cd hyperflux-fluxos
cargo build --release
```

Binary output: `target/x86_64-unknown-none/release/hyperflux-fluxos`

## Memory Layout

Uses constants from `hyperflux-common` (see `hyperflux-common/AGENTS.md` for exact addresses):
- ELF at `GUEST_CODE_START` (0x200000), control plane at `CONTROL_PLANE_BASE` (0xF0000)
- Stack pool: grows UP from `binary_end_aligned` toward `stack_pd_boundary` (25% of M)
- Heap pool: starts at `stack_pd_boundary` (runtime from `BootInfo`), ends at `net_region_base` (grows UP with 2MB huge pages)
- Thread stacks: 128KB each (including 4KB guard page) allocated from stack pool

## API Surface

- Stable guest APIs:
  - `thread`: movable spawn, hard-pinned spawn (`spawn_pinned*`), join, yield, park/unpark, batch/head spawn, current-thread handles, and non-blocking/timed join helpers
  - `sync`: `Mutex`, `Condvar`, `Barrier`, `Semaphore`, `Notify`, `WaitQueue`, `CancellationToken`, close-aware `mpsc`, close-aware `oneshot`, `Once`
  - `time`: monotonic `Instant`, `Deadline`, `Interval`, `sleep`, `sleep_until`, and cancelable deadline/ticker waits
  - `net`: `Ipv4Addr`, `SocketAddrV4`, `TcpStream`, `TcpListener`, `try_send`, `try_recv`, `try_accept`
  - `hint`: `spin_loop()`
  - `fluxos::advisory`: task class and parallelism hints
  - `fluxos::experimental`: vCPU id, metrics/probes, benchmark hooks, and allocator/runtime internals for probes/tests
- Internal runtime modules:
  - `interrupts`, `context`, `sched`, `percpu`, `stack_pool`, `stack_guard`, `thread_alloc`, `page_pool`, `slab`, `global_heap`, `tcache`
  - Treat these as implementation details unless an example/test explicitly routes through `fluxos::experimental`

### Heap Allocator Architecture (3-layer design)

```
FluxHeapAllocator (#[global_allocator])
  └─ per-vCPU magazine cache (fast path, lock-free)
       └─ SlabAllocator (15 size classes, per-class locks)
            └─ PageAllocator (bitmap, heap pool pages)
```

**Feature flags**: `alloc-slab` (default) selects the slab-based allocator; `alloc-buddy` selects an alternative buddy allocator.

### Networking Architecture (net.rs)

```
Guest (FluxOS net.rs)                    Host (reactor / PacketService)
┌────────────────────────┐              ┌──────────────────────────────┐
│ Packet TCP/IP stack    │──frames────> │ PacketService local/DPDK I/O │
│ readiness wait events  │<─wake/deadline│ scheduler-owned wake path    │
└────────────────────────┘              └──────────────────────────────┘
```

**Data path:**
1. `Packet` runs a FluxOS-owned Caladan-style Ethernet/ARP/IPv4/TCP stack. Canonical TX queues publish compact frame descriptors from guest-owned Packet lanes. For lane counts with layout headroom, the default TX path can render application data directly into an extra per-lane retained TX payload slot that backs TCP unacked payload until ACK; the descriptor ring slot is released after Fluxion drains the frame, so TCP lifetime no longer blocks descriptor-ring reuse. TCP control/ARP frames use the same VM-private retained TX pool with a host-release descriptor hint; FluxOS keeps the retained-slot ownership bit set until it consumes the host-published TX release bitmap bit after Fluxion's synchronous handoff completes. Consecutive already-pending host-release control frames can share the same prepared Packet TX commit window, so FluxOS writes the descriptors under one lane owner and publishes the TX head/activity hint once at finish; this does not defer softirq/timer work to wait for coalescing. Retransmission copies out of the retained payload slot before queueing a retry instead of duplicating retained-slot ownership. Set `HYPERFLUX_PACKET_TX_RETAINED_SLOTS=0` only for A/B fallback to queued TX staging. Canonical direct RX lane owners parse the receiving VM's RX Packet slot under a callback-scoped borrow and advance the shared RX descriptor tail after parsing. TCP in-order receive data can retain the target VM's Packet RX buffer as `RxPayload::PacketBuf`; FluxOS publishes a release bit after app receive consumes the chunk, and the host validates that bit against its in-use bitmap before reusing the buffer. The fallback queued RX dispatcher still materializes owned frames.
2. Packet TX is host-polled: FluxOS publishes Ethernet-frame descriptors and does not ring the per-frame `NET_DOORBELL_PORT`. TX descriptors carry advisory flow-hash and destination-IPv4 hints; Fluxion validates those hints before using them for RX lane steering or same-host target lookup. After publishing a descriptor batch, FluxOS marks the lane in `NetPacketTxActivity` with a load-guarded activity-bit update; Fluxion treats this only as a compact-polling hint, not as routing authority.
3. Fluxion's PacketService drains VM TX rings, performs same-host local switching, or forwards owned copies to the optional DPDK backend.
4. Packet blocking APIs park on readiness events; runtime TCP timers are published through `RuntimeDeadlineBlock`, and host RX/TX/timer progress is consumed through scheduler-owned Packet softirq work instead of runnable fake pressure.
5. Packet TCP state is shard-local, but the old smoltcp-era monolithic shard lock is gone. RX ingress, stream/listener readiness metadata, and the TCP stack use separate non-preemptible spinlock domains; the stack exposes an internally synchronized `&self` API. Listener backlog is represented as admission credits plus accepted queues, so backlog hints do not preallocate full per-connection buffers.

**Control path:**
- `Connect`, `Bind`, `Listen`, `Accept`, `Close`, and `Shutdown` are sequence-numbered `NetCommand`s on the command ring.
- Host replies arrive on the completion ring as `NetCompletion`s.
- Packet guest progress profiling is off by default. Set `HYPERFLUX_NET_PROFILE=1` in the VM boot env to publish `NetDeviceProfile` counters through Fluxion `Info.packet_vms[*].profile`, including RX/TX copy accounting (app receive copies, TCP payload staging, and TCP TX final-frame render copies), source-side TX publish-permit and try_send/flush batch shape, host-local checksum-unnecessary skips, mbuf-pool reuse, TCP queue high-water marks, and TCP ACK/control reason attribution.

## Guest Application Entry Point

The `entry!` macro provides ergonomic application entry points with automatic BSS clearing, scheduler init, and panic handler. It spawns the user's `main()` function as the first uThread and then enters the scheduler loop on the boot stack.

- `entry!(main)` — runtime-driven application entry; `main()` runs as a uThread on vCPU 0, while any additional admitted vCPUs initialize their local schedulers and enter scheduler loops when the host wakes them.

**Note**:
1. `main()` is a regular uThread: `spawn()`, blocked sync APIs, and `JoinHandle::join()` work naturally within it.
2. When `main()` returns, the guest automatically writes to `SHUTDOWN_PORT` (0x520) to signal VM shutdown.
3. Applications using `entry!` must NOT define their own `#[panic_handler]` or `_start`.

## Threading

- `spawn(fn()) -> Result<JoinHandle, SpawnError>` — movable function-pointer spawn
- `spawn_detached(fn()) -> Result<(), SpawnError>` — movable function-pointer spawn without `JoinHandle` / `JoinState`
- `spawn_closure(Box<dyn FnOnce()>) -> Result<JoinHandle, SpawnError>` — movable closure-based spawn (double-boxing for thin pointer in r12)
- `spawn_pinned(fn()) -> Result<JoinHandle, SpawnError>` / `spawn_pinned_closure(...)` — hard-pin work to the current guest vCPU; pinned threads are not stolen and can strand while that vCPU is quiesced
- `spawn_head()` / `spawn_batch()` — power-user scheduling helpers
- `JoinHandle::{join,is_finished,try_join,join_timeout,detach}` — blocking plus polling/timed lifecycle helpers; `join()` remains the consuming path
- `JoinHandle::{join_cancelable,join_timeout_cancelable}` — cooperative cancellation-aware join helpers
- `yield_now()` / `yield_to_ready()` — cooperative fairness hints; `yield_to_ready()` places the caller behind already-ready local work; by default deferred-ready threads re-enter the normal run queue for Caladan-style queue-delay visibility and work stealing, while `HYPERFLUX_LOCAL_HANDOFF_QUEUE=1` restores the private same-vCPU handoff queue
- `park()` / `park_timeout()` / `park_cancelable()` / `park_timeout_cancelable()` / `UnparkHandle::unpark()` — low-level blocked-thread primitives used by `sync` and `time`
- `fluxos::runtime::configured_vcpus()` — boot-time configured guest vCPU count
- `fluxos::runtime::capacity()` / `wait_for_capacity_change()` — live host-published capacity snapshot (active/quiesced/generation)
- `fluxos::runtime::{args,env,env_var,config_blob}` — immutable boot-time config surface written by the VMM
- `fluxos::runtime::{shutdown_token,signal_shutdown}` — guest-local cooperative shutdown signal; does not directly terminate the VM

## Advisory TODO

`fluxos::advisory::{TaskClass, parallelism_hint}` remains metadata-only today. The scheduler and host policy do not yet consume these hints for placement or allocation decisions; document future enforcement work before relying on them semantically.

## Boot Config

- FluxOS now reads immutable boot config metadata from `BootInfo::{config_base,config_len,flags}` and parses the payload from the dedicated `BOOT_CONFIG_BASE` region.
- Args/env/config blob are boot-time only in v1. There is no host-driven runtime config mutation path yet.
- `BOOT_INFO_FLAG_STACK_POOL_CLEAN` is consumed once during BSP early boot before guest app code runs. It lets initial scheduler-stack setup skip redundant zero-fill only when the VMM asserted the stack pool is already clean; scheduler reentry must still scrub stacks and must not reread guest-visible BootInfo.
- `BOOT_INFO_FLAG_NET_REGION_HOST_INIT` is consumed once during BSP scheduler entry before guest app code runs. It lets Packet networking validate the VMM-published `NetRegionHeader`, `NetDeviceConfig`, status, wake/profile blocks, and Packet lane metadata instead of reparsing internal boot-env strings and rewriting the same shared-region headers. Do not reread it after guest code can mutate BootInfo.

## Networking

Guest-side TCP via the queue-group shared-memory ABI:
- `TcpStream`: `connect(SocketAddrV4)`, `connect_raw(ip, port)`, `send`, `recv`, `try_send`, `try_recv`, `close`
- `TcpListener`: `bind(port, backlog)`, `accept`, `try_accept`, `close`

New networked workloads use `Packet`, which runs the FluxOS TCP/IP stack over a shared-memory Ethernet device with static IPv4/MAC/effective MTU provided in `NetDeviceConfig`; blocking Packet connect/send/recv/accept park on per-socket readiness events instead of yield-looping. When the VMM sets `BOOT_INFO_FLAG_NET_REGION_HOST_INIT`, Packet init treats `NetDeviceConfig`, `NetRegionHeader.packet_buf_size`, and lane metadata as host-authoritative after ABI/header validation, and skips legacy command/connection-table reset because Packet APIs do not use the host-socket rings. The Packet TCP behavior is Caladan-parity for the benchmark path: MSS and window-scale negotiation, RFC-style acceptability/RST handling, bounded out-of-order receive drain, delayed ACKs, zero-window probes, fast retransmit, RTO retransmit, and full close-state coverage through `CLOSING`/`TIME_WAIT`. Jumbo MTUs are host-policy controlled; FluxOS sizes TX/RX shared-memory frame copies, TCP MSS, and TCP mbuf capacity from the host-published effective MTU/slot size. VMs default to disabled networking unless Packet is configured explicitly. Packet lane count is topology-derived as `min(configured_vcpus, 64)`, matching the runtime progress lane space; workload scripts and guest boot env do not select Packet lane counts.

Packet mode is host-polled: FluxOS publishes TX descriptors without ringing the per-packet network doorbell, and TX/RX descriptors are partitioned by Packet lane. TX publication follows Caladan's single-producer queue rule: one logical Packet-lane owner reserves, fills, and advances the shared TX ring while preemption is disabled; competing flushers leave the pending frame queued in order instead of sharing the ring head. FluxOS writes a Caladan-style destination-IPv4 hint into each IPv4 TX descriptor alongside the flow-hash hint; it is an advisory classification hint, not guest routing authority. Prepared retained data frames and consecutive host-release control frames publish the ring head once at commit-batch finish, not once per descriptor. Keep the prepared retained commit window as a bounded per-lane producer window; Caladan's 64-frame global burst discipline is enforced at the VMM/Fluxion handoff boundary, not by letting one guest lane monopolize a whole host callback. After advancing the TX head, FluxOS marks the lane in `NetPacketTxActivity` with a load-guarded activity-bit update so Fluxion can avoid scanning inactive TX lanes. Marking only empty-to-nonempty reservations is unsafe: Fluxion can drain the old descriptors and clear the bit while a later reserved descriptor has not yet advanced the head. The default retained-TX path may retain the sending VM's own extra Packet TX payload slot as TCP unacked payload storage until ACK, which removes the final TCP TX frame-render copy without coupling descriptor-ring slot reuse to TCP lifetime. Small control frames can use retained TX with host-release completion, so descriptor-tail reuse no longer depends on ring-backed control-frame lifetime either. `HYPERFLUX_PACKET_TX_RETAINED_SLOTS=0` is the diagnostic fallback. Future physical-NIC borrowed-buffer work still needs explicit host/NIC completion and VM-generation handling rather than directpath, cross-VM sharing, descriptor-ring lifetime coupling, or delay-based coalescing. RX consumption follows the matching single-consumer queue rule: one logical Packet-lane owner borrows a shared RX descriptor for immediate Packet TCP processing and advances the RX descriptor tail while preemption is disabled; competing pollers report contention instead of sharing the ring tail. RX descriptor-tail advancement means only "descriptor consumed"; retained Packet RX buffers are returned through the per-lane release bitmap after TCP/app receive lifetime ends. This removes the `guest_tcp_rx_payload` copy while preserving VM boundaries: the buffer is owned by the receiving VM's Packet arena, not by another VM or the NIC. The current Ethernet-mode multi-lane runtime consumes host-steered per-lane RX rings directly; the bounded guest RX dispatcher remains only as a fallback for non-direct paths and is the path that still copies complete frames into guest-owned queued storage. Packet progress is Caladan-style: `net::poll()` publishes the minimum shard-local TCP timer as a guest-owned `RuntimeDeadlineBlock` deadline, while Fluxion publishes Packet RX/TX-space/timer progress sequences through `RuntimeProgressBlock` and `RuntimeProgressLaneBlock`. Packet stream `connect`/`send`/`recv` register final waiters while holding the target TCP connection lock, then park after releasing it; this keeps readiness checks and wait-queue insertion atomic with respect to TCP progress. The scheduler runs bounded lane-aware Packet softirqs before app dequeue and before voluntary yield, so TCP/IP progress is runtime work rather than app runqueue pressure. If no uThreads are runnable and only a future Packet timer remains, the scheduler can voluntarily yield the vCPU; Fluxion wakes the VM when the deadline becomes due.

Packet softirq workers are the canonical benchmark path. `HYPERFLUX_PACKET_SOFTIRQ_WORKERS=0` is only a legacy diagnostic fallback to inline scheduler polling, and `HYPERFLUX_PACKET_APP_MISS_KICKS=1` is only a legacy diagnostic path; canonical runs keep app-miss kicks disabled.

Before a Packet VM voluntarily yields with only external I/O waiters, FluxOS follows Caladan's scheduler-poll rule: it runs or schedules lane-aware Packet progress, then polls for a calibrated pre-yield window (`HYPERFLUX_PACKET_IDLE_POLL_US`, default 10 us) so near-arrival RX/timer progress is handled in guest rather than forcing a VM park/wake round trip. `voluntary_yield()` also performs a final Packet softirq-due check immediately before publishing `Yield`; if Packet work is visible, the vCPU stays in FluxOS and schedules/runs that work instead of executing `hlt`. The Packet stack poll budget still bounds each softirq drain; the time window only bounds the final idle wait before yielding to the host.
LC Packet guests may also use `HYPERFLUX_PACKET_RESIDENT_HOLD_US` to keep one temporary VM-local Packet owner resident after recent Packet progress before publishing `Yield`; this is a dynamic Caladan-style residency window, not a permanent `HYPERFLUX_SPINNING_VCPUS` floor.
When Fluxion's default-off Packet runtime-yield checkpoint diagnostic is enabled, Packet `try_send`/`try_recv` success boundaries may observe a host-published runtime-yield request for the current scheduler generation. FluxOS completes that request only if the current vCPU owns the logical Packet lane, Packet softirq source bits are visible for that lane, and a bounded Packet softirq run makes progress. The checkpoint advances the scheduler generation but does not yield the app uThread, route packets, lend cores, or bypass Fluxion authority. Treat this as diagnostic until the guarded matrix is stable; it is intentionally narrower than the rejected broad Packet API-boundary cooperative-yield shape, and a broader before-block completion point was rejected after a 2x2 repeat-gate timeout.

See `hyperflux-common/AGENTS.md` for the queue-group ABI details.

## Threading Model

- Up to `MAX_SUPPORTED_VCPUS` (64) vCPUs
- Thread state: `Dead` → `Ready` → `Running` / `Blocked` → `Dead`
- Dynamic thread allocation via `StackAllocator` (128KB stacks from stack pool)
- Per-vCPU `PerVcpu` struct via GS register holds the scheduler and local state
- Work-stealing enabled: vCPUs can steal threads from other vCPUs' run queues when idle
  or when an inactive sibling is parked/yielded and has movable work to drain
- Local dequeue keeps separate movable/pinned queues for stealing and locality, but selects between their heads by oldest `runnable_tsc` rather than alternation
- Cooperative scheduling for runnable work plus blocked-task wakeups, centralized voluntary idle waits, and async forced preemption for host-driven donor reclaim
- Preemption disabling follows Caladan's `spin_lock_np` rule: mark the per-vCPU `preempt_count` through a direct GS-relative update before entering per-vCPU/tcache or Packet fast-path critical state, and let forced-preempt interrupts set `preempt_pending` when the count is nonzero. SpinLock acquisition also masks local IRQs around the lock/preempt-disable transition so a lock holder cannot be involuntarily descheduled.
- `HYPERFLUX_SPINNING_VCPUS=N` is an optional boot env set by the VMM. It routes all non-forced idle waits through the spin-floor policy: vCPUs above the floor may yield, while the floor itself busy-spins instead of publishing `Yield`. Default `0` uses normal explicit-yield idle boundaries, and forced parking/preemption bypasses the floor.

## vCPU ID Detection

- Post-init: reads from `PerVcpu` struct via `rdgsbase` instruction (`this_vcpu_id()`)
- Early boot: detected from initial RSP offset before GS base setup
- `entry!` macro handles GS base setup automatically

## Context Switching

Context primitives in `context.rs`:
- `context_switch(from, to)`: Saves callee-saved registers to `from`, restores from `to`. Two-way: returns when someone switches back.
- `context_switch_noirq(from, to)`: Same save/restore shape as `context_switch`, but leaves local IRQs disabled. Use this for uThread-to-scheduler handoff so forced-preempt delivery cannot observe half-repaired stack ownership.
- `context_switch_initial(to)`: One-way jump to `to`'s saved context. Never returns.
- `context_switch_nosave(to)`: Restores context from `to` without saving current state. Used for returning to the scheduler.
- `context_switch_nosave_noirq(to)`: One-way scheduler/runtime-stack jump that leaves local IRQs disabled. Used for forced-preempt completion and thread exit.
- `context_switch_to_async(from, to)`: Saves the scheduler continuation and resumes an interrupt-preempted thread via `iretq`.
- `restore_async_context(to)`: Restores an async trap frame and returns to the interrupted instruction stream.

Thread entry: `thread_entry_wrapper` reads the entry function pointer from r12 (set during spawn), calls it, then calls `mark_current_thread_dead()`.

Forced-preempt delivery is additionally gated by per-vCPU preempt ownership (`Scheduler`, `Thread`, `SwitchingToScheduler`, `SwitchingToThread`). The interrupt entry path may async-save only in the coherent `Thread` state with the interrupted frame on the current thread stack; scheduler and handoff windows drop the request and rely on Fluxion to retry if the generation is still stale.

## Control Plane

FluxOS polls MMIO at CONTROL_PLANE_BASE for commands:
- PARK_REQUEST: Enter safe state and acknowledge
- ACTIVATE: Resume scheduling

For loaded donors, the host can also inject a forced-preempt interrupt. FluxOS saves the interrupted uThread into an async context, re-enters the scheduler immediately, and then consumes the already-pending `PARK_REQUEST`.

FluxOS writes status:
- RUNNING: Actively scheduling
- PARK_ACK: Safe to deschedule
- YIELD: No work, idle

The host's `Parked` lifecycle state is derived after `ParkAck`; FluxOS does
not publish a second parked status.
Voluntary `YIELD` is also an inactive-drain boundary for movable guest work:
if work is later enqueued on that yielded vCPU, active sibling schedulers must
be able to steal it without explicitly waking the yielded vCPU.

FluxOS also publishes guest-owned scheduler metrics into the shared control block:
- `runqueue_depth`: runnable uThread count
- `queue_delay_ns`: explicitly guest-owned but held at `0ns` until live publication is added
- `yield_count`: cumulative voluntary yields
- `steal_count`: cumulative work steals
- `read_tsc_serialized()`: RDTSCP + LFENCE serialized timestamp read for benchmarking (CPUID-gated)
- `record_with_value(probe_id, value)`: Publish a pre-computed value to the metrics block (for benchmark probes)
- Expose these to guests through `fluxos::experimental`, not the stable app-facing modules
