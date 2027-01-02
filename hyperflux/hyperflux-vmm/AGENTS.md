# hyperflux-vmm

Host VMM library for KVM memory, vCPU lifecycle, control-plane state, orchestration,
and kFlux bindings. Fluxion owns production scheduling; `Vm::run()` supports direct
execution and integration tests.

## Lifecycle contracts

`control.rs` owns host lifecycle state. A late guest `Running` acknowledgement
must not clear a newer `ParkRequest`. `Yielded` needs an explicit wake but is not
reclaim-safe; only guest `ParkAck` followed by host `Parked` leaves all its work movable.
A guest that does not park in time is taken out of `KVM_RUN` by its own host thread
(`Stopped`). Its core can be given away, but the thread it was running is frozen with
it and may hold locks, so policy reports it as waiting work and wakes it first.
No work for a guest may run on a core that its VM does not have, in the guest or in the
host. So the handler of a guest call gets a `HostCall` and calls `step()` between the
parts of long work. The thread can lose its core only there.
A vCPU thread must not make a system call that can sleep, such as one for a disk. Its
core would be idle meanwhile, and the end of the call would wake the thread without a
decision of the scheduler. Other threads finish such calls: see
[how VMs read files](docs/file-io.md). At the end they raise an event in the VM's
`HostEvents` and wake nobody. A running vCPU takes the event; if there is none, or all
compute, the planner sees a waiting event as work that any vCPU can do.
Such a call writes its data and its response straight into the memory of the guest, and can
outlive the VM. So it holds a reference to that memory (`GuestMemory`), and a VM whose memory
is to be used again first asks `AttachedDirState::close()` whether any call is still under
way. If so, Fluxion's recycler keeps the VM until the call has ended.
For a small file, leaving the VM costs the guest more than all that the host does. So an
answer brings what the guest will probably ask next, and a new operation should do so too:
see `OP_OPEN` and `OP_OPEN_LIST`. `AttachedDirState::calls()` counts the calls for tests, and
`new_calls()` those that a guest left to the driver without waiting for an answer.
`Activating(core)` reserves placement until the backend completes the wake.
The dataplane and the vCPU's own thread both change this state, so every transition
is a compare-exchange from the state it was decided on. A plain store can erase a
`Yielded` that the vCPU thread just recorded and leave that thread asleep for good.
Late ParkAck notifications preserve newer wake state and commands; guest command
consumption precedes ParkAck, so host acknowledgement must not clear `Activate`.
Use `needs_explicit_wake`, `is_reclaim_safe_for_transfer`, and `is_voluntary_idle`
in policy code rather than treating all inactive states alike.

Shared control-block reads validate the ABI. Packet timer deadline polling uses bounded,
fallible snapshots and skips in-progress writers. Packet progress publication uses
the selected lane when valid, falling back to the global block only when unscoped
or unavailable. See [common ABI ownership](../hyperflux-common/AGENTS.md).

Guest `HLT` is an idle yield, including on the BSP. Guest shutdown uses
`SHUTDOWN_PORT`, with a code that tells the end of the program from a panic, and the
exit status. Both end the VM, in `Vm::run()` and in Fluxion. `VCpu::run` answers
reads of the wall clock (`CLOCK_PORT`) itself, so run loops need no code for it.
Forced-preempt
state in `vcpu.rs` stages the interrupt before re-entering `KVM_RUN` and handles
interrupt-window readiness.

## Memory and boot

`vm.rs`, `memory.rs`, and `loader.rs` own guest setup. Validate `MemoryLayout` and
per-vCPU stack bounds both during creation and vCPU setup. Keep low-GPA and stack
guard pages under 4 KiB mappings; binary/heap/network mappings use the configured
huge-page layout. Program cached supported CPUID into every vCPU.

A recycled VM must not show a guest anything of the previous one. Guests cannot access
MSRs at all (`KvmContext::create_vm`), and `VcpuResetState` restores every other register
that a guest can change. If guests start to use another part of the CPU, add it there.

`BOOT_INFO_FLAG_STACK_POOL_CLEAN` is a one-time assertion about the final stack-pool
range. Full reset establishes cleanliness; warm reset requires a pre-cleaned shell.
`load_elf()`/layout finalization rewrites BootInfo for the final range. Mark guest
memory dirty before later metadata rewrites once guest execution may have started.

`BOOT_INFO_FLAG_NET_REGION_HOST_INIT` requires the backend to initialize the dynamic
network region before guest entry. Resets rebuild that region. Neither proof may
be inferred from guest-mutable BootInfo after execution.

## Timebase and measurements

`host_tsc.rs` owns host timing. `HostTscSource::Auto` resolves a process-cached
calibration against `CLOCK_MONOTONIC_RAW`; configuration defaults do not calibrate.
Runtime calibration failure is fatal. Do not add sysfs, CPUID frequency, cpuinfo,
or hardcoded fallbacks, or duplicate TSC read helpers elsewhere.

Guest probes remain raw guest TSC. Normalize through `tsc_offset` during host
collection. Host startup markers and warm provenance own startup timing;
`MetricsBlockHeader` does not provide named boot timestamps.

## Backend and policy changes

- For kFlux, read [kernel contracts](../kflux/AGENTS.md). `src/kflux.rs` must match
  the C shared-memory layout exactly; pending grants and processed commands have
  distinct completion semantics.
- For Packet drains, initialization, or buffer ownership, read
  [Packet backend contracts](docs/packet-backend.md). Borrowed refs expire when
  their synchronous callback returns. Retained leases have a separate lifetime;
  release host tokens only after routing/copy completes. Staged RX heads publish
  before progress/wake accounting, and retry suffixes need owned storage.
- `src/orchestrator.rs` owns priority, donor/recipient selection, floors, limits,
  hysteresis, and reservation rollback. Respect recipient placement constraints
  on both free-pool and donor grants. Take a core first from a vCPU whose thread sleeps
  in the host, also for a sibling, before one from another VM. Then prefer the one with
  the fewest pinned threads: running siblings take over its movable ones, but nothing
  else can run these.
  A core that a VM gets goes to its vCPUs with waiting threads in turn. If the VM gets
  no more cores, work that has waited for a turn (1 ms) takes the core of the sibling
  that has had one the longest. Every vCPU with work must run after a bounded time,
  whatever the threads of the others do.
  A VM without any core takes turns too: it gets the core of a VM of the same or a lower
  class after a turn, not after the pair cooldown, which only holds back extra cores. The
  VM that got a core the longest ago is next, not the one with the most urgent work:
  packets always look urgent. Prefer a donor that keeps another core.
  Every VM gets one core at a time: one per pass, and none until the guest has noticed
  the last one, for at most `min_hold_time`. The delay that the core was granted for
  stays visible until then. Only an LC VM with a delay at the fast-reclaim level gets
  several at once. How long a VM has been running makes no difference.
- Planning and metrics collection run on Fluxion's dataplane thread, which
  forwards no packet meanwhile. Keep per-pass work proportional to what
  changed: no allocation on a pass that plans nothing, and no guest read
  beyond the fields policy uses. The planner returns before its pool and
  donor phases when no VM asks for a core.

## Build and tests

`build.rs` builds FluxOS and registered guest examples, and with the feature `std-guests`
those in `fluxos-std/guests`. See [guest apps](../hyperflux-guest-apps/AGENTS.md) when
adding a fixture.
Use `just test vmm` from the root or a focused Cargo test here in the host workspace.
KVM tests require `--test-threads=1`; they cannot run concurrently on the same host.
`tests/common/mod.rs` distinguishes unmanaged execution from explicitly active-vCPU
helpers. Select the helper that exercises the intended admission path.
