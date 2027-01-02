# Fluxion

Fluxion owns VM lifecycle, core allocation, and host Packet routing. The control
server sends requests to the dedicated dataplane thread; network progress requests
also enter scheduler-owned wake handling.

## Lifecycle and allocation

- Keep VM lifecycle and allocation mutations on the dataplane thread. Control
  connections use independent blocking handlers and the command queue, so a
  long-lived client cannot prevent other clients from connecting.
- A control client can boot any guest and attach any directory Fluxion can read,
  so the socket admits only root and the user who started Fluxion (`SUDO_UID`
  under sudo). `--socket-group` adds one group. Never make it world-writable.
- `cmd_create()` admits the guarantee budget. Boot arms zero-core admission and
  returns `BootPending`; the scheduler grants the first active vCPU. Cold kFlux
  threads attach through `KFLUX_IOC_START`, with initial waiter readiness published
  before allocator-visible `BootPending`.
- `Activating(core)` reserves a core while backend admission is pending. It becomes
  active capacity only on completion. Use control-plane semantic helpers for idle,
  explicit-wake, and reclaim-safe states; see [VMM](../hyperflux-vmm/AGENTS.md).
- `ManagedVm.vm` must be declared before `control` for drop safety. A VM may only be
  freed when all its vCPU threads have exited, and a warm shell only be reused when they
  have parked. Repeatedly abort kFlux waiters and signal threads until then.
- A VM that stops by itself (the program ended, panic, KVM shutdown, vCPU error) ends
  only one vCPU thread. `cleanup_stopped_vms()` ends the others from the slow pass
  without waiting for them; each keeps its core until it is gone.
- Then it is freed like a destroyed VM. Until `destroy`, a `StoppedVm` keeps what the
  commands show of it: its name, output, metrics, network counters and `VmInfo::ending`.
  A VM that faulted keeps its memory until `destroy`.
- SIGTERM and SIGINT request the same orderly teardown as the `shutdown`
  command; a second signal ends the process at once. Teardown frees every VM's
  memory and can take seconds, so stop tooling should wait for the daemon to
  exit after a delivered shutdown before signalling it.
- `main()` holds the `ControlFiles` and drops them last, which removes the socket and
  the pidfile. After a crash the next start replaces them; never write into old ones.
- Destroy takes a VM off its cores on the dataplane thread, then hands the VM to the
  warm pool's recycler thread with `WarmPool::retire()`. Freeing a VM or cleaning
  its shell there would stop scheduling and packet forwarding for every other VM.
  To take it off, the dataplane waits until the vCPU threads have ended. That is short
  only because none of them sleeps in a system call, for example for a disk; see
  [the VMM guide](../hyperflux-vmm/AGENTS.md).
- The recycler runs full `Vm::reset()` before pool reuse and drops a shell if the
  reset or the pre-warm fails. A warm shell cannot carry tenant state into another VM.
- Pre-warm runs a vCPU on the control core. Never activate a vCPU through kFlux on
  a core the scheduler did not grant: it overwrites the command slot of the VM
  that holds the core, and waits for as long as that VM is busy.
- Install the SIGUSR1 handler before spawning vCPU threads. For kFlux forced
  preemption, capture the donor's processed generation and TID before publishing
  a recipient. Signal that exact owner and never retarget after `ESTALE`. If the
  donor still has the core by its state then, signal the donor's own thread: it slept
  for a moment in the host, for example for a lock, so kFlux started the recipient, and
  now both share the core.
  Affinity fallback uses TID signals.
- A handoff is pending until it completes: `actuate()` stages the recipient
  and returns, and `poll_pending_grants()` keeps asking the donor for the
  core, then stops its vCPU after `PARK_DEADLINE`. Never hand the core back to the
  donor. A command that must report the outcome polls with `wait_for_handoffs()`.
- The threads that read files for VMs run on the control core, or on the one from
  `--io-core`, which no VM gets; never on the dataplane core. See
  [how VMs read files](../hyperflux-vmm/docs/file-io.md).
- `guaranteed_cores` reserves a floor; `max_cores` is VM width; `spinning_vcpus`
  controls guest voluntary idle yield. `allowed_cores` constrains physical placement.
  Live core-set updates reassign reservations before committing and re-home
  active vCPUs from disallowed cores. Use the strict pool-aware CPU-list parser.

## Time slices

`interrupt_for_waiting_work()` interrupts a thread that has used up the time slice of its
VM while other work waits that its vCPU could run: a ready thread or an ended sleep on the
same vCPU, network work in the lanes that it handles, a movable thread on a vCPU without
a core, or an event that the host has raised, such as the end of a file read. This rule holds for both classes; only the default slice differs.
[The benchmark](../../bench/time-slice/README.md) explains the trade-off and measures it,
because the cost depends on the machine.

Network work is a due Packet timer, unread packets in a lane from which the guest has
taken none for a time slice, or room in a TX ring that the guest waits for and has not
noticed. Whether a thread waits for them does not matter: the network stack also has to
answer new connections and to send lost packets again.

An interrupt does not help a thread that no running vCPU can take over, because it is
pinned or was frozen when the host stopped its vCPU. The planner lets the vCPUs of a VM
take turns for that.

## Dataplane timing

`dataplane.rs` separates every-iteration control/wake/grant work from policy sampling
gated by `poll_interval_us`. The first slow pass fires immediately;
`FLUXION_POLL_US=0` disables the gate for comparison. Keep slow-pass free-core
scratch bitmap-based and allocation-light. Backend grant completion, zero-core
wakes, and control handling must not wait for policy sampling.

The policy pass forwards packets between its stages: after metrics collection
and before each actuated decision. Frames otherwise wait for the whole pass,
and LC latency follows the time this thread does not forward. The forwarding
helper runs no wake rule and no policy, so the metrics snapshot a plan reads
stays valid across it. A take does not wait for the donor.

Resolve the calibrated host TSC through `hyperflux-vmm::host_tsc`, pass it to the
warm pool and VMs, and fail startup on calibration failure. Keep startup markers
raw and host-owned, with warm-path provenance; derive durations during reporting.

## Packet work

Read [Packet routing and DPDK operations](docs/packet.md) before changing routing,
batching, flow steering, wake suppression, or running a live NIC experiment.
Default builds do not require DPDK; enabled builds use the repo-local DPDK build.

Keep routing host-owned and validate descriptor hints. PacketService copies into
the destination VM's RX arena before publishing target heads, runtime progress,
and wake/retry accounting. Release retained source tokens only after target copy
or owned retry storage. RX progress is per lane on empty-to-nonempty transitions.
A valid zero TX activity mask can skip the backend mutex; hints never authorize
source-set pruning or skipping descriptor validation.

A guest thread blocked on packet readiness (an RX or TX waiter) is wake interest,
not work: the packet service wakes the VM when a frame or TX space arrives. Only
queued RX frames, due timers, and pending external wakes ask for a core; a TX
waiter behind queued frames only protects its VM's cores. Counting waiters as work
would keep waking idle servers that have nothing to do.

A busy RX lane whose progress owner is running asks for no vCPU of its own: the
owner drains it, and queued-frame age requests more cores like any other work.
Only a VM with no running vCPU flags its busy lanes for a wake; waking one vCPU
per busy lane would spread LC over cores it does not need.

Where another VM has a vCPU waiting for a core, re-wake a yielded vCPU only for
demand that no running vCPU of its VM will take, and pick the VM's most recently
yielded vCPU whatever lane the demand is on. Recent traffic on a lane is a reason
to re-wake only where no other VM could use the core. A core lease holds its core
only while its VM has no vCPU running or starting.

Retained-source sweeps use the bounded refill and 64-frame host burst budget.
Changes to the refill bound or target classification need the existing guarded
2x2/4x4 performance/liveness matrix. Keep diagnostic fast-pass and PacketService
TSC timing off for throughput gates. Due guest TCP deadlines publish runtime
progress and schedule zero-core wakes; future timers do not require residency.

## Monitoring

Control threads answer `core_stats` from shared counters, so polling it never waits
for the dataplane or delays it. Keep it so: the dataplane and the vCPU threads only
add to counters, and take no lock that a reader holds. The numbers are totals;
clients subtract, and the daemon keeps nothing per client.

Run time comes from `ControlPlane`'s state changes. A state in which a vCPU
occupies its core must count in `VcpuState::running_core`. Change a VM's status with
`ManagedVm::set_status`, or monitoring misses it.

## Source pointers

- `src/control.rs` and [hf-ctl](../hf-ctl/AGENTS.md): wire commands, identity, config.
- `src/dataplane.rs`: policy passes, admission, transfer, metrics.
- `src/monitor.rs`, `../hyperflux-vmm/src/core_usage.rs`: core usage for monitoring.
- `src/managed_vm.rs`, `src/warm_pool.rs`, `src/vcpu_spawner.rs`: thread and shell lifetime.
- `src/topology.rs`: topology, startup affinity, and placement constraints.

Use root test recipes; Fluxion tests require the `testing` feature. The production
build excludes the deterministic pre-`KVM_RUN` test gate.
