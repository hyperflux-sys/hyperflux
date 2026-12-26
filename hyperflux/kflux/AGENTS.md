# kFlux

Kernel module for generation-tagged core actuation through shared memory and
cpuidle polling. `kflux.h` owns the UAPI; `kflux_main.c` owns arbitration and waiters.
Rust bindings live in [`kflux.rs`](../hyperflux-vmm/src/kflux.rs).

## ABI and core ownership

- `struct kflux_shm_core` must exactly match Rust `KfluxShmCore` in field order,
  size, and alignment. Use the header for current API version, fields, and IOCTLs.
- Publish/consume generations with release/acquire ordering. Plain generation
  loads or stores are insufficient even though the mmap mapping is cacheable.
- Access local per-CPU state through `this_cpu_ptr()` in ordinary context and
  `raw_cpu_ptr()` in the preemption-disabled cpuidle callback. Affinity changes
  and pending grants execute on bound target-CPU workers, never in cpuidle or
  IPI context. Keep command and waiter completion local to the target CPU.
- Processing `ACTIVATE` before a managed thread enters START/PARK records a
  task-keyed pending grant. `last_gen` acknowledges processing; `complete_gen`
  advances only when the activation grant completes at the waiter boundary.
- Once START/PARK publishes readiness, a signal-only wake must resleep. Only an
  exact activation, teardown `ABORT_PARK`, or a fatal signal ends the wait; a
  dying waiter clears its own parked marker as an abort would, so a killed
  owner process cannot strand its threads or pin the module. Arbitrary running
  userspace threads must not be admitted as managed waiters.
- Deactivation resets affinity but skips the SIGUSR1 nudge for an already-parked
  waiter. Clearing `running_task` before sleeping prevents interrupts from
  targeting a waiter as a running occupant.
- A thread that exits without parking keeps its `running_task` reference until the
  next command, but no longer counts as an occupant: `busy` must drop, or Fluxion
  never uses the core again.

## Interrupts and teardown

Staged interrupts carry the processed owner's generation and target the kernel's
tracked occupant on that core. Consume stale requests without delivery or leaving
them armed for a later unrelated IPI. The exact-owner signal IOCTL also checks
expected TID and returns `ESTALE` rather than signalling a replacement.

`ABORT_PARK` is a teardown wake without a core grant. Preserve cpuidle backup and
restoration in hijack/unhijack, including error and unload paths. Fluxion must
install its SIGUSR1 handler before spawning vCPU threads.

The cpuidle state uses `CPUIDLE_FLAG_RCU_IDLE` and brackets only its wait with
`ct_cpuidle_enter/exit`. Keep that wait uninstrumented; queue work only after RCU
tracking is restored. Shared-memory-only publication must still wake a worker.
Every callback return leaves IRQs disabled.

Pending grants retain separate list and delayed-work references. Waiters publish
readiness without retaining a target-core grant pointer. Cancel
and drain work before publishing cancellation completion or freeing backing
state. Teardown stops idle notifications and drains workers before dropping
per-CPU owner references.

## Build and live use

Use `just build-kflux` from the root. `make TEST_MODE=1` in this directory builds
the integration variant; it relaxes the normal capability checks and is for the
integration harness. It does not load the module or remove the harness's need
for `sudo` during module/device setup.

Normal device-node permissions govern open; mmap remains capability-gated.
INTR, ABORT_PARK, and SIGNAL_CORE also remain capability-gated in production.
Consult UAPI dispatch code before changing permissions.

The live suites in the root Justfile manage module setup. Manual lab operations
use `sudo insmod kflux.ko` and `sudo rmmod kflux` from this directory. Loading a
module changes host scheduling; use the selected live test's setup/cleanup path
and verify restoration before leaving a run.
