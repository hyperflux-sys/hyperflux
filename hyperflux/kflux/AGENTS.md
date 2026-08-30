# kflux

kFlux kernel module for microsecond-scale VM core scheduling.

## Purpose

A Linux kernel module inspired by Caladan's `ksched` that provides accelerated core scheduling for HyperFlux VMs. Uses shared memory with generation-counter signaling for microsecond-scale core actuation, avoiding syscall overhead in the hot path.

## Architecture

```
Userspace (Fluxion)                    Kernel (kFlux)
┌──────────────────┐                  ┌────────────────────────┐
│ KfluxHandle      │                  │ kflux_main.c            │
│                  │                  │                          │
│  activate():     │──shm write──>    │  cpuidle handler polls   │
│   gen++, action  │                  │  shm gen counter         │
│                  │                  │                          │
│  start():        │──IOC_START──>    │  bootstrap attach wait   │
│                  │                  │  before first KVM_RUN    │
│                  │                  │                          │
│  park():         │──IOC_PARK───>    │  steady-state waiter     │
│                  │                  │  after Yield/ParkAck     │
└──────────────────┘                  └────────────────────────┘
         mmap'd shared memory: kflux_shm_core[256]
```

## Files

### kflux.h (UAPI header)

Defines the user-kernel ABI:

- **Character device**: major 281, minor 0
- **API version**: 7

**Shared memory structure** (`struct kflux_shm_core`, 64-byte aligned):

| Field        | Direction     | Description                           |
| ------------ | ------------- | ------------------------------------- |
| `gen`        | User → Kernel | Generation counter (epoch)            |
| `vcpu_tid`   | User → Kernel | TID of vCPU thread to manage          |
| `action`     | User → Kernel | `IDLE`(0), `ACTIVATE`(1), `DEACTIVATE`(2), `CANCEL`(3) |
| `mwait_hint` | User → Kernel | MWAIT hint for idle power state       |
| `last_gen`   | Kernel → User | Last processed generation             |
| `busy`       | Kernel → User | Core is busy processing               |
| `status`     | Kernel → User | Result: `OK`(0), `BUSY`(1), `ERR_TID`(2), `ERR_CORE`(3), `ERR_PERM`(4), `PENDING_WAITER`(5), `CANCELLED`(6) |
| `complete_gen` | Kernel → User | Last generation whose activation grant fully completed |
| `pending_tid` | Kernel → User | TID for an accepted pending grant, or 0 |
| `parked_tid` | Kernel → User | TID occupying this waiter hash bucket, or 0 |
| `parked_epoch` | Kernel → User | Incremented on `parked_tid` transitions |
| `sig`        | User → Kernel | Generation an interrupt request was stamped with, or 0 when none is armed. Cleared by kFlux |
| `signum`     | User → Kernel | Signal to deliver to the core's occupant (e.g. `SIGUSR1`) |

**IOCTL commands:**

| IOCTL              | Code | Description                                |
| ------------------ | ---- | ------------------------------------------ |
| `KFLUX_IOC_START`  | 1    | Attach calling thread and wait for its first core grant |
| `KFLUX_IOC_PARK`   | 2    | Steady-state park/wait path after Yield/ParkAck |
| `KFLUX_IOC_INTR`   | 3    | Send batched IPIs to cores (bitmask); also drains each core's staged signal request |
| `KFLUX_IOC_GET_API_VER` | 4 | Get API version                          |
| `KFLUX_IOC_GETTID` | 5    | Get calling thread's TID                   |
| `KFLUX_IOC_ABORT_PARK` | 6 | Wake a parked thread without granting a core |
| `KFLUX_IOC_IS_PARKED` | 7 | Query whether a thread is parked in kFlux |
| `KFLUX_IOC_SIGNAL_CORE` | 8 | Signal the exact processed generation-and-TID owner without shared request staging |

### kflux_main.c (module implementation)

Core functions:

- **`kflux_do_activate()`**: Pins a task to a core using direct kernel APIs (`set_cpus_allowed_ptr`, `wake_up_process`). Replaces the userspace `sched_setaffinity` syscall.
- **Pending grants**: If `ACTIVATE` targets a managed vCPU that has not yet entered `KFLUX_IOC_START`/`KFLUX_IOC_PARK`, kFlux records a task-keyed pending grant, reports `PENDING_WAITER`, and completes `complete_gen` only when the vCPU reaches the waiter path.
- **`kflux_do_deactivate()`**: Unpins a task, resets affinity to all online CPUs. Sends SIGUSR1 to trigger VMExit.
- **Idle-target signal suppression**: `kflux_do_deactivate()` skips the SIGUSR1
  VMExit nudge when the target is already parked in the kFlux waiter
  (`kflux_task_parked_in_waiter()`). A parked thread is not inside `KVM_RUN`,
  so the signal has no guest entry to break; delivering it only wakes the
  waiter, which re-checks its ownership marker and resleeps uninterruptibly.
  The affinity reset still runs unconditionally. Caladan's `ksched` applies the
  same rule in `ksched_deliver_signal()`.
- **Published waiter boundary**: once `KFLUX_IOC_START` or `KFLUX_IOC_PARK`
  publishes waiter readiness, a signal-only wake resleeps in kFlux. Only an
  exact activation or `KFLUX_IOC_ABORT_PARK` terminates that wait. This prevents
  a signal from stranding an accepted pending grant while preserving the guard
  against activating an arbitrary userspace-running task.
- **`kflux_idle()`**: cpuidle handler that replaces the system idle handler. Runs ON each idle core using `this_cpu_ptr()` for per-CPU state. Busy-polls shared memory generation counter → processes commands without cross-core IPC.
- **`kflux_mwait_on_addr()`**: Power-efficient wait using MONITOR/MWAIT instructions (falls back to `udelay` polling).
- **`kflux_poll_shm()`**: IOCTL-driven fallback path for non-idle cores.
- **`kflux_cpuidle_hijack()`**: Replaces `cpuidle_driver.states[0].enter` with `kflux_idle`, forces `state_count=1`.
- **`kflux_send_ipi_batch()`**: Sends IPIs to cores specified by bitmask (like Caladan's `KSCHED_IOC_INTR`).
- **Core-addressed interrupts**: `kflux_ipi_handler()` runs on the target core
  and delivers `signum` to that core's tracked occupant, replacing a userspace
  `tgkill` at a remembered tid. Three properties follow from evaluating the
  decision on the core itself rather than from a sample taken elsewhere:
  - The request carries `last_gen`, the generation of the owner already
    processed by the target core. Userspace may prepublish a replacement
    activation without retargeting the interrupt; if that replacement is
    processed before delivery, the generation mismatch drops the stale signal.
  - Delivery is skipped when the core has no occupant. A thread that reaches
    the waiter clears `running_task` before sleeping, which makes signalling a
    parked waiter structurally impossible.
  - Delivery targets `p->running_task`, the kernel's own record of the
    occupant, never a tid userspace cached.

  The handler consumes the request whether or not it delivered. An interrupt
  is a point-in-time statement about the core's occupant, so a request that no
  longer matches is discarded rather than left armed to fire from an unrelated
  IPI later. This mirrors Caladan's `ksched_ipi()`.
- **Exact owner signals**: `kflux_signal_core()` validates both the processed
  owner generation and the expected donor TID on the addressed core. A mismatch
  returns `ESTALE` without signalling the replacement. Fluxion captures this
  immutable identity before publishing a recipient; generic `KFLUX_IOC_INTR`
  remains the batched IPI and staged-signal compatibility path.
- **`kflux_mmap()`**: Maps shared memory to userspace (cacheable mapping, not uncached — ordering via generation counter).
- **`kflux_abort_park()`**: Teardown-only wake path for parked vCPU threads. Clears the parked marker and wakes the task without staging a normal `ACTIVATE`.

**Per-CPU state** (`struct kflux_percpu`):
- `running_task`: currently pinned task on this core
- `last_gen`: last processed generation for this core
- `pending_grant`: accepted grant that must complete locally on this target core

## Building

```bash
cd hyperflux/kflux
make
# Output: kflux.ko

# Build the integration-test variant that bypasses CAP_SYS_ADMIN checks
make TEST_MODE=1
```

## Loading/Unloading

```bash
# Load
sudo insmod kflux.ko

# Verify
lsmod | grep kflux
ls -la /dev/kflux

# Unload
sudo rmmod kflux
```

`TEST_MODE=1` only affects the built module. It is intended for the Fluxion
integration harness, which still uses `sudo` for `insmod`/`rmmod` but can open
and `mmap` `/dev/kflux` from an unprivileged test process after it adjusts the
device permissions.

Production permissions now use a narrower Caladan-style split:
- `open()` is allowed once the device node itself is accessible
- `mmap()` remains CAP-gated unless `TEST_MODE=1`
- `KFLUX_IOC_INTR`, `KFLUX_IOC_ABORT_PARK`, and
  `KFLUX_IOC_SIGNAL_CORE` remain CAP-gated
- `KFLUX_IOC_PARK`, `KFLUX_IOC_GET_API_VER`, and `KFLUX_IOC_GETTID` are available after `open()`

## Rust Userspace Bindings

See `hyperflux-vmm/src/kflux.rs` (`KfluxHandle`) for the Rust API: `open()`,
`start()`, `stage_activate()`, `grant_state()`, `cancel_pending_activate()`,
`activate()`, `deactivate()`, `abort_park()`, `stage_core_interrupt()`,
`capture_core_owner()`, `interrupt_core_owner()`, `interrupt_core_occupant()`,
`interrupt_cores()`, `spin_wait_complete()`, and `park()`. Production forced
preemption captures the owner before successor publication;
staged interrupts belong to the generic compatibility path.

## Safety Rules for AI Agents

- **`kflux_shm_core` in `kflux.h` must exactly match `KfluxShmCore` in `kflux.rs`** — any field reordering or size change breaks the mmap interface
- **Per-CPU state** is only safely accessed via `this_cpu_ptr()` from the local cpuidle handler — never access another core's per-CPU state directly
- **Pending grants complete on the target core** — do not remotely mutate another core's `struct kflux_percpu`; use the target core's idle/dispatch path or an explicit target-core kick
- **Generation counter ordering**: `smp_store_release` / `smp_load_acquire` — do NOT use plain reads/writes for the gen counter
- **SIGUSR1**: Fluxion must install a no-op handler before spawning vCPU threads, otherwise SIGUSR1 from deactivation kills the process
- **cpuidle hijack**: backup original state in `kflux_cpuidle_hijack()`, restore in `kflux_cpuidle_unhijack()` — failure to restore causes system instability on module unload
