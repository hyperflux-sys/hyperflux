# hyperflux-fluxos

FluxOS - Lightweight guest LibOS for HyperFlux.

## Purpose

A minimal library OS that runs inside HyperFlux VMs, providing:
- Cooperative multithreading with per-vCPU local schedulers
- `spawn()`, `yield_now()`, `JoinHandle::join()` APIs
- Safe parking protocol for vCPU management
- Voluntary yield for idle core reclamation
- MMIO-based control plane communication with VMM

## Dual Role

FluxOS serves as both a **library crate** and a **standalone binary**:
- **Library** (`lib.rs`): Exports threading/scheduling APIs for guest applications in `hyperflux-guest-apps`
- **Binary** (`main.rs`): Standalone guest that boots, initializes scheduler, and enters the scheduling loop

## Building

```bash
rustup target add x86_64-unknown-none
cd hyperflux-fluxos
cargo build --release
```

Binary output: `target/x86_64-unknown-none/release/hyperflux-fluxos`

## Memory Layout

- ELF segments loaded starting at 0x10000 (GUEST_CODE_START)
- Control plane at 0x30000 (CONTROL_PLANE_BASE)
- Per-vCPU boot stacks at STACK_TOP (0x100000) - (vcpu_id * VCPU_STACK_SIZE)
- Thread stacks: 8KB each, allocated from static `VCPU_STATES` in BSS

## Modules

- `serial`: Debug output via port 0x3F8
- `sync`: Spinlock primitive
- `thread`: Thread, ThreadContext, ThreadStack, VcpuLocalState, JoinHandle, COMPLETED_FLAGS
- `context`: Context switch assembly (`context_switch` and `context_switch_initial`)
- `sched`: Per-vCPU Scheduler, `spawn()`, `yield_now()`, `get_vcpu_id()`

## Threading Model

- Up to `MAX_SUPPORTED_VCPUS` (4) vCPUs, each with `MAX_THREADS_PER_VCPU` (8) thread slots
- Thread state: `Dead` → `Ready` → `Running` → `Dead`
- Per-vCPU `VcpuLocalState` holds thread pool and thread stacks
- No work-stealing: threads run only on the vCPU where they were spawned
- Cooperative scheduling only: threads must call `yield_now()` to switch

## vCPU ID Detection

`get_vcpu_id()` uses a hybrid approach:
- **Boot threads**: Detected via RSP position in the vCPU boot stack region (STACK_BASE..STACK_TOP)
- **Spawned threads**: Read from r13 register (saved/restored during context switches)

## Context Switching

Two primitives in `context.rs`:
- `context_switch(from, to)`: Saves callee-saved registers to `from`, restores from `to`. Two-way: returns when someone switches back.
- `context_switch_initial(to)`: One-way jump to `to`'s saved context. Never returns.

Thread entry: `thread_entry_wrapper` reads the entry function pointer from r12 (set during spawn), calls it, then calls `mark_current_thread_dead()`.

## Control Plane

FluxOS polls MMIO at CONTROL_PLANE_BASE for commands:
- PARK_REQUEST: Enter safe state and acknowledge
- ACTIVATE: Resume scheduling

FluxOS writes status:
- RUNNING: Actively scheduling
- PARK_ACK: Safe to deschedule
- YIELD: No work, idle

## Future Work

- Work-stealing across vCPU local schedulers
- Preemptive scheduling via timer interrupts
- pthread-compatible API bridge for application transparency
