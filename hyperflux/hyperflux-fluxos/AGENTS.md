# hyperflux-fluxos

FluxOS - Lightweight guest LibOS for HyperFlux.

## Purpose

A minimal library OS that runs inside HyperFlux VMs, providing:
- Cooperative multithreading with per-vCPU local schedulers
- `spawn()`, `spawn_closure()`, `yield_now()`, `JoinHandle::join()` APIs
- Ergonomic `entry!` macro for guest application boot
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
- `sched`: Per-vCPU Scheduler, `spawn()`, `spawn_closure()`, `yield_now()`, `get_vcpu_id()`

## Guest Application Entry Point (entry! macro)

The `entry!` macro provides ergonomic, Linux-like application entry points:

```rust
#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn};

// Single-vCPU application
hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("Hello from main!");
    let handle = spawn(worker).expect("spawn failed");
    handle.join();
}

fn worker() {
    serial_println!("Hello from worker!");
}
```

### Multi-vCPU Applications

For applications that use multiple vCPUs with work-stealing:

```rust
hyperflux_fluxos::entry!(main, vcpus = 4);

fn main() {
    // Runs only on vCPU 0
    // Other vCPUs automatically enter scheduler loop
    serial_println!("Main on vCPU 0");
}
```

**Note**: Applications using `entry!` must NOT define their own `#[panic_handler]` or `_start` function - the macro generates these.

## Thread Spawning

Two APIs for spawning threads:

### `spawn(fn())` - Zero-allocation function pointer spawn
```rust
fn worker() { /* ... */ }
let handle = spawn(worker).expect("spawn failed");
handle.join();
```

### `spawn_closure(Box<dyn FnOnce()>)` - Closure-based spawn
```rust
let value = 42u32;
let handle = spawn_closure(Box::new(move || {
    serial_println!("Captured: {}", value);
})).expect("spawn failed");
handle.join();
```

**Note**: `spawn_closure` uses double-boxing (`Box<Box<dyn FnOnce()>>`) to create a thin pointer that fits in the r12 register. The bump allocator never frees memory, so closures are leaked (acceptable for expected workloads).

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

- Preemptive scheduling via timer interrupts
- pthread-compatible API bridge for application transparency (partially addressed by `entry!` macro)
- Work-stealing optimizations and load balancing policies
