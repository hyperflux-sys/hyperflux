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

FluxOS serves as both a **library crate** and a **minimal guest kernel**:
- **Library** (`lib.rs`): Exports threading/scheduling APIs for guest applications in `hyperflux-guest-apps`
- **Kernel**: Manages vCPU state, hardware exceptions, and the control plane interface with Fluxion

## Building

```bash
rustup target add x86_64-unknown-none
cd hyperflux-fluxos
cargo build --release
```

Binary output: `target/x86_64-unknown-none/release/hyperflux-fluxos`

## Memory Layout (32MB total)

- ELF segments loaded starting at 0x10000 (GUEST_CODE_START)
- Control plane at 0x30000 (CONTROL_PLANE_BASE)
- Per-vCPU boot stacks at STACK_TOP (0x100000) - (vcpu_id * VCPU_STACK_SIZE)
- Stack pool: 0x100000–0x400000 (3MB, managed by `StackAllocator`)
- Heap pool: 0x400000–0x2000000 (28MB, managed by `FluxHeapAllocator` via page_alloc → slab)
- Thread stacks: 64KB each, dynamically allocated from the stack pool

## Modules

- `serial`: Debug output via port 0x3F8
- `sync`: Spinlock primitives
- `thread`: `Thread`, `ThreadContext`, `ThreadState`, `JoinHandle`, `SpinLock`, `SpinLockGuard`
- `context`: Context switch assembly (`context_switch`, `context_switch_initial`, `context_switch_nosave`)
- `sched`: Per-vCPU Scheduler, `spawn()`, `spawn_closure()`, `yield_now()`, `get_vcpu_id()`
- `percpu`: Per-vCPU data structures (`PerVcpu`) and GS register management
- `allocator`: `StackAllocator` for thread stack allocation from the stack pool (0x100000–0x400000)
- `page_alloc`: Bitmap-based page allocator for the heap pool (0x400000–0x2000000)
- `slab`: Slab allocator with 15 size classes (16B–256KB), per-class spin locks
- `heap`: `FluxHeapAllocator` — `#[global_allocator]` implementing `GlobalAlloc` with per-vCPU magazine caching; enables `Box`, `Vec`, closures via the `alloc` crate
- `panic`: Default panic handler for guest isolation

### Heap Allocator Architecture (3-layer design)

```
FluxHeapAllocator (#[global_allocator])
  └─ per-vCPU magazine cache (fast path, lock-free)
       └─ SlabAllocator (15 size classes, per-class locks)
            └─ PageAllocator (bitmap, heap pool pages)
```

**Feature flags**: `alloc-slab` (default) selects the slab-based allocator; `alloc-buddy` selects an alternative buddy allocator.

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

**Note**: `spawn_closure` uses double-boxing (`Box<Box<dyn FnOnce()>>`) to create a thin pointer that fits in the r12 register. Closures are heap-allocated via `FluxHeapAllocator`.

## Threading Model

- Up to `MAX_SUPPORTED_VCPUS` (4) vCPUs
- Thread state: `Dead` → `Ready` → `Running` → `Dead`
- Dynamic thread allocation via `StackAllocator` (64KB stacks from stack pool)
- Per-vCPU `PerVcpu` struct via GS register holds the scheduler and local state
- Work-stealing enabled: vCPUs can steal threads from other vCPUs' run queues when idle
- Cooperative scheduling only: threads must call `yield_now()` to switch

## vCPU ID Detection

FluxOS uses a high-performance detection mechanism:
- **Per-vCPU Data**: Each vCPU has a `PerVcpu` structure stored in the `GS` segment base.
- **`this_vcpu_id()`**: After scheduler initialization, this function reads the vCPU ID from the `PerVcpu` struct via the `rdgsbase` instruction.
- **Early Boot**: Before GS base is set up, the vCPU ID is detected by analyzing the initial stack pointer (`RSP`), as boot stacks are placed at predictable offsets from `STACK_TOP`.
- **`get_vcpu_id()`**: Legacy alias or internal helper for ID detection.
- **Setup**: The `entry!` macro handles the initial GS base setup and `PerVcpu` allocation.

## Context Switching

Three primitives in `context.rs`:
- `context_switch(from, to)`: Saves callee-saved registers to `from`, restores from `to`. Two-way: returns when someone switches back.
- `context_switch_initial(to)`: One-way jump to `to`'s saved context. Never returns.
- `context_switch_nosave(to)`: Restores context from `to` without saving current state. Used for returning to the scheduler.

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
