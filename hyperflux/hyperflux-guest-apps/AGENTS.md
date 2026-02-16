# hyperflux-guest-apps

Example guest applications running on FluxOS LibOS.

## Purpose

Contains standalone `no_std` guest binaries that link against the FluxOS library crate (`hyperflux-fluxos`) to demonstrate and test LibOS functionality. Each example is compiled as an ELF binary loaded into a VM by the VMM's ELF loader.

## Structure

```
hyperflux-guest-apps/
├── Cargo.toml              # Declares examples, depends on hyperflux-fluxos
├── .cargo/config.toml      # Targets x86_64-unknown-none, links with link.ld
├── link.ld                 # Linker script: code at 0x10000, BSS symbols
├── src/lib.rs              # Minimal lib (placeholder for shared utilities)
└── examples/
    ├── print_exit.rs       # Spawn + join single thread
    ├── counter.rs          # 4 threads, AtomicU32 increment to 40
    ├── simple_boot.rs      # FluxOS boot test (single vCPU)
    ├── simple_halt.rs      # VMM infrastructure test (raw _start)
    ├── many_threads.rs     # 40 threads in batches of 8
    ├── stack_guard.rs      # Stack overflow protection test
    ├── closure_spawn.rs    # Closure-based thread spawning
    ├── percpu_test.rs      # Multi-vCPU identification test
    └── work_stealing.rs    # Cross-vCPU work stealing demonstration
```

## Examples

### print_exit (using `entry!` macro)

Minimal threading demonstration using the ergonomic `entry!` macro:
1. Uses `hyperflux_fluxos::entry!(main)` for automatic boot setup
2. Spawns one thread that prints "Hello from spawned thread!"
3. Joins the thread via `JoinHandle::join()`
4. Prints "thread joined, exiting" and halts

### counter (using `entry!` macro)

Cooperative multithreading stress test:
1. Uses `hyperflux_fluxos::entry!(main)` for automatic boot setup
2. Spawns 4 threads, each incrementing a shared `AtomicU32` 10 times
3. Each thread calls `yield_now()` between increments to exercise context switching
4. Joins all 4 threads
5. Prints final counter value (expected: 40) and halts

### many_threads (using `entry!` macro)

Scalability test for cooperative multithreading:
1. Spawns 40 threads in batches of 8
2. Each thread increments a shared counter 8 times, calling `yield_now()`
3. Joins all 40 threads and verifies completion

### stack_guard (using `entry!` macro)

Safety test for stack overflow protection:
1. Spawns a thread that performs deep recursion
2. Verifies that the stack guard (unmapped page) correctly triggers a fault

### closure_spawn (using `entry!` macro)

Demonstrates closure-based thread spawning:
1. Uses `hyperflux_fluxos::entry!(main)` for automatic boot setup
2. Spawns a closure that captures a local variable
3. Joins the thread and verifies output

### simple_boot (using `entry!` macro)

Minimal boot test using `entry!(main)` for automatic boot setup.

### percpu_test, work_stealing (using `entry!` macro)

Multi-vCPU tests using `entry!(main, vcpus = N)` for automatic boot setup with multiple vCPUs. The macro handles BSS clearing, per-vCPU scheduler initialization, and coordination across cores.

### simple_halt (raw `_start`)

Low-level VMM infrastructure test using raw `_start` (not the `entry!` macro). Tests the VMM's ability to boot guests without FluxOS scheduler initialization.

## Writing a New Example (Modern API)

New examples should use the `entry!` macro for automatic boot setup:

```rust
#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn};
use hyperflux_fluxos::sched::get_vcpu_id;

// Automatic boot setup: BSS clearing, scheduler init, panic handler
hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("Hello from vCPU {}!", get_vcpu_id());
    
    let handle = spawn(worker).expect("spawn failed");
    handle.join();
    
    serial_println!("Done!");
}

fn worker() {
    serial_println!("Hello from worker!");
}
```

### Multi-vCPU Applications

For applications using multiple vCPUs:

```rust
#![no_std]
#![no_main]

extern crate alloc;
use alloc::vec::Vec;
use hyperflux_fluxos::{serial_println, spawn, yield_now};
use hyperflux_fluxos::sched::get_vcpu_id;

hyperflux_fluxos::entry!(main, vcpus = 4);

fn main() {
    // Runs on vCPU 0; other vCPUs auto-enter scheduler
    serial_println!("Main on vCPU {}", get_vcpu_id());
    
    let mut handles = Vec::with_capacity(8);
    for _ in 0..8 {
        handles.push(spawn(worker).expect("spawn failed"));
    }
    
    for handle in handles {
        handle.join();
    }
}

fn worker() {
    yield_now();
    serial_println!("Worker on vCPU {}", get_vcpu_id());
}
```

### Closure-Based Spawning

For closures that capture environment:

```rust
#![no_std]
#![no_main]

extern crate alloc;
use alloc::boxed::Box;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

fn main() {
    let value = 42u32;
    let handle = spawn_closure(Box::new(move || {
        serial_println!("Captured value: {}", value);
    })).expect("spawn failed");
    handle.join();
}
```

**Note**: Applications using `entry!` must NOT define their own `#[panic_handler]` or `_start`.

## Legacy Pattern (Raw `_start`)

For low-level tests or special cases requiring manual boot control:

```rust
#![no_std]
#![no_main]

use core::arch::asm;
use core::panic::PanicInfo;
use hyperflux_fluxos::sched::{init_scheduler, spawn};
use hyperflux_fluxos::serial_println;

unsafe extern "C" {
    static __bss_start: u8;
    static __bss_end: u8;
}

unsafe fn clear_bss() { /* zero BSS region */ }
fn get_vcpu_id_from_rsp() -> usize { /* ... */ }

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };
    let vcpu_id = get_vcpu_id_from_rsp();
    init_scheduler(vcpu_id);
    // ... application logic ...
    loop { unsafe { asm!("hlt") } }
}

#[panic_handler]
fn panic(info: &PanicInfo) -> ! {
    serial_println!("PANIC: {}", info);
    loop { unsafe { asm!("hlt") } }
}
```

**After creating the example:**
1. Add `[[example]]` entry in `Cargo.toml`
2. Add the example name to `GUEST_APPS_EXAMPLES` in `hyperflux-vmm/build.rs`
3. Add a corresponding integration test in `hyperflux-vmm/tests/fluxos_integration.rs`

## Building

```bash
# Build individual example
cargo build --release --example print_exit --target x86_64-unknown-none
cargo build --release --example counter --target x86_64-unknown-none

# Automatic build (triggered by VMM build.rs)
cd ../hyperflux-vmm && cargo build
```

The VMM's `build.rs` automatically builds all registered examples as ELF binaries.

## FluxOS API Used

| API | Module | Description |
|-----|--------|-------------|
| `entry!(main)` / `entry!(main, vcpus = N)` | `hyperflux_fluxos` | Declarative entry point macro - handles BSS clearing, scheduler init, panic handler |
| `init_scheduler(vcpu_id)` | `hyperflux_fluxos::sched` | Initialize per-vCPU local scheduler (called automatically by `entry!`) |
| `spawn(fn())` | `hyperflux_fluxos::sched` | Spawn a new thread from function pointer, returns `Result<JoinHandle, ()>` |
| `spawn_closure(Box<dyn FnOnce()>)` | `hyperflux_fluxos::sched` | Spawn a new thread from closure, returns `Result<JoinHandle, ()>` |
| `yield_now()` | `hyperflux_fluxos` | Cooperatively yield to next runnable thread |
| `JoinHandle::join()` | `hyperflux_fluxos::thread` | Block until spawned thread completes |
| `get_vcpu_id()` | `hyperflux_fluxos::sched` | Get current vCPU ID |
| `serial_println!()` | `hyperflux_fluxos` | Print to serial port (0x3f8) for VMM-side capture |

## Linker Script (link.ld)

- Code starts at `0x10000` (`GUEST_CODE_START` from `hyperflux-common`)
- Sections: `.text` (entry `_start` first), `.rodata`, `.data`, `.bss`
- Exports `__bss_start` / `__bss_end` symbols for BSS clearing
- Discards `.eh_frame`, `.note*`, `.comment*`

## Future Work

- More multi-vCPU examples with work-stealing
- Preemption demonstration examples
- Mutex/synchronization primitive examples
- pthread-compatible interface examples
