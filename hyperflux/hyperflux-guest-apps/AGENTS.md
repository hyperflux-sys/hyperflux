# hyperflux-guest-apps

Example guest applications running on FluxOS LibOS.

## Purpose

Contains standalone `no_std` guest binaries that link against the FluxOS library crate (`hyperflux-fluxos`) to demonstrate and test LibOS functionality. Each example is compiled as a flat binary loaded into a VM by the VMM.

## Structure

```
hyperflux-guest-apps/
├── Cargo.toml              # Declares examples, depends on hyperflux-fluxos
├── .cargo/config.toml      # Targets x86_64-unknown-none, links with link.ld
├── link.ld                 # Linker script: code at 0x10000, BSS symbols
├── src/lib.rs              # Minimal lib (placeholder for shared utilities)
└── examples/
    ├── print_exit.rs       # Spawn + join single thread
    └── counter.rs          # 4 threads, AtomicU32 increment to 40
```

## Examples

### print_exit

Minimal threading demonstration:
1. Initializes scheduler on boot vCPU
2. Spawns one thread that prints "Hello from spawned thread!"
3. Joins the thread via `JoinHandle::join()`
4. Prints "thread joined, exiting" and halts

### counter

Cooperative multithreading stress test:
1. Initializes scheduler on boot vCPU
2. Spawns 4 threads, each incrementing a shared `AtomicU32` 10 times
3. Each thread calls `yield_now()` between increments to exercise context switching
4. Joins all 4 threads
5. Prints final counter value (expected: 40) and halts

## Writing a New Example

Each example must follow this pattern:

```rust
#![no_std]
#![no_main]

use core::arch::asm;
use core::panic::PanicInfo;
use hyperflux_fluxos::sched::{init_scheduler, spawn};
use hyperflux_fluxos::{serial_println, yield_now};

// BSS clearing (required for static variables)
unsafe extern "C" {
    static __bss_start: u8;
    static __bss_end: u8;
}

unsafe fn clear_bss() { /* zero BSS region */ }

// Compute vCPU ID from RSP position relative to STACK_TOP
fn get_vcpu_id_from_rsp() -> usize { /* ... */ }

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };
    let vcpu_id = get_vcpu_id_from_rsp();
    init_scheduler(vcpu_id);

    // ... application logic using spawn(), yield_now(), JoinHandle ...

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

The VMM's `build.rs` automatically builds all registered examples and converts them to flat binaries via `objcopy`.

## FluxOS API Used

| API | Module | Description |
|-----|--------|-------------|
| `init_scheduler(vcpu_id)` | `hyperflux_fluxos::sched` | Initialize per-vCPU local scheduler (must call before spawn) |
| `spawn(fn())` | `hyperflux_fluxos::sched` | Spawn a new thread, returns `Result<JoinHandle, ()>` |
| `yield_now()` | `hyperflux_fluxos` | Cooperatively yield to next runnable thread |
| `JoinHandle::join()` | `hyperflux_fluxos::sched` | Block until spawned thread completes |
| `serial_println!()` | `hyperflux_fluxos` | Print to serial port (0x3f8) for VMM-side capture |

## Linker Script (link.ld)

- Code starts at `0x10000` (`GUEST_CODE_START` from `hyperflux-common`)
- Sections: `.text` (entry `_start` first), `.rodata`, `.data`, `.bss`
- Exports `__bss_start` / `__bss_end` symbols for BSS clearing
- Discards `.eh_frame`, `.note*`, `.comment*`

## Future Work

- Multi-vCPU examples (when work-stealing is implemented)
- Preemption demonstration examples
- Mutex/synchronization primitive examples
- pthread-compatible interface examples (when FluxOS pthread bridge is ready)
