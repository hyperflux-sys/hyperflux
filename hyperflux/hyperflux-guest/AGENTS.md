# hyperflux-guest

Minimal test guest for HyperFlux VMM.

## Purpose

Bare-metal guest binary that executes HLT instruction in a loop. Used to verify VMM correctly sets up long mode and handles VM exits.

## Build

Requires `x86_64-unknown-none` target:

```bash
rustup target add x86_64-unknown-none
cd hyperflux-guest
cargo build --release
```

Binary output: `target/x86_64-unknown-none/release/hyperflux-guest`

## Memory Layout

Linked at 0x10000 (GUEST_CODE_START) via `link.ld`:
- `.text` - Code section starting with `_start`
- `.rodata` - Read-only data
- `.data` - Initialized data
- `.bss` - Uninitialized data

## Code

```rust
#[no_mangle]
pub extern "C" fn _start() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}
```

## Integration with VMM

The VMM tests embed minimal halt code directly rather than loading this binary, for simplicity. This crate serves as template for more complex guests.

## Future Extensions

- Serial output via port I/O
- Multi-vCPU synchronization primitives
- Performance measurement loops
