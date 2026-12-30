//! Prints a writable static from a section that `fluxos.ld` does not list. It
//! must still have its initial value: boot clears only `.bss`.

#![no_std]
#![no_main]

use core::hint::black_box;
use core::sync::atomic::{AtomicU64, Ordering};

use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

#[unsafe(link_section = "custom_section")]
static VALUE: AtomicU64 = AtomicU64::new(0x1122_3344_5566_7788);

fn main() {
    // Nothing writes the static. Without `black_box`, the compiler could print
    // the initial value without reading memory.
    let value = black_box(&VALUE).load(Ordering::Relaxed);
    serial_println!("custom_section_static: value={value:#x}");
}
