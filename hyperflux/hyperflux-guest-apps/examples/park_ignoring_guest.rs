//! A guest that never parks by itself.
//!
//! The only thread turns interrupts off and spins, so it reaches neither a
//! yield point nor the forced-preemption interrupt. The host can take its core
//! back only by stopping the vCPU.

#![no_std]
#![no_main]

use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const ROUND_ITERS: u64 = 1_000_000;

fn main() {
    unsafe { core::arch::asm!("cli") };
    let mut round = 0u64;
    loop {
        for _ in 0..ROUND_ITERS {
            core::hint::spin_loop();
        }
        round += 1;
        serial_println!("park_ignoring_guest: round {}", round);
    }
}
