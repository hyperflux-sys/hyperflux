//! Panics while a thread on another vCPU keeps running guest code, so only the
//! host can end that vCPU. With the argument `return`, `main` returns instead.

#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::time::Deadline;
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

static SPINNING: AtomicBool = AtomicBool::new(false);

fn spin() {
    SPINNING.store(true, Ordering::Release);
    loop {
        core::hint::spin_loop();
    }
}

fn main() {
    let _spinner = spawn(spin).expect("failed to spawn the spinning thread");
    // Do not yield: on a single vCPU the spinning thread would never return.
    let deadline = Deadline::after(Duration::from_secs(5));
    while !SPINNING.load(Ordering::Acquire) && !deadline.is_expired() {
        core::hint::spin_loop();
    }
    serial_println!(
        "panic_probe: other vCPU busy: {}",
        SPINNING.load(Ordering::Acquire)
    );
    if runtime::args().any(|arg| arg == "return") {
        return;
    }
    panic!("panic_probe: on purpose");
}
