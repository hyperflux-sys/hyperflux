//! A thread has to sleep for the whole time, and wake up then, although its vCPU
//! loses its core meanwhile.
//!
//! With the argument `pinned`, the thread cannot run on another vCPU. Nothing in the
//! VM is ready to run then, so the host has to wake the vCPU because the time is up.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::time::{Instant, sleep};
use hyperflux_fluxos::{serial_println, spawn_closure, spawn_pinned_closure};

hyperflux_fluxos::entry!(main);

/// Long enough for the test to take the core away meanwhile.
const SLEEP: Duration = Duration::from_secs(2);

fn main() {
    let sleeper = Box::new(|| {
        serial_println!("sleep_probe: asleep");
        let start = Instant::now();
        sleep(SLEEP);
        let slept = start.elapsed();
        assert!(slept >= SLEEP, "the thread woke up after {slept:?}");
    });
    let pinned = runtime::args().any(|arg| arg == "pinned");
    let sleeper = if pinned {
        spawn_pinned_closure(sleeper)
    } else {
        spawn_closure(sleeper)
    };
    sleeper.expect("spawn the thread").join();
    serial_println!("sleep_probe: ok");
}
