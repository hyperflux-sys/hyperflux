//! A thread pinned to a vCPU has to wake up in time although the vCPU has lost
//! its core.
//!
//! The test takes the core away while the thread sleeps. Nothing else in the VM
//! is ready to run, so the host has to wake the vCPU because the time is up.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::time::{Instant, sleep};
use hyperflux_fluxos::{serial_println, spawn_pinned_closure};

hyperflux_fluxos::entry!(main);

/// Long enough for the test to take the core away meanwhile.
const SLEEP: Duration = Duration::from_secs(2);

fn main() {
    let sleeper = spawn_pinned_closure(Box::new(|| {
        serial_println!("pinned_sleep_probe: asleep");
        let start = Instant::now();
        sleep(SLEEP);
        assert!(start.elapsed() >= SLEEP, "the thread woke up too early");
    }))
    .expect("spawn a pinned thread");
    sleeper.join();
    serial_println!("pinned_sleep_probe: ok");
}
