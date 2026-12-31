#![no_std]
#![no_main]

//! Waits for a client that never comes while another thread sleeps.
//!
//! The VM should need no core meanwhile, and the thread has to wake up although no
//! packet arrives.

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::time::{Instant, sleep};
use hyperflux_fluxos::{serial_println, spawn_pinned_closure};

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34014;
/// Long enough for the test to see that the VM has no core.
const SLEEP: Duration = Duration::from_secs(4);

fn main() {
    let listener = TcpListener::bind(PORT, 1).expect("packet_sleep_server bind");
    let _sleeper = spawn_pinned_closure(Box::new(|| {
        serial_println!("packet_sleep_server: asleep");
        let start = Instant::now();
        sleep(SLEEP);
        assert!(start.elapsed() >= SLEEP, "the thread woke up too early");
        serial_println!("packet_sleep_server: awake");
    }))
    .expect("spawn a pinned thread");
    let _ = listener.accept();
    unreachable!("no client connects");
}
