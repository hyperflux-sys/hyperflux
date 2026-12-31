#![no_std]
#![no_main]

//! Computes without a pause while the network needs its only vCPU.
//!
//! At first, a second thread answers requests meanwhile. Then the computing thread is the
//! only one, so the network stack has to accept a connection that no thread waits for.

extern crate alloc;

use alloc::boxed::Box;
use core::hint::spin_loop;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::time::Instant;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const REQUEST_PORT: u16 = 34016;
const UNATTENDED_PORT: u16 = 34017;
/// Much longer than a client needs to connect.
const COMPUTE_ALONE: Duration = Duration::from_secs(5);

static ANSWERED_ALL: AtomicBool = AtomicBool::new(false);

fn main() {
    let requests = TcpListener::bind(REQUEST_PORT, 1).expect("packet_compute_server bind");
    let _unattended = TcpListener::bind(UNATTENDED_PORT, 1).expect("packet_compute_server bind");
    spawn_closure(Box::new(move || {
        let stream = requests.accept().expect("packet_compute_server accept");
        let mut buf = [0u8; 1];
        while stream.recv(&mut buf).expect("packet_compute_server recv") == 1 {
            assert_eq!(stream.send(&buf), Ok(1));
        }
        ANSWERED_ALL.store(true, Ordering::Release);
    }))
    .expect("packet_compute_server spawn");
    serial_println!("packet_compute_server: listening");
    while !ANSWERED_ALL.load(Ordering::Acquire) {
        spin_loop();
    }

    let start = Instant::now();
    while start.elapsed() < COMPUTE_ALONE {
        spin_loop();
    }
    serial_println!("packet_compute_server: computed");
}
