//! Every ready thread must get a turn, however many are ready at once.
//!
//! All threads yield until each of them has run `TURNS` times. Any thread that
//! the others keep overtaking would leave the rest yielding forever.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{JoinHandle, serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

/// Several times what a run queue holds in its ring.
const THREADS: usize = 100;
const TURNS: usize = 50;

static FINISHED: AtomicUsize = AtomicUsize::new(0);

fn take_turns() {
    for _ in 0..TURNS {
        yield_now();
    }
    FINISHED.fetch_add(1, Ordering::AcqRel);
    while FINISHED.load(Ordering::Acquire) < THREADS {
        yield_now();
    }
}

fn main() {
    let handles: Vec<JoinHandle> = (0..THREADS)
        .map(|_| spawn(take_turns).expect("spawn"))
        .collect();
    for handle in handles {
        handle.join();
    }
    serial_println!("yield_fairness_probe: ok");
}
