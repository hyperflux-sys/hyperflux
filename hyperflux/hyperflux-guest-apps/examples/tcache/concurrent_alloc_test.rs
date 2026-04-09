#![no_std]
#![no_main]

extern crate alloc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const THREADS_PER_WAVE: usize = 32;
const WAVES: usize = 3;
static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("concurrent_alloc_test: starting");

    for wave in 0..WAVES {
        let mut handles = Vec::with_capacity(THREADS_PER_WAVE);
        for _ in 0..THREADS_PER_WAVE {
            handles.push(spawn(worker).expect("spawn failed"));
        }
        for h in handles {
            h.join();
        }
        serial_println!("concurrent_alloc_test: wave {} done", wave);
    }

    let count = COUNTER.load(Ordering::SeqCst);
    let expected = THREADS_PER_WAVE * WAVES;
    if count == expected {
        serial_println!("CONCURRENT_ALLOC_PASS: count={}", count);
    } else {
        serial_println!(
            "CONCURRENT_ALLOC_FAIL: expected={} got={}",
            expected,
            count
        );
    }
}

fn worker() {
    COUNTER.fetch_add(1, Ordering::SeqCst);
    yield_now();
}
