#![no_std]
#![no_main]

extern crate alloc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const BATCH_SIZE: usize = 4;
const ITERATIONS: usize = 100;
static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("stack_churn_stress_test: starting");

    for _ in 0..ITERATIONS {
        let mut handles = Vec::with_capacity(BATCH_SIZE);
        for _ in 0..BATCH_SIZE {
            handles.push(spawn(worker).expect("spawn failed"));
        }
        for h in handles {
            h.join();
        }
    }

    let count = COUNTER.load(Ordering::SeqCst);
    let expected = BATCH_SIZE * ITERATIONS;
    if count == expected {
        serial_println!("STACK_CHURN_PASS: count={}", count);
    } else {
        serial_println!(
            "STACK_CHURN_FAIL: expected={} got={}",
            expected,
            count
        );
    }
}

fn worker() {
    COUNTER.fetch_add(1, Ordering::SeqCst);
    yield_now();
}
