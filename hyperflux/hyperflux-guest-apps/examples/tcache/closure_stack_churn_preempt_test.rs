#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{JoinHandle, serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const BATCH_SIZE: usize = 8;
const ITERATIONS: usize = 128;
const WORK_ROUNDS: usize = 2048;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("closure_stack_churn_preempt_test: starting");

    for iter in 0..ITERATIONS {
        let mut handles: Vec<JoinHandle> = Vec::with_capacity(BATCH_SIZE);
        for worker_id in 0..BATCH_SIZE {
            handles.push(
                spawn_closure(Box::new(move || worker(iter, worker_id)))
                    .expect("closure worker spawn failed"),
            );
        }
        if iter <= 2 || iter >= 64 {
            serial_println!("closure_stack_churn_preempt_test: iter={} spawned", iter);
        }

        for (join_idx, handle) in handles.into_iter().enumerate() {
            if iter <= 2 || iter >= 64 {
                serial_println!(
                    "closure_stack_churn_preempt_test: iter={} joining={}",
                    iter,
                    join_idx
                );
            }
            handle.join();
            if iter <= 2 || iter >= 64 {
                serial_println!(
                    "closure_stack_churn_preempt_test: iter={} joined={} count={}",
                    iter,
                    join_idx,
                    COUNTER.load(Ordering::SeqCst)
                );
            }
        }

        if iter % 64 == 0 {
            serial_println!(
                "closure_stack_churn_preempt_test: iter={} count={}",
                iter,
                COUNTER.load(Ordering::SeqCst)
            );
            yield_now();
            serial_println!(
                "closure_stack_churn_preempt_test: iter={} after_yield count={}",
                iter,
                COUNTER.load(Ordering::SeqCst)
            );
        }
    }

    let count = COUNTER.load(Ordering::SeqCst);
    let expected = BATCH_SIZE * ITERATIONS;
    if count == expected {
        serial_println!("CLOSURE_STACK_CHURN_PREEMPT_PASS: count={}", count);
    } else {
        serial_println!(
            "CLOSURE_STACK_CHURN_PREEMPT_FAIL: expected={} got={}",
            expected,
            count
        );
    }
}

fn worker(iter: usize, worker_id: usize) {
    let mut acc = (iter << 8) ^ worker_id;
    for round in 0..WORK_ROUNDS {
        acc = acc
            .wrapping_mul(1_664_525)
            .wrapping_add(1_013_904_223 ^ round);
        if round % 256 == 0 {
            yield_now();
        }
    }

    if acc != usize::MAX {
        COUNTER.fetch_add(1, Ordering::SeqCst);
    }
}
