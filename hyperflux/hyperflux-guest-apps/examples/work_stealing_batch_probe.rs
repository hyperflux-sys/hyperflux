#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const WORKERS: usize = 96;
const WORK_SPIN_ITERS: usize = 250_000;

static VCPU0_COUNT: AtomicUsize = AtomicUsize::new(0);
static VCPU1_COUNT: AtomicUsize = AtomicUsize::new(0);
static VCPU2_COUNT: AtomicUsize = AtomicUsize::new(0);
static VCPU3_COUNT: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("work_stealing_batch_probe: starting");

    let mut handles = Vec::with_capacity(WORKERS);
    for worker_id in 0..WORKERS {
        let handle = spawn_closure(Box::new(move || worker(worker_id))).expect("spawn failed");
        handles.push(handle);
    }

    serial_println!(
        "work_stealing_batch_probe: backlog ready workers={}",
        WORKERS
    );

    for handle in handles {
        handle.join();
    }

    serial_println!(
        "work_stealing_batch_probe: counts v0={} v1={} v2={} v3={}",
        VCPU0_COUNT.load(Ordering::Acquire),
        VCPU1_COUNT.load(Ordering::Acquire),
        VCPU2_COUNT.load(Ordering::Acquire),
        VCPU3_COUNT.load(Ordering::Acquire)
    );
    serial_println!("work_stealing_batch_probe: complete");
}

fn worker(_worker_id: usize) {
    for _ in 0..WORK_SPIN_ITERS {
        core::hint::spin_loop();
    }

    match current_vcpu_id() {
        0 => {
            VCPU0_COUNT.fetch_add(1, Ordering::AcqRel);
        }
        1 => {
            VCPU1_COUNT.fetch_add(1, Ordering::AcqRel);
        }
        2 => {
            VCPU2_COUNT.fetch_add(1, Ordering::AcqRel);
        }
        3 => {
            VCPU3_COUNT.fetch_add(1, Ordering::AcqRel);
        }
        _ => {}
    }
}
