#![no_std]
#![no_main]
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

static COUNTER: AtomicUsize = AtomicUsize::new(0);
const NUM_VCPUS: usize = 4;
const THREADS_PER_VCPU: usize = 50;

fn main() {
    serial_println!("cross_vcpu_reuse_test: starting");

    for vcpu_index in 0..NUM_VCPUS {
        let supervisor = spawn(supervisor).expect("failed to spawn supervisor");
        serial_println!("cross_vcpu_reuse_test: spawned supervisor {}", vcpu_index);
        supervisor.join();
    }

    let counter = COUNTER.load(Ordering::SeqCst);
    if counter == NUM_VCPUS * THREADS_PER_VCPU {
        serial_println!("CROSS_VCPU_PASS: counter={}", counter);
    } else {
        serial_println!("CROSS_VCPU_PENDING: counter={}", counter);
    }
}

fn supervisor() {
    for _ in 0..THREADS_PER_VCPU {
        let worker = spawn(worker).expect("failed to spawn worker");
        worker.join();
    }
}

fn worker() {
    COUNTER.fetch_add(1, Ordering::SeqCst);
}
