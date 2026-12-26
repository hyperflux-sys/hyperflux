#![no_std]
#![no_main]

extern crate alloc;
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

static WORKER_VCPU: [AtomicUsize; 2] = [const { AtomicUsize::new(usize::MAX) }; 2];

fn main() {
    serial_println!("work_stealing: starting");

    let mut handles = Vec::with_capacity(WORKER_VCPU.len());
    for worker_vcpu in &WORKER_VCPU {
        let handle = spawn_closure(Box::new(move || {
            worker_vcpu.store(current_vcpu_id(), Ordering::Relaxed);
        }))
        .expect("spawn failed");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }

    // Workers on different vCPUs would mix the characters of their lines.
    for (i, worker_vcpu) in WORKER_VCPU.iter().enumerate() {
        serial_println!(
            "work_stealing worker {} on vCPU {}",
            i,
            worker_vcpu.load(Ordering::Relaxed)
        );
    }

    serial_println!("work_stealing complete");
}
