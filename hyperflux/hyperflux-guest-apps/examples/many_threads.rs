#![no_std]
#![no_main]

extern crate alloc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

static COUNTER: AtomicU32 = AtomicU32::new(0);
const NUM_THREADS: usize = 40;
const INCREMENTS_PER_THREAD: u32 = 8;
const MAX_IN_FLIGHT_THREADS: usize = 8;

fn main() {
    serial_println!("many_threads: starting on vCPU {}", current_vcpu_id());

    let mut launched = 0;
    while launched < NUM_THREADS {
        let batch_size = core::cmp::min(MAX_IN_FLIGHT_THREADS, NUM_THREADS - launched);
        let mut handles = Vec::with_capacity(batch_size);

        for offset in 0..batch_size {
            let thread_id = launched + offset;
            handles.push(spawn(worker).expect("failed to spawn thread"));
            serial_println!("many_threads: spawned thread {}", thread_id);
        }

        for (offset, handle) in handles.into_iter().enumerate() {
            let thread_id = launched + offset;
            handle.join();
            serial_println!("many_threads: thread {} joined", thread_id);
        }

        launched += batch_size;
    }

    let final_value = COUNTER.load(Ordering::SeqCst);
    serial_println!("many_threads final counter: {}", final_value);
}

fn worker() {
    for _ in 0..INCREMENTS_PER_THREAD {
        COUNTER.fetch_add(1, Ordering::SeqCst);
        yield_now();
    }
}
