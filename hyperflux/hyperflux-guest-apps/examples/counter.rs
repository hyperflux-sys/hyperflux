#![no_std]
#![no_main]

use core::sync::atomic::{AtomicU32, Ordering};
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

static COUNTER: AtomicU32 = AtomicU32::new(0);
const NUM_THREADS: usize = 4;
const INCREMENTS_PER_THREAD: u32 = 10;

fn main() {
    serial_println!("counter: starting on vCPU {}", current_vcpu_id());

    let mut handles = [None, None, None, None];
    for (i, slot) in handles.iter_mut().enumerate().take(NUM_THREADS) {
        let handle = spawn(counter_thread).expect("failed to spawn thread");
        serial_println!("counter: spawned thread {}", i);
        *slot = Some(handle);
    }

    for (i, handle) in handles.into_iter().enumerate() {
        if let Some(h) = handle {
            h.join();
            serial_println!("counter: thread {} joined", i);
        }
    }

    let final_value = COUNTER.load(Ordering::SeqCst);
    serial_println!("Final counter value: {}", final_value);
}

fn counter_thread() {
    for _ in 0..INCREMENTS_PER_THREAD {
        COUNTER.fetch_add(1, Ordering::SeqCst);
        yield_now();
    }
}
