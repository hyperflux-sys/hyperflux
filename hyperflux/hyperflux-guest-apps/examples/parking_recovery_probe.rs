#![no_std]
#![no_main]

use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_WORKERS: usize = 6;
const WORKER_ITERS: usize = 256;
const SPIN_ITERS: usize = 20_000;

static COMPLETED: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("parking_recovery_probe: starting");

    let mut handles = [const { None }; NUM_WORKERS];
    for slot in &mut handles {
        *slot = Some(spawn(worker).expect("failed to spawn worker"));
    }

    while COMPLETED.load(Ordering::Acquire) < NUM_WORKERS {
        yield_now();
    }

    for handle in handles {
        handle.expect("missing handle").join();
    }

    serial_println!("parking_recovery_probe: recovered");
}

fn worker() {
    for _ in 0..WORKER_ITERS {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    COMPLETED.fetch_add(1, Ordering::AcqRel);
}
