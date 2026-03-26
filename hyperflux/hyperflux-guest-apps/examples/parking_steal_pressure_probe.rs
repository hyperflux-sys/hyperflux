#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main, vcpus = 2);

const NUM_WORKERS: usize = 40;
const WORKER_ITERS: usize = 128;
const SPIN_ITERS: usize = 10_000;

static COMPLETED: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

fn main() {
    serial_println!("parking_steal_pressure_probe: starting");

    let mut handles = [const { None }; NUM_WORKERS];
    for slot in &mut handles {
        *slot = Some(spawn(worker).expect("failed to spawn worker"));
    }
    serial_println!("parking_steal_pressure_probe: armed");

    while COMPLETED.load(core::sync::atomic::Ordering::Acquire) < NUM_WORKERS {
        yield_now();
    }

    for handle in handles {
        handle.expect("missing handle").join();
    }

    serial_println!("parking_steal_pressure_probe: recovered");
}

fn worker() {
    for _ in 0..WORKER_ITERS {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    COMPLETED.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}
