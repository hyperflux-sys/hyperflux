#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_THREADS: usize = 8;
const WORKER_ITERS: usize = 64;

fn main() {
    serial_println!("queue_drain_probe: starting");

    let mut handles = [None, None, None, None, None, None, None, None];
    for (idx, slot) in handles.iter_mut().enumerate() {
        *slot = Some(spawn(worker).expect("failed to spawn worker"));
        serial_println!("queue_drain_probe: spawned worker {}", idx);
    }

    for (idx, handle) in handles.into_iter().enumerate() {
        if let Some(handle) = handle {
            handle.join();
            serial_println!("queue_drain_probe: worker {} joined", idx);
        }
    }

    // Force the scheduler back through an idle publication path before exit.
    for _ in 0..8 {
        yield_now();
    }

    serial_println!("queue_drain_probe: drained");
}

fn worker() {
    for _ in 0..WORKER_ITERS {
        core::hint::spin_loop();
        yield_now();
    }
}
