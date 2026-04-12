#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, Ordering};

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::sync::Notify;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_WORKERS: usize = 40;
const WORKER_SPIN_ITERS: usize = 40_000;

static SECONDARY_SEEN: AtomicBool = AtomicBool::new(false);
static SECONDARY_READY: Notify = Notify::new();

fn main() {
    serial_println!("transfer_recipient: armed");

    for _ in 0..200_000 {
        core::hint::spin_loop();
    }

    let mut handles = [const { None }; NUM_WORKERS];
    for slot in &mut handles {
        *slot = Some(spawn(worker).expect("failed to spawn transfer worker"));
    }

    if !SECONDARY_SEEN.load(Ordering::Acquire) {
        SECONDARY_READY.wait();
    }

    for handle in handles {
        handle.expect("missing transfer handle").join();
    }

    serial_println!("transfer_recipient: done");
}

fn worker() {
    loop {
        if current_vcpu_id() == 1 {
            if !SECONDARY_SEEN.swap(true, Ordering::AcqRel) {
                serial_println!("transfer_recipient: worker on vCPU 1");
                SECONDARY_READY.notify_one();
            }
            break;
        }

        if SECONDARY_SEEN.load(Ordering::Acquire) {
            break;
        }

        for _ in 0..WORKER_SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }
}
