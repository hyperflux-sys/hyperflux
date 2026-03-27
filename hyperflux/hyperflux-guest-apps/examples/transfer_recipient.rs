#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn, yield_now};
use hyperflux_fluxos::sched::get_vcpu_id;

hyperflux_fluxos::entry!(main, vcpus = 2);

const NUM_WORKERS: usize = 40;
const WORKER_SPIN_ITERS: usize = 40_000;

static SECONDARY_SEEN: core::sync::atomic::AtomicBool =
    core::sync::atomic::AtomicBool::new(false);
static COMPLETED: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

fn main() {
    serial_println!("transfer_recipient: armed");

    for _ in 0..200_000 {
        core::hint::spin_loop();
    }

    let mut handles = [const { None }; NUM_WORKERS];
    for slot in &mut handles {
        *slot = Some(spawn(worker).expect("failed to spawn transfer worker"));
    }

    while !SECONDARY_SEEN.load(core::sync::atomic::Ordering::Acquire) {
        yield_now();
    }

    while COMPLETED.load(core::sync::atomic::Ordering::Acquire) < NUM_WORKERS {
        yield_now();
    }

    for handle in handles {
        handle.expect("missing transfer handle").join();
    }

    serial_println!("transfer_recipient: done");
}

fn worker() {
    loop {
        if get_vcpu_id() == 1 {
            if !SECONDARY_SEEN.swap(true, core::sync::atomic::Ordering::AcqRel) {
                serial_println!("transfer_recipient: worker on vCPU 1");
            }
            break;
        }

        if SECONDARY_SEEN.load(core::sync::atomic::Ordering::Acquire) {
            break;
        }

        for _ in 0..WORKER_SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    COMPLETED.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
    yield_now();
}
