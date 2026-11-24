//! Two workers share vCPU0 while a barrier waiter occupies vCPU1.
//!
//! The waiter never goes idle, so vCPU1 does not reach the idle steal path.
//! It has to take one of the workers over from its poll loop, or both run on
//! vCPU0 at half speed until they finish.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::sync::Barrier;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const CHUNKS: usize = 400;
const CHUNK_SPIN_ITERS: usize = 20_000;
const NO_VCPU: usize = usize::MAX;

static WAITER_VCPU: AtomicUsize = AtomicUsize::new(NO_VCPU);
static WAITER_HOLDS: AtomicBool = AtomicBool::new(true);
static CHUNKS_ON_BOOT_VCPU: AtomicUsize = AtomicUsize::new(0);
static CHUNKS_ELSEWHERE: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("barrier_waiter_takeover_probe: starting");
    let boot_vcpu = current_vcpu_id();
    let barrier = Arc::new(Barrier::new(3));

    let waiter_barrier = Arc::clone(&barrier);
    let waiter = spawn_closure(Box::new(move || {
        WAITER_VCPU.store(current_vcpu_id(), Ordering::Release);
        while WAITER_HOLDS.load(Ordering::Acquire) {
            core::hint::spin_loop();
        }
        waiter_barrier.wait();
    }))
    .expect("spawn waiter");
    serial_println!("barrier_waiter_takeover_probe: waiter queued");

    // Do not yield: the waiter must start on the other vCPU, not here.
    while WAITER_VCPU.load(Ordering::Acquire) == NO_VCPU {
        core::hint::spin_loop();
    }
    assert_ne!(WAITER_VCPU.load(Ordering::Acquire), boot_vcpu);

    let workers = [0, 1].map(|_| {
        let worker_barrier = Arc::clone(&barrier);
        spawn_closure(Box::new(move || worker(boot_vcpu, &worker_barrier))).expect("spawn worker")
    });
    WAITER_HOLDS.store(false, Ordering::Release);

    for handle in workers {
        handle.join();
    }
    waiter.join();

    serial_println!(
        "barrier_waiter_takeover_probe: chunks boot_vcpu={} elsewhere={}",
        CHUNKS_ON_BOOT_VCPU.load(Ordering::Acquire),
        CHUNKS_ELSEWHERE.load(Ordering::Acquire)
    );
    serial_println!("barrier_waiter_takeover_probe: complete");
}

fn worker(boot_vcpu: usize, barrier: &Barrier) {
    for _ in 0..CHUNKS {
        for _ in 0..CHUNK_SPIN_ITERS {
            core::hint::spin_loop();
        }
        if current_vcpu_id() == boot_vcpu {
            CHUNKS_ON_BOOT_VCPU.fetch_add(1, Ordering::AcqRel);
        } else {
            CHUNKS_ELSEWHERE.fetch_add(1, Ordering::AcqRel);
        }
        yield_now();
    }
    barrier.wait();
}
