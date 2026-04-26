#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_SEED_WORKERS: usize = 40;
const NUM_PARKED_CHILDREN: usize = 2;
const NUM_POST_PARK_CHILDREN: usize = 2;
const SPIN_ITERS: usize = 40_000;

static ARMED: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);
static COORDINATOR_DONE: core::sync::atomic::AtomicBool =
    core::sync::atomic::AtomicBool::new(false);
static PARKED_CHILDREN_DONE: core::sync::atomic::AtomicUsize =
    core::sync::atomic::AtomicUsize::new(0);
static POST_PARK_CHILDREN_DONE: core::sync::atomic::AtomicUsize =
    core::sync::atomic::AtomicUsize::new(0);
static SEED_WORKERS_DONE: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

fn main() {
    serial_println!("parking_steal_pressure_probe: starting");

    for _ in 0..200_000 {
        core::hint::spin_loop();
    }

    for _ in 0..NUM_SEED_WORKERS {
        spawn(seed_worker).expect("failed to spawn seed worker");
    }

    while !COORDINATOR_DONE.load(core::sync::atomic::Ordering::Acquire)
        || PARKED_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire) < NUM_PARKED_CHILDREN
        || POST_PARK_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire)
            < NUM_POST_PARK_CHILDREN
        || SEED_WORKERS_DONE.load(core::sync::atomic::Ordering::Acquire) < NUM_SEED_WORKERS
    {
        yield_now();
    }

    serial_println!("parking_steal_pressure_probe: recovered");
}

fn parked_child() {
    for _ in 0..8 {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    PARKED_CHILDREN_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}

fn post_park_child() {
    for _ in 0..4 {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    POST_PARK_CHILDREN_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}

fn seed_worker() {
    let mut coordinator = false;

    loop {
        let vcpu_id = current_vcpu_id();
        if vcpu_id == 1 && !ARMED.swap(true, core::sync::atomic::Ordering::AcqRel) {
            coordinator = true;
            serial_println!("parking_steal_pressure_probe: armed");
            for _ in 0..NUM_PARKED_CHILDREN {
                spawn(parked_child).expect("failed to spawn parked child");
            }
            break;
        }

        if ARMED.load(core::sync::atomic::Ordering::Acquire) {
            break;
        }

        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    if coordinator {
        while PARKED_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire) < NUM_PARKED_CHILDREN
        {
            for _ in 0..SPIN_ITERS {
                core::hint::spin_loop();
            }
            yield_now();
        }
        // Keep the post-park phase from completing on the donor vCPU before
        // the host reclaim reaches the guest. The test expects this coordinator
        // to move to an active sibling after vCPU 1 parks.
        while current_vcpu_id() == 1 {
            for _ in 0..SPIN_ITERS {
                core::hint::spin_loop();
            }
            yield_now();
        }
        for _ in 0..NUM_POST_PARK_CHILDREN {
            spawn(post_park_child).expect("failed to spawn post-park child");
        }
        while POST_PARK_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire)
            < NUM_POST_PARK_CHILDREN
        {
            for _ in 0..SPIN_ITERS {
                core::hint::spin_loop();
            }
            yield_now();
        }
        serial_println!(
            "parking_steal_pressure_probe: post-park enqueue drained on vCPU {}",
            current_vcpu_id()
        );
        serial_println!(
            "parking_steal_pressure_probe: coordinator done on vCPU {}",
            current_vcpu_id()
        );
        COORDINATOR_DONE.store(true, core::sync::atomic::Ordering::Release);
    }

    SEED_WORKERS_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}
