#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_SEED_WORKERS: usize = 40;
const NUM_DEPENDENT_WAITERS: usize = 4;
const NUM_POST_GATE_CHILDREN: usize = 2;
const SPIN_ITERS: usize = 40_000;

static ARMED: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);
static GATE_OPEN: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);
static SEED_BACKLOG_READY: core::sync::atomic::AtomicBool =
    core::sync::atomic::AtomicBool::new(false);
static COORDINATOR_DONE: core::sync::atomic::AtomicBool =
    core::sync::atomic::AtomicBool::new(false);
static DEPENDENT_WAITERS_DONE: core::sync::atomic::AtomicUsize =
    core::sync::atomic::AtomicUsize::new(0);
static POST_GATE_CHILDREN_DONE: core::sync::atomic::AtomicUsize =
    core::sync::atomic::AtomicUsize::new(0);
static SEED_WORKERS_DONE: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

fn main() {
    serial_println!("parking_hostile_progress_probe: starting");

    for _ in 0..200_000 {
        core::hint::spin_loop();
    }

    for _ in 0..NUM_SEED_WORKERS {
        spawn(seed_worker).expect("failed to spawn seed worker");
    }

    while !COORDINATOR_DONE.load(core::sync::atomic::Ordering::Acquire)
        || DEPENDENT_WAITERS_DONE.load(core::sync::atomic::Ordering::Acquire)
            < NUM_DEPENDENT_WAITERS
        || POST_GATE_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire)
            < NUM_POST_GATE_CHILDREN
        || SEED_WORKERS_DONE.load(core::sync::atomic::Ordering::Acquire) < NUM_SEED_WORKERS
    {
        yield_now();
    }

    serial_println!("parking_hostile_progress_probe: recovered");
}

fn dependent_waiter() {
    while !GATE_OPEN.load(core::sync::atomic::Ordering::Acquire) {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    for _ in 0..4 {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    DEPENDENT_WAITERS_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}

fn post_gate_child() {
    for _ in 0..4 {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }

    POST_GATE_CHILDREN_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}

fn seed_worker() {
    let mut coordinator = false;

    loop {
        let vcpu_id = current_vcpu_id();
        if vcpu_id == 0
            && !ARMED.load(core::sync::atomic::Ordering::Acquire)
            && !SEED_BACKLOG_READY.swap(true, core::sync::atomic::Ordering::AcqRel)
        {
            serial_println!("parking_hostile_progress_probe: seed backlog ready");
        }

        if vcpu_id == 1 && !ARMED.swap(true, core::sync::atomic::Ordering::AcqRel) {
            coordinator = true;
            serial_println!("parking_hostile_progress_probe: armed");
            for _ in 0..NUM_DEPENDENT_WAITERS {
                spawn(dependent_waiter).expect("failed to spawn dependent waiter");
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
        while current_vcpu_id() == 1 {
            for _ in 0..SPIN_ITERS {
                core::hint::spin_loop();
            }
            yield_now();
        }

        serial_println!(
            "parking_hostile_progress_probe: gate opened on vCPU {}",
            current_vcpu_id()
        );
        GATE_OPEN.store(true, core::sync::atomic::Ordering::Release);

        for _ in 0..NUM_POST_GATE_CHILDREN {
            spawn(post_gate_child).expect("failed to spawn post-gate child");
        }

        while DEPENDENT_WAITERS_DONE.load(core::sync::atomic::Ordering::Acquire)
            < NUM_DEPENDENT_WAITERS
            || POST_GATE_CHILDREN_DONE.load(core::sync::atomic::Ordering::Acquire)
                < NUM_POST_GATE_CHILDREN
        {
            for _ in 0..SPIN_ITERS {
                core::hint::spin_loop();
            }
            yield_now();
        }

        serial_println!(
            "parking_hostile_progress_probe: post-gate enqueue drained on vCPU {}",
            current_vcpu_id()
        );
        serial_println!(
            "parking_hostile_progress_probe: coordinator done on vCPU {}",
            current_vcpu_id()
        );
        COORDINATOR_DONE.store(true, core::sync::atomic::Ordering::Release);
    }

    SEED_WORKERS_DONE.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
}
