//! A thread pinned to a sleeping vCPU has to run after another vCPU wakes it.
//!
//! The coordinator is pinned to vCPU 0 and the worker to vCPU 1. They take
//! turns, and nothing else in the VM is ready to run. In the first turn, the
//! coordinator computes until the worker has run, so each of them needs a core.
//! Then the test leaves the VM one core, and the host has to give it to the vCPU
//! that has the ready thread.
//!
//! With a third vCPU, a thread pinned to that one gets ready later, while the other two
//! still take turns. One of them is ready whenever the core is free, so the host has to
//! let the third one have a turn as well.
//!
//! With the argument `busy`, the coordinator then computes until the worker has run once
//! more. Now the two share a core, so the host has to take it from the coordinator.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::fluxos::runtime::{self, configured_vcpus};
use hyperflux_fluxos::sync::Semaphore;
use hyperflux_fluxos::time::{Instant, sleep};
use hyperflux_fluxos::{hint, serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

/// Long enough for a vCPU that has nothing to run to give up its core.
const PAUSE: Duration = Duration::from_millis(100);

/// Long enough for the test to take one of the cores away meanwhile.
const DURATION: Duration = Duration::from_secs(1);

/// How long the third thread can wait. The host has to choose it next or soon after.
const MAX_TURNS: usize = 100;

struct Turns {
    /// Whether the vCPU has its pinned thread.
    taken: Box<[AtomicBool]>,
    worker_ran: AtomicBool,
    third_ran: AtomicBool,
    coordinator: Semaphore,
    worker: Semaphore,
    third: Semaphore,
    done: Semaphore,
}

/// Runs in a pinned thread, so the vCPU stays the same.
fn take_turns(turns: &Turns) {
    let vcpu = current_vcpu_id();
    if turns.taken[vcpu].swap(true, Ordering::AcqRel) {
        return;
    }
    if vcpu == 0 {
        turns.coordinator.acquire();
        sleep(PAUSE);
        turns.worker.release();
        while !turns.worker_ran.load(Ordering::Acquire) {
            hint::spin_loop();
        }
        turns.coordinator.acquire();
        serial_println!("pinned_wake_probe: ready");

        let start = Instant::now();
        while start.elapsed() < DURATION {
            turns.worker.release();
            turns.coordinator.acquire();
        }
        turns.third.release();
        let mut waited = 0;
        while turns.taken.len() > 2 && !turns.third_ran.load(Ordering::Acquire) {
            turns.worker.release();
            turns.coordinator.acquire();
            waited += 1;
            assert!(waited < MAX_TURNS, "the third thread has no turn");
        }
        if runtime::args().any(|arg| arg == "busy") {
            turns.worker_ran.store(false, Ordering::Release);
            turns.worker.release();
            while !turns.worker_ran.load(Ordering::Acquire) {
                hint::spin_loop();
            }
            turns.coordinator.acquire();
        }
        turns.done.release();
    } else if vcpu == 2 {
        turns.third.acquire();
        turns.third_ran.store(true, Ordering::Release);
    } else {
        loop {
            turns.worker.acquire();
            turns.worker_ran.store(true, Ordering::Release);
            turns.coordinator.release();
        }
    }
}

/// Leaves a pinned thread on the vCPU that runs this, and keeps that vCPU busy until all
/// have one.
///
/// A thread that ended early would not do: the vCPUs that are free take over every thread
/// that waits, so a vCPU that is always busy might never get one of them.
fn pin_a_thread_to_every_vcpu(turns: &Arc<Turns>) {
    while !turns
        .taken
        .iter()
        .all(|taken| taken.load(Ordering::Acquire))
    {
        if !turns.taken[current_vcpu_id()].load(Ordering::Acquire) {
            let theirs = turns.clone();
            spawn_pinned_closure(Box::new(move || take_turns(&theirs)))
                .expect("spawn a pinned thread");
        }
        for _ in 0..10_000 {
            hint::spin_loop();
        }
        yield_now();
    }
}

fn main() {
    let turns = Arc::new(Turns {
        taken: (0..configured_vcpus())
            .map(|_| AtomicBool::new(false))
            .collect(),
        worker_ran: AtomicBool::new(false),
        third_ran: AtomicBool::new(false),
        coordinator: Semaphore::new(0),
        worker: Semaphore::new(0),
        third: Semaphore::new(0),
        done: Semaphore::new(0),
    });

    // One busy thread per vCPU, so none of them can do without the others' vCPUs.
    for _ in 1..configured_vcpus() {
        let theirs = turns.clone();
        spawn_closure(Box::new(move || pin_a_thread_to_every_vcpu(&theirs)))
            .expect("spawn a thread");
    }
    pin_a_thread_to_every_vcpu(&turns);

    serial_println!("pinned_wake_probe: started");
    turns.coordinator.release();
    turns.done.acquire();
    serial_println!("pinned_wake_probe: ok");
}
