//! A thread pinned to a sleeping vCPU has to run after another vCPU wakes it.
//!
//! The coordinator is pinned to vCPU 0 and the worker to vCPU 1. They take
//! turns, and nothing else in the VM is ready to run. In the first turn, the
//! coordinator computes until the worker has run, so each of them needs a core.
//! Then the test leaves the VM one core, and the host has to give it to the vCPU
//! that has the ready thread.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::sync::Semaphore;
use hyperflux_fluxos::time::{Instant, sleep};
use hyperflux_fluxos::{hint, serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

/// Long enough for a vCPU that has nothing to run to give up its core.
const PAUSE: Duration = Duration::from_millis(100);

/// Long enough for the test to take one of the cores away meanwhile.
const DURATION: Duration = Duration::from_secs(1);

struct Turns {
    /// Whether the vCPU has its pinned thread.
    taken: [AtomicBool; 2],
    worker_ran: AtomicBool,
    coordinator: Semaphore,
    worker: Semaphore,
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
        turns.done.release();
    } else {
        loop {
            turns.worker.acquire();
            turns.worker_ran.store(true, Ordering::Release);
            turns.coordinator.release();
        }
    }
}

fn main() {
    let turns = Arc::new(Turns {
        taken: [AtomicBool::new(false), AtomicBool::new(false)],
        worker_ran: AtomicBool::new(false),
        coordinator: Semaphore::new(0),
        worker: Semaphore::new(0),
        done: Semaphore::new(0),
    });

    // Each of these threads leaves a pinned one on the vCPU that it happens to
    // run on. While this thread is busy, that can be the other vCPU.
    while !turns
        .taken
        .iter()
        .all(|taken| taken.load(Ordering::Acquire))
    {
        let theirs = turns.clone();
        spawn_closure(Box::new(move || {
            spawn_pinned_closure(Box::new(move || take_turns(&theirs)))
                .expect("spawn a pinned thread");
        }))
        .expect("spawn a thread");
        for _ in 0..10_000 {
            hint::spin_loop();
        }
        yield_now();
    }

    serial_println!("pinned_wake_probe: started");
    turns.coordinator.release();
    turns.done.acquire();
    serial_println!("pinned_wake_probe: ok");
}
