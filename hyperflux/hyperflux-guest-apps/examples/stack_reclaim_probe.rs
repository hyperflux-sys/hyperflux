//! Free stacks cached by one vCPU must be usable by the others.
//!
//! Each round leaves free stacks in the cache of every vCPU. While those vCPUs
//! keep running, one thread then spawns until a spawn fails, which must happen
//! only after it has used the stacks from all the caches. Spawning must work
//! again once the threads have exited.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::fluxos::runtime::configured_vcpus;
use hyperflux_fluxos::{JoinHandle, serial_println, spawn, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const ROUNDS: usize = 20;
/// More than two magazines, so that both of a vCPU's magazines fill up.
const WARM_THREADS: usize = 24;

static STOP: AtomicBool = AtomicBool::new(false);
static RELEASE: AtomicBool = AtomicBool::new(false);
static WARMED: AtomicUsize = AtomicUsize::new(0);
static ROUND: AtomicUsize = AtomicUsize::new(0);

fn hold() {
    while !RELEASE.load(Ordering::Acquire) {
        yield_now();
    }
}

fn short() {}

/// Fills this vCPU's stack cache once per round and otherwise stays running.
fn warmer() {
    let mut seen = 0;
    while !STOP.load(Ordering::Acquire) {
        let round = ROUND.load(Ordering::Acquire);
        if round != seen {
            seen = round;
            let handles: Vec<JoinHandle> = (0..WARM_THREADS)
                .filter_map(|_| spawn(short).ok())
                .collect();
            for handle in handles {
                handle.join();
            }
            WARMED.fetch_add(1, Ordering::AcqRel);
        }
        yield_now();
    }
}

/// Spawns holders until a spawn fails, and returns how many there were.
fn fill() -> usize {
    RELEASE.store(false, Ordering::Release);
    let mut handles = Vec::new();
    while let Ok(handle) = spawn(hold) {
        handles.push(handle);
    }
    let count = handles.len();
    RELEASE.store(true, Ordering::Release);
    for handle in handles {
        handle.join();
    }
    count
}

fn main() {
    let warmers = configured_vcpus() - 1;
    let handles: Vec<JoinHandle> = (0..warmers)
        .map(|_| spawn_closure(Box::new(warmer)).expect("warmer"))
        .collect();

    let mut least = usize::MAX;
    let mut most = 0;
    for round in 1..=ROUNDS {
        WARMED.store(0, Ordering::Release);
        ROUND.store(round, Ordering::Release);
        while WARMED.load(Ordering::Acquire) < warmers {
            yield_now();
        }
        let count = fill();
        least = least.min(count);
        most = most.max(count);
    }
    serial_println!(
        "stack_reclaim_probe: vcpu={} least={} most={}",
        current_vcpu_id(),
        least,
        most
    );
    // Every round has the same stacks to use, wherever the caches left them.
    // A thread that is still exiting can hold one for a moment.
    assert!(least + warmers + 1 >= most, "free stacks were out of reach");

    STOP.store(true, Ordering::Release);
    for handle in handles {
        handle.join();
    }
    spawn(short).expect("spawn after exhaustion").join();
    serial_println!("stack_reclaim_probe: ok");
}
