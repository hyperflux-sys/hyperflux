//! A sleeper that is woken from another vCPU must not cancel other timeouts.
//!
//! Each round parks two threads with deadlines on this vCPU. A waker on the
//! other vCPU wakes the one linked last, which resumes there while this vCPU
//! stays out of its scheduler. The other thread has to time out.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::{current_vcpu_id, read_tsc_serialized};
use hyperflux_fluxos::sync::WaitQueue;
use hyperflux_fluxos::{serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

const ROUNDS: usize = 10;
const TIMEOUT: Duration = Duration::from_millis(5);
/// Far longer than `TIMEOUT` at any plausible TSC rate.
const GIVE_UP_CYCLES: u64 = 2_000_000_000;

#[derive(Default)]
struct Round {
    waker_runs: AtomicBool,
    asleep: AtomicUsize,
    both_parked: AtomicBool,
    woken_runs: AtomicBool,
    timed_out: AtomicBool,
}

fn spin_until(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        core::hint::spin_loop();
    }
}

/// Returns whether the thread that was not woken timed out.
fn round() -> bool {
    let round = Arc::new(Round::default());
    let early_queue = Arc::new(WaitQueue::new());

    // This thread does not yield until the waker runs, so it runs on the other
    // vCPU and keeps that one busy.
    let (r, q) = (round.clone(), early_queue.clone());
    let waker = spawn_closure(Box::new(move || {
        r.waker_runs.store(true, Ordering::Release);
        spin_until(&r.both_parked);
        q.wake_one();
    }))
    .expect("spawn waker");
    spin_until(&round.waker_runs);

    let r = round.clone();
    let sleeper = spawn_pinned_closure(Box::new(move || {
        r.asleep.fetch_add(1, Ordering::AcqRel);
        WaitQueue::new().wait_timeout(TIMEOUT);
        r.timed_out.store(true, Ordering::Release);
    }))
    .expect("spawn sleeper");
    while round.asleep.load(Ordering::Acquire) < 1 {
        yield_now();
    }

    let r = round.clone();
    let early = spawn_closure(Box::new(move || {
        r.asleep.fetch_add(1, Ordering::AcqRel);
        early_queue.wait_timeout(Duration::from_secs(1));
        r.woken_runs.store(true, Ordering::Release);
    }))
    .expect("spawn early");
    while round.asleep.load(Ordering::Acquire) < 2 {
        yield_now();
    }

    // Both threads parked before this one ran again. Do not yield until the
    // woken one has resumed, so this vCPU cannot tidy its list first.
    round.both_parked.store(true, Ordering::Release);
    spin_until(&round.woken_runs);

    let start = read_tsc_serialized();
    while !round.timed_out.load(Ordering::Acquire) {
        if read_tsc_serialized() - start > GIVE_UP_CYCLES {
            return false;
        }
        yield_now();
    }
    waker.join();
    sleeper.join();
    early.join();
    true
}

fn main() {
    serial_println!("remote_wake_sleep_probe: on vCPU {}", current_vcpu_id());
    for index in 0..ROUNDS {
        if !round() {
            serial_println!("remote_wake_sleep_probe: lost timeout in round {}", index);
            return;
        }
    }
    serial_println!("remote_wake_sleep_probe: ok");
}
