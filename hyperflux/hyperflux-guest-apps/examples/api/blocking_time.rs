#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::sync::oneshot;
use hyperflux_fluxos::time::{self, Instant};
use hyperflux_fluxos::{current, park, park_timeout, serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

static JOIN_WORKER_DONE: AtomicBool = AtomicBool::new(false);

static WORKER_RESUMED: AtomicBool = AtomicBool::new(false);

fn main() {
    // An unpark does not end a join, and the join leaves it for the next park.
    let join_worker = spawn_closure(Box::new(|| {
        time::sleep(Duration::from_millis(2));
        JOIN_WORKER_DONE.store(true, Ordering::Release);
    }))
    .expect("join regression worker");
    current().unpark_handle().unpark();
    join_worker.join();
    assert!(
        JOIN_WORKER_DONE.load(Ordering::Acquire),
        "join returned before completion"
    );
    assert!(!park_timeout(Duration::from_secs(1)).timed_out());

    let (tx, mut rx) = oneshot::channel();
    let worker = spawn_closure(Box::new(move || {
        let handle = current().unpark_handle();
        assert!(tx.send(handle).is_ok(), "oneshot send should succeed");
        park();
        WORKER_RESUMED.store(true, Ordering::Release);
    }))
    .expect("spawn_closure failed");

    let handle = rx.recv().expect("oneshot recv should succeed");
    time::sleep(Duration::from_millis(1));
    assert!(handle.unpark(), "unpark should wake the blocked worker");
    worker.join();
    assert!(WORKER_RESUMED.load(Ordering::Acquire));

    assert!(park_timeout(Duration::from_millis(2)).timed_out());
    assert!(time::timeout(Duration::from_millis(2)).timed_out());

    // An unpark ends a park, but not a sleep.
    current().unpark_handle().unpark();
    let sleep_start = Instant::now();
    time::sleep(Duration::from_millis(3));
    assert!(sleep_start.elapsed() >= Duration::from_millis(3));

    let deadline_base = Instant::now();
    let deadline = deadline_base
        .checked_add(Duration::from_millis(3))
        .expect("checked_add should not overflow");
    assert!(
        deadline.checked_sub(Duration::from_millis(1)).is_some(),
        "checked_sub should stay in range for nearby deadlines"
    );
    current().unpark_handle().unpark();
    time::sleep_until(deadline);
    assert!(
        Instant::now().checked_duration_since(deadline).is_some(),
        "sleep_until should not end before the deadline"
    );

    // A short sleep ends before a long one that began first. The short one ends too soon
    // for the vCPU to give up its core.
    static LONG_SLEEP_ENDED: AtomicBool = AtomicBool::new(false);
    let long = spawn_closure(Box::new(|| {
        time::sleep(Duration::from_secs(1));
        LONG_SLEEP_ENDED.store(true, Ordering::Release);
    }))
    .expect("spawn the long sleeper");
    yield_now();
    time::sleep(Duration::from_micros(50));
    assert!(!LONG_SLEEP_ENDED.load(Ordering::Acquire));
    long.join();

    serial_println!("api_blocking_time: success");
}
