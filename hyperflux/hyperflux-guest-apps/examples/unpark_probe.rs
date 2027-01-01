//! An unpark is there for the next park, whatever the thread waits for in between.
//!
//! `other_waits` unparks the main thread right before or during a wait for something
//! else. Then it parks, which has to return at once, and parks again, which has to
//! block. `take_turns` unparks threads just when they park.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::sync::{Condvar, Mutex, oneshot};
use hyperflux_fluxos::time::sleep;
use hyperflux_fluxos::{JoinHandle, current, park, park_timeout, serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

/// Long enough for the main thread to start its wait.
const STEP: Duration = Duration::from_millis(5);
/// Far longer than any wait here takes.
const LONG: Duration = Duration::from_secs(2);

static LOCK: Mutex<()> = Mutex::new(());
static LOCKED: AtomicBool = AtomicBool::new(false);
static UNPARKED: AtomicBool = AtomicBool::new(false);
static DONE: Mutex<bool> = Mutex::new(false);
static DONE_CHANGED: Condvar = Condvar::new();

/// Waits that the helper ends, or that last until it has unparked the main thread.
const WAITS: [(&str, fn(&JoinHandle)); 4] = [
    ("a sleep", |_| {
        sleep(STEP * 2);
        while !UNPARKED.load(Ordering::Acquire) {
            sleep(STEP);
        }
    }),
    ("a contended lock", |_| drop(LOCK.lock())),
    ("a condition variable", |_| {
        let mut done = DONE.lock();
        while !*done {
            done = DONE_CHANGED.wait(done);
        }
    }),
    ("a join", |helper| {
        helper.join_timeout(LONG).expect("the helper should exit");
    }),
];

/// Ends each of the waits above, but unparks the main thread a while before.
fn spawn_helper(unpark_during_wait: bool) -> JoinHandle {
    let main = current().unpark_handle();
    LOCKED.store(false, Ordering::Release);
    UNPARKED.store(!unpark_during_wait, Ordering::Release);
    *DONE.lock() = false;

    let helper = spawn_closure(Box::new(move || {
        let lock = LOCK.lock();
        LOCKED.store(true, Ordering::Release);
        sleep(STEP);
        if unpark_during_wait {
            main.unpark();
            UNPARKED.store(true, Ordering::Release);
        }
        sleep(STEP);
        drop(lock);
        *DONE.lock() = true;
        DONE_CHANGED.notify_one();
    }))
    .expect("spawn the helper");
    while !LOCKED.load(Ordering::Acquire) {
        sleep(Duration::from_micros(100));
    }
    helper
}

fn other_waits() -> bool {
    let mut ok = true;
    for (name, wait) in WAITS {
        for (when, during) in [("before", false), ("during", true)] {
            let helper = spawn_helper(during);
            if !during {
                current().unpark_handle().unpark();
            }
            wait(&helper);

            if park_timeout(LONG).timed_out() {
                serial_println!("unpark_probe: lost an unpark {} {}", when, name);
                ok = false;
            }
            if !park_timeout(STEP).timed_out() {
                serial_println!("unpark_probe: an unpark {} {} ended two parks", when, name);
                ok = false;
            }
            helper.join();
        }
    }
    ok
}

/// Two threads unpark each other in turn. One that loses an unpark stops both.
fn take_turns() -> bool {
    const ROUNDS: u32 = 50_000;

    let main = current().unpark_handle();
    let (tx, mut rx) = oneshot::channel();
    let other = spawn_closure(Box::new(move || {
        assert!(tx.send(current().unpark_handle()).is_ok());
        for _ in 0..ROUNDS {
            park();
            main.unpark();
        }
    }))
    .expect("spawn the other thread");
    let other_handle = rx.recv().expect("the other thread should send its handle");
    for round in 0..ROUNDS {
        other_handle.unpark();
        // So that the answer comes at different moments of the park below.
        for _ in 0..round % 64 {
            core::hint::spin_loop();
        }
        if park_timeout(LONG).timed_out() {
            serial_println!("unpark_probe: lost an unpark in round {}", round);
            return false;
        }
    }
    other.join();
    true
}

fn main() {
    if other_waits() && take_turns() {
        serial_println!("unpark_probe: ok");
    }
}
