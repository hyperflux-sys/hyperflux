//! Threads that exit must give back everything they used, and nothing may
//! still use them afterwards.
//!
//! `churn` spawns and joins far more threads than the VM's memory could hold if
//! any of them left something behind. `races` lets short-lived threads exit
//! while others may still be waking them: a timeout races a wake, a joiner
//! returns and exits while the joined thread is still waking it, and an unpark
//! handle is used after its thread is gone and its descriptor may be reused.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime::configured_vcpus;
use hyperflux_fluxos::sync::{Mutex, WaitQueue};
use hyperflux_fluxos::thread::{UnparkHandle, current};
use hyperflux_fluxos::{JoinHandle, serial_println, spawn, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

/// A leaked descriptor is over 1 KiB, so this would need about 400 MiB.
const CHURN: usize = 300_000;
const RACES: usize = 20_000;

static RAN: AtomicUsize = AtomicUsize::new(0);

fn count() {
    RAN.fetch_add(1, Ordering::Relaxed);
}

fn on_every_vcpu(body: fn(usize, usize)) {
    let workers = configured_vcpus();
    let handles: Vec<JoinHandle> = (0..workers)
        .map(|worker| spawn_closure(Box::new(move || body(worker, workers))).expect("worker"))
        .collect();
    for handle in handles {
        handle.join();
    }
}

fn churn(_: usize, workers: usize) {
    for index in 0..CHURN / workers {
        if index % 2 == 0 {
            spawn(count).expect("spawn").join();
        } else {
            spawn_closure(Box::new(count)).expect("spawn").join();
        }
    }
}

static QUEUE: WaitQueue = WaitQueue::new();
static HANDLES: Mutex<Vec<UnparkHandle>> = Mutex::new(Vec::new());

fn races(worker: usize, workers: usize) {
    for index in 0..RACES / workers {
        // Waits about as long as it takes the wakes below to arrive.
        let waiter = spawn_closure(Box::new(move || {
            if index % 4 == 0 {
                HANDLES.lock().push(current().unpark_handle());
            }
            QUEUE.wait_timeout(Duration::from_micros((index % 8) as u64));
            count();
        }))
        .expect("spawn waiter");

        // Its only job is to join and exit, so it is gone right after the wake.
        let done = Arc::new(AtomicBool::new(false));
        let joined = done.clone();
        spawn_closure(Box::new(move || {
            waiter.join();
            joined.store(true, Ordering::Release);
        }))
        .expect("spawn joiner");

        while !done.load(Ordering::Acquire) {
            QUEUE.wake_one();
            yield_now();
        }
        if index % 64 == worker {
            // Most of these threads have exited by now.
            let handles = core::mem::take(&mut *HANDLES.lock());
            for handle in &handles {
                handle.unpark();
            }
        }
    }
}

fn main() {
    let workers = configured_vcpus();
    on_every_vcpu(churn);
    let ran = RAN.swap(0, Ordering::Relaxed);
    assert_eq!(ran, CHURN / workers * workers);
    serial_println!("thread_reuse_stress: churn ok ({} threads)", ran);

    on_every_vcpu(races);
    let ran = RAN.load(Ordering::Relaxed);
    assert_eq!(ran, RACES / workers * workers);
    serial_println!("thread_reuse_stress: races ok ({} threads)", ran);
}
