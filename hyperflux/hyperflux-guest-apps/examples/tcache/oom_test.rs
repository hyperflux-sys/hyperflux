#![no_std]
#![no_main]
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

static LIVE_WORKERS: AtomicUsize = AtomicUsize::new(0);
const MAX_SPAWN_ATTEMPTS: usize = 64;

fn main() {
    serial_println!("oom_test: starting");

    let held0 = spawn(worker).ok();
    let held1 = spawn(worker).ok();
    let held2 = spawn(worker).ok();
    let held3 = spawn(worker).ok();

    for _ in 0..MAX_SPAWN_ATTEMPTS {
        if spawn(worker).is_err() {
            serial_println!("oom_test: spawn returned Err");
            break;
        }
    }

    for _ in 0..(MAX_SPAWN_ATTEMPTS * 2) {
        yield_now();
    }

    let probe = spawn(probe_worker).expect("failed to spawn probe worker");
    probe.join();
    serial_println!(
        "oom_test: probe live_workers={}",
        LIVE_WORKERS.load(Ordering::SeqCst)
    );

    if let Some(handle) = held0 {
        handle.join();
    }
    if let Some(handle) = held1 {
        handle.join();
    }
    if let Some(handle) = held2 {
        handle.join();
    }
    if let Some(handle) = held3 {
        handle.join();
    }

    for _ in 0..4 {
        let handle = spawn(worker).expect("failed to respawn worker");
        handle.join();
    }

    serial_println!("OOM_RECOVERY_PASS");
}

fn worker() {
    LIVE_WORKERS.fetch_add(1, Ordering::SeqCst);
    yield_now();
    LIVE_WORKERS.fetch_sub(1, Ordering::SeqCst);
}

fn probe_worker() {
    LIVE_WORKERS.fetch_add(1, Ordering::SeqCst);
    yield_now();
    LIVE_WORKERS.fetch_sub(1, Ordering::SeqCst);
}
