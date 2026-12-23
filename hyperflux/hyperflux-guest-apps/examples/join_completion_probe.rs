//! A join returns when its thread is done, and not before.
//!
//! `stray_wakes` wakes the joining thread while the other one still runs.
//! `finish_while_joining` sweeps the start of a join across the moment the
//! thread finishes. A join that misses that moment sleeps until a watchdog on
//! another vCPU cancels it. It needs three vCPUs.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::sync::{CancellationToken, Mutex};
use hyperflux_fluxos::thread::{JoinTimeoutError, JoinWaitError, current};
use hyperflux_fluxos::{JoinHandle, serial_println, spawn_closure, time};

hyperflux_fluxos::entry!(main);

const ROUNDS: u64 = 10_000;
/// Far longer than a round takes.
const STUCK_CYCLES: u64 = 1_000_000_000;
const LONG: Duration = Duration::from_secs(20);

static ROUND: AtomicU64 = AtomicU64::new(0);
static STOP: AtomicBool = AtomicBool::new(false);
static TOKEN: Mutex<Option<CancellationToken>> = Mutex::new(None);

fn spin(cycles: u64) {
    let start = read_tsc_serialized();
    while read_tsc_serialized() - start < cycles {
        core::hint::spin_loop();
    }
}

/// A thread that runs for 20 ms, with a wake already pending for this one.
fn sleeper_and_stray_wake() -> JoinHandle {
    let sleeper =
        spawn_closure(Box::new(|| time::sleep(Duration::from_millis(20)))).expect("spawn sleeper");
    current().unpark_handle().unpark();
    sleeper
}

fn check(ok: bool, failure: &'static str) -> Result<(), &'static str> {
    if ok { Ok(()) } else { Err(failure) }
}

fn stray_wakes() -> Result<(), &'static str> {
    let token = CancellationToken::new();
    let short = Duration::from_millis(1);

    let sleeper = sleeper_and_stray_wake();
    check(
        sleeper.join_timeout(short) == Err(JoinTimeoutError::TimedOut),
        "join_timeout took a stray wake for the end of the thread",
    )?;
    current().unpark_handle().unpark();
    check(
        sleeper.join_timeout(LONG).is_ok() && sleeper.is_finished(),
        "join_timeout did not wait for the thread",
    )?;

    let sleeper = sleeper_and_stray_wake();
    check(
        sleeper.join_cancelable(&token).is_ok() && sleeper.is_finished(),
        "join_cancelable did not wait for the thread",
    )?;

    let sleeper = sleeper_and_stray_wake();
    check(
        sleeper.join_timeout_cancelable(short, &token) == Err(JoinWaitError::TimedOut),
        "join_timeout_cancelable took a stray wake for the end of the thread",
    )?;
    token.cancel();
    check(
        sleeper.join_timeout_cancelable(LONG, &token) == Err(JoinWaitError::Cancelled),
        "join_timeout_cancelable ignored its token",
    )?;
    sleeper.join();
    Ok(())
}

fn watchdog() {
    let (mut round, mut since) = (0, read_tsc_serialized());
    while !STOP.load(Ordering::Acquire) {
        let now = ROUND.load(Ordering::Acquire);
        if now != round {
            (round, since) = (now, read_tsc_serialized());
        } else if read_tsc_serialized() - since > STUCK_CYCLES {
            if let Some(token) = TOKEN.lock().take() {
                token.cancel();
            }
        }
        core::hint::spin_loop();
    }
}

fn finish_while_joining() -> Result<(), &'static str> {
    let dog = spawn_closure(Box::new(watchdog)).expect("spawn watchdog");
    let mut missed = false;
    for round in 1..=ROUNDS {
        let token = CancellationToken::new();
        *TOKEN.lock() = Some(token.clone());
        ROUND.store(round, Ordering::Release);

        let runs = Arc::new(AtomicBool::new(false));
        let child_runs = runs.clone();
        let child = spawn_closure(Box::new(move || {
            child_runs.store(true, Ordering::Release);
            spin(1_000);
        }))
        .expect("spawn child");
        while !runs.load(Ordering::Acquire) {
            core::hint::spin_loop();
        }
        spin(round % 3_000);
        if round % 2 == 0 {
            let _ = child.join_cancelable(&token);
        } else {
            let _ = child.join_timeout_cancelable(LONG, &token);
        }
        missed = token.is_cancelled();
        if missed {
            break;
        }
    }
    STOP.store(true, Ordering::Release);
    dog.join();
    check(!missed, "a join missed the end of its thread")
}

fn main() {
    // Both run, so that one failure does not hide the other.
    let results = [stray_wakes(), finish_while_joining()];
    for failure in results.iter().filter_map(|result| result.err()) {
        serial_println!("join_completion_probe: {}", failure);
    }
    if results.iter().all(|result| result.is_ok()) {
        serial_println!("join_completion_probe: ok");
    }
}
