//! Adversarial donor (lock-holding, no-yield).
//!
//! **Purpose:** Exercises the progressiveness-under-locks path. Two uThreads
//! contend on a single shared `Mutex<u64>`, each holding the guard while
//! spinning `LOCK_HOLD_CYCLES` iterations of the same multiplicative hash as
//! `adversarial_donor_compute`. Zero yield points between `Mutex::lock()` return and `MutexGuard`
//! drop.
//!
//!   - With forced-preempt enabled: stall_count = 0. Parked work remains stealable via
//!     ACK-boundary steal; the park-holder's critical section completes
//!     after the forced preempt (the park-ack boundary is set at the next
//!     safe suspension point) and the guard drops cleanly.
//!   - Without forced-preempt (cooperative-only): stall_count > 0. The lock-holder
//!     never voluntarily yields between acquire and release; the
//!     contender-side `park_current()` cooperatively sleeps but the
//!     VMM-issued park-request against the lock-holder cannot complete.
//!     THIS STALL/DEADLOCK IS EXPECTED — it is the ablation evidence that
//!     cooperative-only (Ditto-equivalent) systems cannot harvest from
//!     lock-holding donors. **Do NOT attempt to fix it.**
//!
//! **Yield hygiene (strictly enforced):**
//!   The critical section contains ONLY stack-allocated integer arithmetic
//!   plus a single commit to the shared counter. There are ZERO yield
//!   points between `Mutex::lock()` return and guard drop:
//!     - No `yield_now()`, no `sleep()`, no `park_current()`.
//!     - No heap allocation.
//!     - No I/O, no FluxOS syscalls.
//!     - No nested sync primitives.
//!     - No `println!` or any side-effecting call.
//!   `Mutex::lock()` itself MAY call `park_current()` on the contention
//!   path *before* acquiring — this is outside the critical section and
//!   does not break the adversarial contract.
//!
//! The shared mutex is declared as a `static Mutex<u64>` (const-constructed)
//! because FluxOS's `spawn()` takes a bare `fn()` pointer and cannot capture
//! closure state.

#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use hyperflux_fluxos::sync::Mutex;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

/// Seed for the multiplicative hash — same as the compute donor for cross-fixture
/// comparability.
const HASH_MUL: u64 = 0x9E37_79B9_7F4A_7C15;

/// Iterations held under the mutex per acquire. Tuned to ~33–100 µs on a
/// 2.4-3 GHz core — long enough to stretch any natural yield gap beyond
/// the bounded park-ack timeout under cooperative-only mode.
const LOCK_HOLD_CYCLES: u64 = 100_000;

/// Single shared counter guarded by a sleeping mutex. Const-constructed so
/// it can sit in `static` without an init hook — both workers are plain
/// `fn()` entry points with no captured state.
static SHARED_COUNTER: Mutex<u64> = Mutex::new(0u64);

/// Total batches completed across both workers. Updated between batches —
/// OUTSIDE the critical section.
static BATCHES: AtomicU64 = AtomicU64::new(0);

/// Shutdown flag. Polled between batches — OUTSIDE the critical section.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

fn main() {
    serial_println!("adversarial_donor_lock_holding: armed (2 contending workers)");
    spawn(worker_a).expect("failed to spawn adversarial-donor-lock worker-a");
    spawn(worker_b).expect("failed to spawn adversarial-donor-lock worker-b");
    yield_now();

    loop {
        unsafe {
            core::arch::asm!("hlt");
        }
    }
}

/// Worker A — lower seed; first contender on SHARED_COUNTER.
fn worker_a() {
    run_worker("worker_a", 0x1111_1111_1111_1111);
}

/// Worker B — upper seed; second contender on SHARED_COUNTER.
fn worker_b() {
    run_worker("worker_b", 0xEEEE_EEEE_EEEE_EEEE);
}

/// Inner loop shared by both workers.
///
/// Per iteration:
///   1. Acquire `SHARED_COUNTER` mutex (may cooperative-park if contended).
///   2. Inside the critical section: spin for `LOCK_HOLD_CYCLES` arithmetic
///      iterations — NO yield points allowed here.
///   3. Commit the accumulator into the shared counter.
///   4. Drop the guard (unlock; may wake one contender).
///   5. Check the shutdown flag OUTSIDE the critical section.
fn run_worker(name: &'static str, seed: u64) {
    let mut acc: u64 = seed;
    serial_println!(
        "adversarial_donor_lock_holding: {} active (seed={:#018x})",
        name,
        seed
    );

    loop {
        let mut guard = SHARED_COUNTER.lock();

        // ── CRITICAL SECTION ────────────────────────────────────────────
        // No yield points allowed here. Pure arithmetic on stack state
        // followed by a single shared-counter update.
        for idx in 0..LOCK_HOLD_CYCLES {
            acc = acc.wrapping_mul(HASH_MUL).wrapping_add(idx);
        }
        *guard = guard.wrapping_add(acc);
        // ── /CRITICAL SECTION ───────────────────────────────────────────

        drop(guard);

        let batch = BATCHES.fetch_add(1, Ordering::AcqRel) + 1;
        if batch <= 6 {
            serial_println!(
                "adversarial_donor_lock_holding: {} batch {} (acc={:#018x})",
                name,
                batch,
                acc
            );
        }

        if SHUTDOWN.load(Ordering::Acquire) {
            serial_println!("adversarial_donor_lock_holding: {} shutdown, exiting", name);
            return;
        }
    }
}
