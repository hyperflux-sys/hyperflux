//! Adversarial donor (compute-bound, no-yield).
//!
//! **Purpose:** Used by the cooperative-only ablation.
//!   - With forced-preempt enabled: stall_count = 0 (preempt succeeds; donor is reclaimable).
//!   - Without forced-preempt (cooperative-only): stall_count > 0 (donor stalls, harvest fails).
//!
//! **Yield hygiene (strictly enforced):**
//!   The hot loop body contains ONLY stack-allocated integer arithmetic.
//!   There are ZERO yield points inside the hot body:
//!     - No `yield_now()`, `sleep()`, `park_current()`, or any explicit scheduler
//!       hand-off.
//!     - No heap allocation (no `Vec`, `Box`, or any allocator call).
//!     - No I/O, no FluxOS syscalls.
//!     - No sync primitives (no mutex acquire/release).
//!     - No `println!` or any side-effecting call.
//!
//!   Cooperative checks (shutdown flag + monotonic batch counter) happen at
//!   COARSE granularity OUTSIDE the hot body — once per 10 M-iteration batch.
//!   This is the only concession to liveness; under cooperative-only mode the
//!   VMM park-request STILL cannot succeed without the forced-preempt IPI,
//!   because the gap between batch-boundary checks exceeds the bounded
//!   park-ack timeout.
//!
//! **Reclaim expectations:**
//!   - Default mode: Fluxion's IPI-driven forced-preempt interrupts the hot
//!     loop at any point; donor is reclaimed cleanly.
//!   - cooperative-only mode: the park-request returns
//!     `Err(TransitionError::ForcedPreemptDisabled)`; harvest-event emission
//!     records the failure with reason
//!     `"cooperative_only_forced_preempt_disabled"` — this is the ablation
//!     evidence.

#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

/// Seed for the multiplicative hash hot loop. Derived from the golden ratio
/// fractional part (knuth/fibonacci hashing constant).
const HASH_MUL: u64 = 0x9E37_79B9_7F4A_7C15;

/// Iteration count per batch. Tuned so that one batch takes roughly 10-30 ms
/// on a 2.4-3 GHz core — long enough to dominate any scheduler checkpoint
/// interval.
const BATCH_ITERS: u64 = 10_000_000;

/// Monotonic batch counter. Updated between batches — OUTSIDE the hot body.
static BATCHES: AtomicU64 = AtomicU64::new(0);

/// Shutdown flag. Polled between batches — OUTSIDE the hot body. Set by an
/// external harness when the probe should terminate.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

fn main() {
    serial_println!("adversarial_donor_compute: armed (single non-yielding worker)");
    spawn(worker).expect("failed to spawn adversarial-donor-compute worker");
    yield_now();

    loop {
        unsafe {
            core::arch::asm!("hlt");
        }
    }
}

fn worker() {
    let mut acc: u64 = 0xDEAD_BEEF_CAFE_BABE;
    serial_println!(
        "adversarial_donor_compute: worker active (seed={:#018x})",
        acc
    );

    loop {
        // ── HOT LOOP ────────────────────────────────────────────────────
        // No yield points. No allocations. No syscalls. Pure arithmetic
        // over a register-resident accumulator. The elision guard prevents
        // the compiler from discarding the hash step under aggressive
        // inlining / dead-code elimination.
        for idx in 0..BATCH_ITERS {
            acc = acc.wrapping_mul(HASH_MUL).wrapping_add(idx);
        }
        // Elision guard — ensures `acc` is observable. `core::hint::black_box`
        // would be ideal but we avoid it to match the FluxOS no-std surface.
        unsafe { core::ptr::read_volatile(&acc) };
        // ── /HOT LOOP ───────────────────────────────────────────────────

        let batch = BATCHES.fetch_add(1, Ordering::AcqRel) + 1;
        if batch <= 3 {
            serial_println!(
                "adversarial_donor_compute: batch {} (acc={:#018x})",
                batch,
                acc
            );
        }

        if SHUTDOWN.load(Ordering::Acquire) {
            serial_println!("adversarial_donor_compute: shutdown signal received, exiting");
            return;
        }
    }
}
