#![no_std]
#![no_main]

extern crate alloc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

/// Magazine size is 8 (STACK_MAG_SIZE). With 36 concurrent threads per wave:
///
/// Wave 1 alloc: 5 backend batch-allocs of 8 (40 stacks allocated, 36 consumed).
/// Wave 1 free (join all): the scheduler keeps a small dead-thread quarantine,
/// so only the non-quarantined stacks are immediately reusable.
///
/// Wave 2 alloc exercises ALL slow-path branches:
///   - Fast path: first 8 from loaded magazine
///   - Previous swap: next 8 from previous magazine
///   - Depot pop: at least one shared depot magazine
///   - (Remaining from depot magazine via fast path)
///
/// The most recent dead threads may still be quarantined, so the test verifies
/// that enough released stacks are reused to cover multiple magazines.
const WAVE_SIZE: usize = 36;
const MIN_REUSED_STACKS: usize = 24;

static WAVE1_ADDRS: [AtomicUsize; WAVE_SIZE] = {
    const INIT: AtomicUsize = AtomicUsize::new(0);
    [INIT; WAVE_SIZE]
};
static WAVE2_ADDRS: [AtomicUsize; WAVE_SIZE] = {
    const INIT: AtomicUsize = AtomicUsize::new(0);
    [INIT; WAVE_SIZE]
};
static WAVE1_INDEX: AtomicUsize = AtomicUsize::new(0);
static WAVE2_INDEX: AtomicUsize = AtomicUsize::new(0);

static CURRENT_WAVE: AtomicUsize = AtomicUsize::new(1);

fn main() {
    serial_println!("stack_slowpath_test: starting");

    let mut handles = Vec::with_capacity(WAVE_SIZE);
    for _ in 0..WAVE_SIZE {
        handles.push(spawn(worker).expect("wave1 spawn failed"));
    }
    for h in handles {
        h.join();
    }

    let w1_count = WAVE1_INDEX.load(Ordering::SeqCst);
    serial_println!(
        "stack_slowpath_test: wave1 done, {} addrs recorded",
        w1_count
    );

    CURRENT_WAVE.store(2, Ordering::SeqCst);

    let mut handles = Vec::with_capacity(WAVE_SIZE);
    for _ in 0..WAVE_SIZE {
        handles.push(spawn(worker).expect("wave2 spawn failed"));
    }
    for h in handles {
        h.join();
    }

    let w2_count = WAVE2_INDEX.load(Ordering::SeqCst);

    let mut reused = 0usize;
    for i in 0..w2_count {
        let w2 = WAVE2_ADDRS[i].load(Ordering::SeqCst);
        if w2 == 0 {
            continue;
        }
        for j in 0..w1_count {
            if WAVE1_ADDRS[j].load(Ordering::SeqCst) == w2 {
                reused += 1;
                break;
            }
        }
    }

    serial_println!(
        "stack_slowpath_test: wave1={} wave2={} reused={}",
        w1_count,
        w2_count,
        reused
    );

    if reused >= MIN_REUSED_STACKS {
        serial_println!("STACK_SLOWPATH_PASS: reused={}", reused);
    } else {
        serial_println!(
            "STACK_SLOWPATH_FAIL: expected >={}, got {}",
            MIN_REUSED_STACKS,
            reused
        );
    }
}

/// Both waves call the same function at the same call depth, so `&marker`
/// yields the same address for threads sharing the same underlying stack.
fn worker() {
    let marker = 0usize;
    let addr = (&marker as *const usize) as usize;
    let wave = CURRENT_WAVE.load(Ordering::SeqCst);

    let (addrs, index) = if wave == 1 {
        (&WAVE1_ADDRS, &WAVE1_INDEX)
    } else {
        (&WAVE2_ADDRS, &WAVE2_INDEX)
    };

    let idx = index.fetch_add(1, Ordering::SeqCst);
    if idx < WAVE_SIZE {
        addrs[idx].store(addr, Ordering::SeqCst);
    }
}
