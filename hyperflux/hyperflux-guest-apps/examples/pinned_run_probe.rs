//! A vCPU that runs a pinned thread has to keep its core.
//!
//! One vCPU runs the pinned thread and has nothing queued. The other one has several
//! movable threads that take turns, so its queue is longer. When the host takes a core
//! away, only the movable threads can go on elsewhere.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::sync::Semaphore;
use hyperflux_fluxos::time::Instant;
use hyperflux_fluxos::{hint, serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

const MOVABLE_THREADS: usize = 4;
const BEAT: Duration = Duration::from_millis(100);

fn take_turns() {
    loop {
        for _ in 0..1_000 {
            hint::spin_loop();
        }
        yield_now();
    }
}

fn main() {
    let others_run = Arc::new(AtomicBool::new(false));

    let theirs = others_run.clone();
    spawn_pinned_closure(Box::new(move || {
        // It never gives way, so the next thread has to start on the other vCPU.
        spawn_closure(Box::new(move || {
            for _ in 0..MOVABLE_THREADS {
                spawn_closure(Box::new(take_turns)).expect("spawn a movable thread");
            }
            theirs.store(true, Ordering::Release);
        }))
        .expect("spawn a thread");
        while !others_run.load(Ordering::Acquire) {
            hint::spin_loop();
        }
        loop {
            serial_println!("pinned_run_probe: beat");
            let start = Instant::now();
            while start.elapsed() < BEAT {
                hint::spin_loop();
            }
        }
    }))
    .expect("spawn a pinned thread");

    Semaphore::new(0).acquire();
}
