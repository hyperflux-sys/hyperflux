//! vCPUs must be able to start after the guest has used up its memory.
//!
//! The host gives this guest more cores only once it prints "used up". The
//! argument says what to use up: `stacks` spawns threads until no stack is
//! left, and `heap` takes every page of the heap.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, Ordering};

use hyperflux_fluxos::fluxos::experimental::{current_vcpu_id, heap::PAGE_ALLOCATOR};
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

/// One bit for each vCPU that has run a thread.
static VCPUS_SEEN: AtomicU64 = AtomicU64::new(0);

fn run_until_every_vcpu_is_seen() {
    let vcpus = runtime::configured_vcpus();
    while VCPUS_SEEN.load(Ordering::Acquire).count_ones() < vcpus as u32 {
        VCPUS_SEEN.fetch_or(1 << current_vcpu_id(), Ordering::AcqRel);
        yield_now();
    }
}

fn main() {
    // A vCPU that starts takes queued threads, so leave some for each.
    let mut threads: Vec<_> = (0..4 * runtime::configured_vcpus())
        .map(|_| spawn(run_until_every_vcpu_is_seen).expect("spawn"))
        .collect();

    let mut pages = 0;
    match runtime::args().next() {
        Some("stacks") => {
            while let Ok(thread) = spawn(run_until_every_vcpu_is_seen) {
                threads.push(thread);
            }
        }
        Some("heap") => {
            while !PAGE_ALLOCATOR.alloc_pages(1).is_null() {
                pages += 1;
            }
        }
        other => panic!("unknown argument {other:?}"),
    }
    serial_println!(
        "late_vcpu_start_probe: used up, threads={} pages={}",
        threads.len(),
        pages
    );

    for thread in threads {
        thread.join();
    }
    serial_println!("late_vcpu_start_probe: ok");
}
