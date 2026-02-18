#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::vec::Vec;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Exercises repeated alloc/free cycles to catch reuse regressions or leaks.
const ROUNDS: usize = 4;
const ALLOCS_PER_ROUND: usize = 2048;

fn main() {
    let layout = Layout::from_size_align(128, 8).expect("valid layout");

    for round in 0..ROUNDS {
        let mut ptrs: Vec<*mut u8> = Vec::with_capacity(ALLOCS_PER_ROUND);

        for i in 0..ALLOCS_PER_ROUND {
            let ptr = unsafe { alloc(layout) };
            if ptr.is_null() {
                serial_println!(
                    "heap_allocation_reuse_stability: alloc failed round {} index {}",
                    round,
                    i
                );
                return;
            }

            unsafe {
                ptr.write_volatile((i & 0xff) as u8);
            }
            ptrs.push(ptr);
        }

        for ptr in ptrs {
            unsafe {
                dealloc(ptr, layout);
            }
        }
    }

    serial_println!(
        "heap_allocation_reuse_stability: ok rounds={} allocs_per_round={}",
        ROUNDS,
        ALLOCS_PER_ROUND
    );
}
