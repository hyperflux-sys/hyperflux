#![no_std]
#![no_main]

extern crate alloc;

use hyperflux_common::layout::{HEAP_POOL_START, PAGE_SIZE};
use hyperflux_fluxos::page_alloc::PAGE_ALLOCATOR;
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::slab::slab_alloc;

hyperflux_fluxos::entry!(main);

// Exhausts heap pages first, then verifies a small slab request reports OOM.
fn main() {
    let mut pages_taken = 0usize;
    let total_pages = (PAGE_ALLOCATOR.heap_pool_end() - HEAP_POOL_START) / PAGE_SIZE;
    while pages_taken < total_pages {
        if PAGE_ALLOCATOR.alloc_pages(1).is_null() {
            break;
        }
        pages_taken += 1;
    }

    if slab_alloc(64).is_null() {
        serial_println!("heap_small_allocation_oom_signal: oom_at={}", pages_taken);
    } else {
        serial_println!("heap_small_allocation_oom_signal: unexpected_non_null");
    }
}
