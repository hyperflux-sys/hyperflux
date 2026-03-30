#![no_std]
#![no_main]

extern crate alloc;

use hyperflux_common::layout::{HEAP_POOL_START, PAGE_SIZE};
use hyperflux_fluxos::page_alloc::PAGE_ALLOCATOR;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Requests more pages than the entire heap can provide to validate page-level OOM signaling.
fn main() {
    let total_pages = (PAGE_ALLOCATOR.heap_pool_end() - HEAP_POOL_START) / PAGE_SIZE;
    let ptr = PAGE_ALLOCATOR.alloc_pages(total_pages + 1);

    if ptr.is_null() {
        serial_println!("heap_large_page_allocation_oom_signal: oom_at=0");
    } else {
        serial_println!("heap_large_page_allocation_oom_signal: unexpected_non_null");
    }
}
