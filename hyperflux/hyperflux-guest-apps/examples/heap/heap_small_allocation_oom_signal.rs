#![no_std]
#![no_main]

extern crate alloc;

use hyperflux_common::layout::PAGE_SIZE;
use hyperflux_fluxos::fluxos::experimental::heap::PAGE_ALLOCATOR;
use hyperflux_fluxos::fluxos::experimental::heap::slab_alloc;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

fn main() {
    let mut pages_taken = 0usize;
    let total_pages = (PAGE_ALLOCATOR.heap_pool_end() - PAGE_ALLOCATOR.heap_base()) / PAGE_SIZE;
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
