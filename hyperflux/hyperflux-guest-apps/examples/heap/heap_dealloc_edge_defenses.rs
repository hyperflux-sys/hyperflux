#![no_std]
#![no_main]

use core::alloc::{GlobalAlloc, Layout};
use hyperflux_fluxos::fluxos::experimental::heap::HEAP_ALLOCATOR;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Exercises dealloc guards for null pointers and zero-sized layouts.
fn main() {
    let nonzero_layout = Layout::from_size_align(64, 8).expect("valid layout");
    let zero_layout = Layout::from_size_align(0, 8).expect("valid zero layout");

    unsafe {
        GlobalAlloc::dealloc(&HEAP_ALLOCATOR, core::ptr::null_mut(), nonzero_layout);
        GlobalAlloc::dealloc(&HEAP_ALLOCATOR, 8usize as *mut u8, zero_layout);
    }

    serial_println!("heap_dealloc_edge_defenses: ok");
}
