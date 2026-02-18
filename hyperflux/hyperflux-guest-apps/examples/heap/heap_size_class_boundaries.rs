#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Verifies allocation/deallocation succeeds at slab class boundaries and neighbors.
const SIZES: &[usize] = &[
    15, 16, 17,
    31, 32, 33,
    63, 64, 65,
    127, 128, 129,
    255, 256, 257,
    511, 512, 513,
    1023, 1024, 1025,
    2047, 2048, 2049,
    4095, 4096, 4097,
    8191, 8192, 8193,
    16383, 16384, 16385,
    32767, 32768, 32769,
    65535, 65536, 65537,
    131071, 131072, 131073,
    262143, 262144, 262145,
];

fn main() {
    // Each size must round to a valid allocator class or page fallback without failure.
    let mut checked = 0usize;

    for &size in SIZES {
        let layout = Layout::from_size_align(size, 8).expect("valid layout");
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            serial_println!("heap_size_class_boundaries: alloc failed at size {}", size);
            return;
        }

        unsafe {
            ptr.write_volatile(0xA5);
            dealloc(ptr, layout);
        }

        checked += 1;
    }

    serial_println!("heap_size_class_boundaries: ok {}", checked);
}
