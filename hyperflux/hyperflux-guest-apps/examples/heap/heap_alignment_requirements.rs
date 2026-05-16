#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Confirms returned pointers satisfy requested alignments across both split-page
// and multi-page slab classes.
const ALIGNS: &[usize] = &[
    8, 16, 64, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536, 262144,
];
const SIZES: &[usize] = &[1, 64, 257, 4097];
const ATTEMPTS_PER_LAYOUT: usize = 8;

fn main() {
    let mut checks = 0usize;

    for &align in ALIGNS {
        for &base_size in SIZES {
            let size = core::cmp::max(base_size, core::mem::size_of::<usize>());
            let layout = Layout::from_size_align(size, align).expect("valid layout");

            for _ in 0..ATTEMPTS_PER_LAYOUT {
                let ptr = unsafe { alloc(layout) };
                if ptr.is_null() {
                    serial_println!(
                        "heap_alignment_requirements: alloc failed size={} align={}",
                        size,
                        align
                    );
                    return;
                }

                if (ptr as usize) & (align - 1) != 0 {
                    serial_println!(
                        "heap_alignment_requirements: misaligned ptr={} align={}",
                        ptr as usize,
                        align
                    );
                    return;
                }

                unsafe {
                    ptr.write_volatile(0x5A);
                    dealloc(ptr, layout);
                }
                checks += 1;
            }
        }
    }

    serial_println!("heap_alignment_requirements: ok {}", checks);
}
