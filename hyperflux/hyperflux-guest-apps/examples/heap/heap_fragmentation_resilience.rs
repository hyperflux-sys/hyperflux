#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

// Runs a deterministic mixed-size allocation churn to expose fragmentation regressions.
const SLOTS: usize = 256;
const STEPS: usize = 6000;
const SIZES: &[usize] = &[24, 48, 80, 160, 320, 640, 1280, 4096, 8192, 32768];

fn next(seed: &mut u64) -> u64 {
    let mut x = *seed;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *seed = x;
    x
}

fn main() {
    let mut ptrs = [0usize; SLOTS];
    let mut sizes = [0usize; SLOTS];
    let mut aligns = [0usize; SLOTS];
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;

    for _ in 0..STEPS {
        let idx = (next(&mut seed) as usize) % SLOTS;
        if ptrs[idx] == 0 || (next(&mut seed) & 1) == 0 {
            if ptrs[idx] != 0 {
                let layout =
                    Layout::from_size_align(sizes[idx], aligns[idx]).expect("valid layout");
                unsafe {
                    dealloc(ptrs[idx] as *mut u8, layout);
                }
                ptrs[idx] = 0;
            }

            let size = SIZES[(next(&mut seed) as usize) % SIZES.len()];
            let align = if size >= 4096 { 4096 } else { 16 };
            let layout = Layout::from_size_align(size, align).expect("valid layout");
            let ptr = unsafe { alloc(layout) };
            if ptr.is_null() {
                serial_println!("heap_fragmentation_resilience: alloc_failed");
                return;
            }

            unsafe {
                ptr.write_volatile((size & 0xff) as u8);
            }

            ptrs[idx] = ptr as usize;
            sizes[idx] = size;
            aligns[idx] = align;
        } else {
            let layout = Layout::from_size_align(sizes[idx], aligns[idx]).expect("valid layout");
            unsafe {
                dealloc(ptrs[idx] as *mut u8, layout);
            }
            ptrs[idx] = 0;
        }
    }

    for idx in 0..SLOTS {
        if ptrs[idx] != 0 {
            let layout = Layout::from_size_align(sizes[idx], aligns[idx]).expect("valid layout");
            unsafe {
                dealloc(ptrs[idx] as *mut u8, layout);
            }
        }
    }

    serial_println!("heap_fragmentation_resilience: ok steps={}", STEPS);
}
