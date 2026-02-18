#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::boxed::Box;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main, vcpus = 4);

// Stresses concurrent alloc/free traffic across multiple vCPUs.
const WORKERS: usize = 32;
const ITERS: usize = 256;

static FAILED: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);

fn main() {
    let mut handles = alloc::vec::Vec::with_capacity(WORKERS);

    for worker_id in 0..WORKERS {
        let handle = spawn_closure(Box::new(move || {
            for i in 0..ITERS {
                let size = 32 + ((worker_id + i) & 0x0f) * 32;
                let Ok(layout) = Layout::from_size_align(size, 8) else {
                    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
                    return;
                };

                let ptr = unsafe { alloc(layout) };
                if ptr.is_null() {
                    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
                    return;
                }

                unsafe {
                    ptr.write_volatile(((worker_id + i) & 0xff) as u8);
                    dealloc(ptr, layout);
                }

                if (i & 0x07) == 0 {
                    yield_now();
                }
            }
        }))
        .expect("failed to spawn closure");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }

    if FAILED.load(core::sync::atomic::Ordering::SeqCst) {
        serial_println!("heap_multivcpu_allocation_stress: failed");
    } else {
        serial_println!(
            "heap_multivcpu_allocation_stress: ok workers={} iters={}",
            WORKERS,
            ITERS
        );
    }
}
