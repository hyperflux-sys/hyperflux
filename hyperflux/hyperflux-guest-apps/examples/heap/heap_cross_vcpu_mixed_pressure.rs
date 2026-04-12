#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::boxed::Box;
use hyperflux_fluxos::fluxos::experimental::heap::PAGE_ALLOCATOR;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

// Mixes slab-sized and page-sized allocations concurrently across vCPUs.
const WORKERS: usize = 24;
const ITERS: usize = 192;

static FAILED: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);

fn main() {
    let mut handles = alloc::vec::Vec::with_capacity(WORKERS);

    for worker_id in 0..WORKERS {
        let handle = spawn_closure(Box::new(move || {
            for i in 0..ITERS {
                let size = if (i & 1) == 0 { 256 } else { 4096 };
                let align = if size >= 4096 { 4096 } else { 16 };
                let Ok(layout) = Layout::from_size_align(size, align) else {
                    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
                    return;
                };

                let small = unsafe { alloc(layout) };
                if small.is_null() {
                    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
                    return;
                }

                let pages = if ((worker_id + i) & 1) == 0 { 1 } else { 2 };
                let page_ptr = PAGE_ALLOCATOR.alloc_pages(pages);
                if page_ptr.is_null() {
                    unsafe { dealloc(small, layout) };
                    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
                    return;
                }

                unsafe {
                    small.write_volatile((worker_id & 0xff) as u8);
                    page_ptr.write_volatile((i & 0xff) as u8);
                    PAGE_ALLOCATOR.free_pages(page_ptr, pages);
                    dealloc(small, layout);
                }

                if (i & 0x03) == 0 {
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
        serial_println!("heap_cross_vcpu_mixed_pressure: failed");
    } else {
        serial_println!(
            "heap_cross_vcpu_mixed_pressure: ok workers={} iters={}",
            WORKERS,
            ITERS
        );
    }
}
