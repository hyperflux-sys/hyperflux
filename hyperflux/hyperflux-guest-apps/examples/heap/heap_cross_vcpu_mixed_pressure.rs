#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::boxed::Box;
use alloc::vec::Vec;
use hyperflux_fluxos::fluxos::experimental::heap::PAGE_ALLOCATOR;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

// Mixes slab-sized allocations, page-class heap allocations, and direct
// single/multi-page allocations concurrently across vCPUs. Live regions are
// kept across yields and verified before release to catch overlapping page
// ownership, not just immediate allocation failure.
const WORKERS: usize = 32;
const ITERS: usize = 384;
const LIVE_SLOTS: usize = 16;
const VERIFY_STRIDE: usize = 64;

const KIND_EMPTY: u8 = 0;
const KIND_LAYOUT: u8 = 1;
const KIND_PAGES: u8 = 2;

#[derive(Clone, Copy)]
struct LiveSlot {
    kind: u8,
    ptr: *mut u8,
    len: usize,
    size: usize,
    align: usize,
    pages: usize,
    pattern: u8,
}

impl LiveSlot {
    const fn empty() -> Self {
        Self {
            kind: KIND_EMPTY,
            ptr: core::ptr::null_mut(),
            len: 0,
            size: 0,
            align: 0,
            pages: 0,
            pattern: 0,
        }
    }
}

static FAILED: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);

fn fill_region(ptr: *mut u8, len: usize, pattern: u8) {
    unsafe {
        core::ptr::write_bytes(ptr, pattern, len);
    }
}

fn verify_region(ptr: *mut u8, len: usize, pattern: u8) -> bool {
    if ptr.is_null() {
        return false;
    }

    let mut offset = 0usize;
    while offset < len {
        let value = unsafe { ptr.add(offset).read_volatile() };
        if value != pattern {
            return false;
        }
        offset += VERIFY_STRIDE;
    }

    let last = unsafe { ptr.add(len - 1).read_volatile() };
    last == pattern
}

fn release_slot(slot: &mut LiveSlot) -> bool {
    if slot.kind == KIND_EMPTY {
        return true;
    }

    if !verify_region(slot.ptr, slot.len, slot.pattern) {
        return false;
    }

    unsafe {
        match slot.kind {
            KIND_LAYOUT => {
                let Ok(layout) = Layout::from_size_align(slot.size, slot.align) else {
                    return false;
                };
                dealloc(slot.ptr, layout);
            }
            KIND_PAGES => PAGE_ALLOCATOR.free_pages(slot.ptr, slot.pages),
            _ => return false,
        }
    }

    *slot = LiveSlot::empty();
    true
}

fn allocate_layout_slot(worker_id: usize, i: usize, pattern: u8) -> Option<LiveSlot> {
    const LAYOUTS: &[(usize, usize)] = &[
        (64, 8),
        (128, 16),
        (257, 64),
        (2048, 128),
        (4097, 8),
        (64, 4096),
    ];

    let (size, align) = LAYOUTS[(worker_id + i) % LAYOUTS.len()];
    let layout = Layout::from_size_align(size, align).ok()?;
    let ptr = unsafe { alloc(layout) };
    if ptr.is_null() {
        return None;
    }

    fill_region(ptr, size, pattern);
    Some(LiveSlot {
        kind: KIND_LAYOUT,
        ptr,
        len: size,
        size,
        align,
        pages: 0,
        pattern,
    })
}

fn allocate_page_slot(worker_id: usize, i: usize, pattern: u8) -> Option<LiveSlot> {
    let pages = if ((worker_id + i) & 0x03) == 0 { 2 } else { 1 };
    let ptr = PAGE_ALLOCATOR.alloc_pages(pages);
    if ptr.is_null() {
        return None;
    }

    let len = pages * 4096;
    fill_region(ptr, len, pattern);
    Some(LiveSlot {
        kind: KIND_PAGES,
        ptr,
        len,
        size: 0,
        align: 0,
        pages,
        pattern,
    })
}

fn mark_failed(reason: &str, worker_id: usize, i: usize) {
    serial_println!(
        "heap_cross_vcpu_mixed_pressure: failed {} worker={} iter={}",
        reason,
        worker_id,
        i
    );
    FAILED.store(true, core::sync::atomic::Ordering::SeqCst);
}

fn main() {
    let mut handles = Vec::with_capacity(WORKERS);

    for worker_id in 0..WORKERS {
        let handle = spawn_closure(Box::new(move || {
            let mut live = [LiveSlot::empty(); LIVE_SLOTS];

            for i in 0..ITERS {
                let slot_idx = i % LIVE_SLOTS;
                if !release_slot(&mut live[slot_idx]) {
                    mark_failed("verify-before-reuse", worker_id, i);
                    return;
                }

                let pattern =
                    0x40u8 ^ ((worker_id as u8).wrapping_mul(17)) ^ ((i as u8).wrapping_mul(31));

                let slot = if (i & 1) == 0 {
                    allocate_layout_slot(worker_id, i, pattern)
                } else {
                    allocate_page_slot(worker_id, i, pattern)
                };

                let Some(slot) = slot else {
                    mark_failed("alloc", worker_id, i);
                    return;
                };
                live[slot_idx] = slot;

                if (i & 0x03) == 0 {
                    for active in &live {
                        if active.kind != KIND_EMPTY
                            && !verify_region(active.ptr, active.len, active.pattern)
                        {
                            mark_failed("live-overlap", worker_id, i);
                            return;
                        }
                    }
                    yield_now();
                }
            }

            for mut slot in live {
                if !release_slot(&mut slot) {
                    mark_failed("final-verify", worker_id, ITERS);
                    return;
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
