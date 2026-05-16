#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const WORKERS: usize = 64;
const ITERS: usize = 2048;
const LIVE_SET: usize = 24;
const SIZES: [usize; 5] = [32, 64, 128, 256, 512];

static FAILED: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy)]
struct LiveAlloc {
    ptr: *mut u8,
    layout: Layout,
    pattern: u64,
    words: usize,
}

fn pattern_for(worker_id: usize, iter: usize, slot: usize) -> u64 {
    0x9e37_79b9_7f4a_7c15u64 ^ ((worker_id as u64) << 48) ^ ((iter as u64) << 16) ^ slot as u64
}

unsafe fn fill_words(ptr: *mut u8, words: usize, pattern: u64) {
    let words_ptr = ptr.cast::<u64>();
    for idx in 0..words {
        let value = pattern ^ (idx as u64).wrapping_mul(0xd6e8_feb8_6659_fd93);
        unsafe { words_ptr.add(idx).write_volatile(value) };
    }
}

unsafe fn verify_words(ptr: *mut u8, words: usize, pattern: u64) -> bool {
    let words_ptr = ptr.cast::<u64>();
    for idx in 0..words {
        let expected = pattern ^ (idx as u64).wrapping_mul(0xd6e8_feb8_6659_fd93);
        let observed = unsafe { words_ptr.add(idx).read_volatile() };
        if observed != expected {
            return false;
        }
    }
    true
}

fn make_live(worker_id: usize, iter: usize, slot: usize) -> Option<LiveAlloc> {
    let size = SIZES[(worker_id + iter + slot) % SIZES.len()];
    let layout = Layout::from_size_align(size, 8).ok()?;
    let ptr = unsafe { alloc(layout) };
    if ptr.is_null() {
        return None;
    }

    let pattern = pattern_for(worker_id, iter, slot);
    let words = size / core::mem::size_of::<u64>();
    unsafe { fill_words(ptr, words, pattern) };
    Some(LiveAlloc {
        ptr,
        layout,
        pattern,
        words,
    })
}

fn free_live(item: LiveAlloc) {
    unsafe { dealloc(item.ptr, item.layout) };
}

fn worker(worker_id: usize) {
    let mut live = Vec::with_capacity(LIVE_SET);

    for iter in 0..ITERS {
        while live.len() < LIVE_SET {
            let slot = live.len();
            let Some(item) = make_live(worker_id, iter, slot) else {
                FAILED.store(true, Ordering::SeqCst);
                return;
            };
            live.push(item);
        }

        yield_now();

        for item in live.iter().copied() {
            if !unsafe { verify_words(item.ptr, item.words, item.pattern) } {
                FAILED.store(true, Ordering::SeqCst);
                return;
            }
        }

        let idx = (iter.wrapping_mul(13) + worker_id.wrapping_mul(7)) % live.len();
        let item = live.swap_remove(idx);
        free_live(item);

        if (iter & 0x03) == 0 {
            yield_now();
        }
    }

    for item in live {
        free_live(item);
    }
}

fn main() {
    let mut handles = Vec::with_capacity(WORKERS);

    for worker_id in 0..WORKERS {
        let handle = spawn_closure(Box::new(move || worker(worker_id)))
            .expect("failed to spawn heap integrity worker");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }

    if FAILED.load(Ordering::SeqCst) {
        serial_println!("heap_slab_live_reuse_integrity: failed");
    } else {
        serial_println!(
            "heap_slab_live_reuse_integrity: ok workers={} iters={} live_set={}",
            WORKERS,
            ITERS,
            LIVE_SET
        );
    }
}
