use core::sync::atomic::{AtomicU64, Ordering};

use crate::thread::SpinLock;
use hyperflux_common::layout::{HEAP_POOL_END, HEAP_POOL_START, PAGE_SIZE};

const TOTAL_PAGES: usize = (HEAP_POOL_END - HEAP_POOL_START) / PAGE_SIZE;
const BITMAP_WORDS: usize = (TOTAL_PAGES + 63) / 64;

pub struct PageAllocator {
    bitmap: [AtomicU64; BITMAP_WORDS],
    multi_page_lock: SpinLock<()>,
}

impl PageAllocator {
    pub const fn new() -> Self {
        Self {
            bitmap: [const { AtomicU64::new(0) }; BITMAP_WORDS],
            multi_page_lock: SpinLock::new(()),
        }
    }

    pub fn alloc_pages(&self, count: usize) -> *mut u8 {
        if count == 0 {
            return core::ptr::null_mut();
        }
        if count == 1 {
            self.alloc_single_page()
        } else {
            self.alloc_contiguous_pages(count)
        }
    }

    pub fn free_pages(&self, addr: *mut u8, count: usize) {
        if count == 0 {
            return;
        }

        let addr_val = addr as usize;
        if addr_val < HEAP_POOL_START || addr_val >= HEAP_POOL_END {
            return;
        }

        let page_idx = (addr_val - HEAP_POOL_START) / PAGE_SIZE;
        if page_idx >= TOTAL_PAGES || page_idx.saturating_add(count) > TOTAL_PAGES {
            return;
        }

        for i in page_idx..page_idx + count {
            let word_idx = i / 64;
            let bit_idx = i % 64;
            self.bitmap[word_idx].fetch_and(!(1u64 << bit_idx), Ordering::Release);
        }
    }

    fn alloc_single_page(&self) -> *mut u8 {
        for word_idx in 0..BITMAP_WORDS {
            loop {
                let word = self.bitmap[word_idx].load(Ordering::Acquire);
                if word == !0u64 {
                    break; // All bits set — skip to next word
                }

                let free_bit = (!word).trailing_zeros() as usize;
                if free_bit >= 64 {
                    break; // No free bit found — skip to next word
                }

                let page_idx = word_idx * 64 + free_bit;
                if page_idx >= TOTAL_PAGES {
                    // This bit (and all higher bits in this word) map to pages
                    // beyond the heap pool. No point retrying this word.
                    break;
                }

                let new_word = word | (1u64 << free_bit);
                if self.bitmap[word_idx]
                    .compare_exchange(word, new_word, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return (HEAP_POOL_START + page_idx * PAGE_SIZE) as *mut u8;
                }

                // CAS failed (contention) — retry this word
            }
        }

        core::ptr::null_mut()
    }

    fn alloc_contiguous_pages(&self, count: usize) -> *mut u8 {
        let _guard = self.multi_page_lock.lock();
        let mut consecutive = 0;
        let mut start_page = 0;

        for page_idx in 0..TOTAL_PAGES {
            let word_idx = page_idx / 64;
            let bit_idx = page_idx % 64;
            let is_free = (self.bitmap[word_idx].load(Ordering::Acquire) & (1u64 << bit_idx)) == 0;

            if is_free {
                if consecutive == 0 {
                    start_page = page_idx;
                }
                consecutive += 1;

                if consecutive == count {
                    for i in start_page..start_page + count {
                        let w = i / 64;
                        let b = i % 64;
                        self.bitmap[w].fetch_or(1u64 << b, Ordering::Release);
                    }
                    return (HEAP_POOL_START + start_page * PAGE_SIZE) as *mut u8;
                }
            } else {
                consecutive = 0;
            }
        }

        core::ptr::null_mut()
    }
}

pub static PAGE_ALLOCATOR: PageAllocator = PageAllocator::new();
