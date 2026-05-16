use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::sync::SpinLock;
use hyperflux_common::layout::{MAX_HEAP_PAGES, PAGE_SIZE};

/// Maximum bitmap words needed to cover MAX_HEAP_PAGES (1 GB max).
const MAX_BITMAP_WORDS: usize = MAX_HEAP_PAGES.div_ceil(64);

pub struct PageAllocator {
    /// Bitmap of allocated pages. Bit = 1 means allocated.
    /// Only bits 0..total_pages are valid. Bits beyond total_pages are
    /// undefined (zero-initialized from BSS) and must not be interpreted
    /// as "free" — all scan loops are bounded by total_pages.
    bitmap: [AtomicU64; MAX_BITMAP_WORDS],
    /// Actual number of usable heap pages, set once at boot via `init()`.
    /// Before `init()` is called, this is 0 (no allocations possible).
    total_pages: AtomicUsize,
    multi_page_lock: SpinLock<()>,
    /// Runtime heap base address, set once at boot via `init()`.
    heap_base: AtomicUsize,
}

impl PageAllocator {
    pub const fn new() -> Self {
        Self {
            bitmap: [const { AtomicU64::new(0) }; MAX_BITMAP_WORDS],
            total_pages: AtomicUsize::new(0),
            multi_page_lock: SpinLock::new(()),
            heap_base: AtomicUsize::new(0),
        }
    }

    /// Initialize the page allocator with the runtime heap base and VM memory size.
    /// Must be called exactly once at boot, before any allocations.
    ///
    /// `heap_start` is the runtime heap base address sourced from
    /// `BootInfo.stack_pd_boundary` (falls back to the compile-time
    /// `stack_pd_boundary(memory_size)` when the field is zero).
    /// `heap_end` is the first byte reserved for non-heap runtime regions.
    ///
    /// No phantom page marking is needed — all alloc/free paths are bounded
    /// by `total_pages`, so bits beyond that index are never read or written.
    pub fn init(&self, heap_start: usize, heap_end: usize) {
        let base = heap_start;
        let pages = (heap_end - base) / PAGE_SIZE;
        self.heap_base.store(base, Ordering::Release);
        self.total_pages.store(pages, Ordering::Release);
    }

    #[inline]
    pub fn heap_base(&self) -> usize {
        self.heap_base.load(Ordering::Acquire)
    }

    #[inline]
    pub fn heap_pool_end(&self) -> usize {
        self.heap_base() + self.total_pages.load(Ordering::Acquire) * PAGE_SIZE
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

        let total_pages = self.total_pages.load(Ordering::Acquire);
        let base = self.heap_base();
        let heap_end = base + total_pages * PAGE_SIZE;
        let addr_val = addr as usize;
        if addr_val < base || addr_val >= heap_end {
            return;
        }

        let page_idx = (addr_val - base) / PAGE_SIZE;
        if page_idx >= total_pages || page_idx.saturating_add(count) > total_pages {
            return;
        }

        for i in page_idx..page_idx + count {
            let word_idx = i / 64;
            let bit_idx = i % 64;
            self.bitmap[word_idx].fetch_and(!(1u64 << bit_idx), Ordering::Release);
        }
    }

    fn alloc_single_page(&self) -> *mut u8 {
        let total_pages = self.total_pages.load(Ordering::Acquire);
        let bitmap_words = total_pages.div_ceil(64);

        for word_idx in 0..bitmap_words {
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
                if page_idx >= total_pages {
                    // This bit (and all higher bits in this word) map to pages
                    // beyond the heap pool. No point retrying this word.
                    break;
                }

                let new_word = word | (1u64 << free_bit);
                if self.bitmap[word_idx]
                    .compare_exchange(word, new_word, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return (self.heap_base() + page_idx * PAGE_SIZE) as *mut u8;
                }

                // CAS failed (contention) — retry this word
            }
        }

        core::ptr::null_mut()
    }

    fn alloc_contiguous_pages(&self, count: usize) -> *mut u8 {
        let _guard = self.multi_page_lock.lock();
        let total_pages = self.total_pages.load(Ordering::Acquire);
        let mut consecutive = 0;
        let mut start_page = 0;

        for page_idx in 0..total_pages {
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
                    return (self.heap_base() + start_page * PAGE_SIZE) as *mut u8;
                }
            } else {
                consecutive = 0;
            }
        }

        core::ptr::null_mut()
    }
}

impl Default for PageAllocator {
    fn default() -> Self {
        Self::new()
    }
}

pub static PAGE_ALLOCATOR: PageAllocator = PageAllocator::new();
