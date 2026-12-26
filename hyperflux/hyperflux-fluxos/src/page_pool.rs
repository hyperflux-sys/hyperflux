use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use hyperflux_common::cache::CachePadded;
use hyperflux_common::layout::{MAX_HEAP_PAGES, PAGE_SIZE};

/// Maximum bitmap words needed to cover MAX_HEAP_PAGES (1 GB max).
const MAX_BITMAP_WORDS: usize = MAX_HEAP_PAGES.div_ceil(64);

/// The bounds are read on every allocation and free, and the bitmap is
/// written by every vCPU. The bounds come first and the bitmap starts on its
/// own cache line, so the bounds share a line with neither the bitmap nor a
/// neighbouring static.
#[repr(C)]
pub struct PageAllocator {
    /// Actual number of usable heap pages, set once at boot via `init()`.
    /// Before `init()` is called, this is 0 (no allocations possible).
    total_pages: AtomicUsize,
    /// Runtime heap base address, set once at boot via `init()`.
    heap_base: AtomicUsize,
    /// Bitmap of allocated pages. Bit = 1 means allocated.
    /// Only bits 0..total_pages are valid. Bits beyond total_pages are
    /// undefined (zero-initialized from BSS) and must not be interpreted
    /// as "free" — all scan loops are bounded by total_pages.
    bitmap: CachePadded<[AtomicU64; MAX_BITMAP_WORDS]>,
}

impl PageAllocator {
    pub const fn new() -> Self {
        Self {
            total_pages: AtomicUsize::new(0),
            heap_base: AtomicUsize::new(0),
            bitmap: CachePadded::new([const { AtomicU64::new(0) }; MAX_BITMAP_WORDS]),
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
            self.alloc_contiguous_pages(count, PAGE_SIZE)
        }
    }

    pub fn alloc_pages_aligned(&self, count: usize, align_bytes: usize) -> *mut u8 {
        if count == 0 {
            return core::ptr::null_mut();
        }

        let align_bytes = align_bytes.max(PAGE_SIZE);
        self.alloc_contiguous_pages(count, align_bytes)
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

        self.release_page_range(page_idx, count);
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

    fn alloc_contiguous_pages(&self, count: usize, align_bytes: usize) -> *mut u8 {
        let total_pages = self.total_pages.load(Ordering::Acquire);
        let base = self.heap_base();

        if count > total_pages {
            return core::ptr::null_mut();
        }

        let mut start_page = 0;
        while start_page + count <= total_pages {
            // Skip the occupied prefix of this bitmap word in one step. Large
            // slab refills repeatedly search a mostly occupied heap; walking
            // every page here can hold a caller's connection lock for ms.
            // This is only a search hint: try_claim_page_range still validates
            // and atomically claims every page, rolling back on contention.
            let word = self.bitmap[start_page / 64].load(Ordering::Acquire);
            let occupied = (word >> (start_page % 64)).trailing_ones() as usize;
            if occupied != 0 {
                start_page += occupied;
                continue;
            }

            let page_addr = base + start_page * PAGE_SIZE;
            if align_bytes > PAGE_SIZE && !page_addr.is_multiple_of(align_bytes) {
                start_page += 1;
                continue;
            }

            let mut run = 0;
            while run < count && self.page_is_free(start_page + run) {
                run += 1;
            }

            if run == count {
                if self.try_claim_page_range(start_page, count) {
                    return (base + start_page * PAGE_SIZE) as *mut u8;
                }
                start_page += 1;
            } else {
                start_page += run + 1;
            }
        }

        core::ptr::null_mut()
    }

    #[inline]
    fn page_is_free(&self, page_idx: usize) -> bool {
        let word_idx = page_idx / 64;
        let bit_idx = page_idx % 64;
        (self.bitmap[word_idx].load(Ordering::Acquire) & (1u64 << bit_idx)) == 0
    }

    fn try_claim_page_range(&self, start_page: usize, count: usize) -> bool {
        debug_assert!(count > 0);

        let mut claimed = 0;
        while claimed < count {
            let page_idx = start_page + claimed;
            let word_idx = page_idx / 64;
            let bit_idx = page_idx % 64;
            let run = (count - claimed).min(64 - bit_idx);
            let mask = word_mask(bit_idx, run);

            loop {
                let word = self.bitmap[word_idx].load(Ordering::Acquire);
                if word & mask != 0 {
                    self.release_page_range(start_page, claimed);
                    return false;
                }

                if self.bitmap[word_idx]
                    .compare_exchange(word, word | mask, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    claimed += run;
                    break;
                }
            }
        }

        true
    }

    fn release_page_range(&self, start_page: usize, count: usize) {
        let mut released = 0;
        while released < count {
            let page_idx = start_page + released;
            let word_idx = page_idx / 64;
            let bit_idx = page_idx % 64;
            let run = (count - released).min(64 - bit_idx);
            let mask = word_mask(bit_idx, run);
            self.bitmap[word_idx].fetch_and(!mask, Ordering::Release);
            released += run;
        }
    }
}

#[inline]
fn word_mask(bit_idx: usize, len: usize) -> u64 {
    debug_assert!(len > 0);
    debug_assert!(bit_idx < 64);
    debug_assert!(len <= 64 - bit_idx);

    if len == 64 {
        !0u64
    } else {
        ((1u64 << len) - 1) << bit_idx
    }
}

impl Default for PageAllocator {
    fn default() -> Self {
        Self::new()
    }
}

pub static PAGE_ALLOCATOR: PageAllocator = PageAllocator::new();
