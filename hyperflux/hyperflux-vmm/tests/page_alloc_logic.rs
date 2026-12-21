/// Unit tests for the page allocator logic.
///
/// The `hyperflux-fluxos` crate is `no_std` with `test = false`, so we cannot
/// run its test harness directly. Instead we test the same bitmap/bounds logic
/// here, using the real layout constants from `hyperflux-common`.
///
/// These tests verify:
///   - `total_pages` is derived correctly from `memory_size`
///   - alloc is bounded by `total_pages` (no phantom pages handed out)
///   - free rejects out-of-bounds addresses silently
///   - bitmap words beyond `total_pages` remain zero after init (no phantom marking)
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use hyperflux_common::layout::{MAX_HEAP_PAGES, PAGE_SIZE};
use hyperflux_common::layout::{heap_pool_end_for_net, heap_pool_start};
use hyperflux_common::net::NET_REGION_MIN_SIZE;

// ---------------------------------------------------------------------------
// Minimal host-side reimplementation of PageAllocator for testing.
// Mirrors the production code in hyperflux-fluxos/src/page_pool.rs exactly.
// ---------------------------------------------------------------------------

const MAX_BITMAP_WORDS: usize = MAX_HEAP_PAGES.div_ceil(64);

struct TestPageAllocator {
    bitmap: Vec<AtomicU64>,
    total_pages: AtomicUsize,
    heap_base: AtomicUsize,
}

impl TestPageAllocator {
    fn new() -> Self {
        let mut bitmap = Vec::with_capacity(MAX_BITMAP_WORDS);
        for _ in 0..MAX_BITMAP_WORDS {
            bitmap.push(AtomicU64::new(0));
        }
        Self {
            bitmap,
            total_pages: AtomicUsize::new(0),
            heap_base: AtomicUsize::new(0),
        }
    }

    /// Mirrors the new `init()` — just stores total_pages, no phantom marking.
    fn init(&self, base: usize, heap_end: usize) {
        let pages = (heap_end - base) / PAGE_SIZE;
        self.heap_base.store(base, Ordering::Release);
        self.total_pages.store(pages, Ordering::Release);
    }

    fn heap_base(&self) -> usize {
        self.heap_base.load(Ordering::Acquire)
    }

    fn alloc_page(&self) -> Option<usize> {
        let total_pages = self.total_pages.load(Ordering::Acquire);
        let base = self.heap_base();
        let bitmap_words = total_pages.div_ceil(64);

        for (word_idx, slot) in self.bitmap.iter().enumerate().take(bitmap_words) {
            loop {
                let word = slot.load(Ordering::Acquire);
                if word == !0u64 {
                    break;
                }
                let free_bit = (!word).trailing_zeros() as usize;
                if free_bit >= 64 {
                    break;
                }
                let page_idx = word_idx * 64 + free_bit;
                if page_idx >= total_pages {
                    break;
                }
                let new_word = word | (1u64 << free_bit);
                if slot
                    .compare_exchange(word, new_word, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Some(base + page_idx * PAGE_SIZE);
                }
            }
        }
        None
    }

    fn free_page(&self, addr: usize) {
        let total_pages = self.total_pages.load(Ordering::Acquire);
        let base = self.heap_base();
        let heap_end = base + total_pages * PAGE_SIZE;
        if addr < base || addr >= heap_end {
            return;
        }
        let page_idx = (addr - base) / PAGE_SIZE;
        if page_idx >= total_pages {
            return;
        }
        let word_idx = page_idx / 64;
        let bit_idx = page_idx % 64;
        self.bitmap[word_idx].fetch_and(!(1u64 << bit_idx), Ordering::Release);
    }

    fn bitmap_word(&self, idx: usize) -> u64 {
        self.bitmap[idx].load(Ordering::Relaxed)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn heap_bounds_for(memory_size: u64) -> (usize, usize) {
    let base = heap_pool_start(memory_size);
    let heap_end = heap_pool_end_for_net(memory_size, NET_REGION_MIN_SIZE);
    assert!(heap_end >= base, "test fixture must describe a valid heap");
    (base, heap_end)
}

fn pages_for(memory_size: u64) -> usize {
    let (base, heap_end) = heap_bounds_for(memory_size);
    (heap_end - base) / PAGE_SIZE
}

fn init_for_memory(alloc: &TestPageAllocator, memory_size: u64) -> (usize, usize) {
    let (base, heap_end) = heap_bounds_for(memory_size);
    alloc.init(base, heap_end);
    (base, heap_end)
}

// ---------------------------------------------------------------------------
// Test cases
// ---------------------------------------------------------------------------

#[test]
fn test_init_sets_total_pages_correctly() {
    let memory_size: u64 = 0x2000000; // 32 MB
    let alloc = TestPageAllocator::new();
    init_for_memory(&alloc, memory_size);
    let expected = pages_for(memory_size);
    assert_eq!(
        alloc.total_pages.load(Ordering::Relaxed),
        expected,
        "memory_size={:#x} should yield exactly {} pages \
         (derived from (heap_pool_end - heap_pool_start) / PAGE_SIZE)",
        memory_size,
        expected,
    );
}

#[test]
fn test_alloc_respects_total_pages_bound() {
    let alloc = TestPageAllocator::new();
    let memory_size: u64 = 0x2000000; // 32 MB
    let (base, heap_end) = init_for_memory(&alloc, memory_size);
    let expected_pages = pages_for(memory_size);
    // Runaway guard: a broken allocator should not issue more pages than
    // total_pages. Use a small margin above `expected_pages` so the guard
    // trips quickly instead of allocating into the entire bitmap.
    let runaway_bound = expected_pages + 64;
    let mut count = 0;
    while let Some(addr) = alloc.alloc_page() {
        assert!(
            addr >= base && addr < heap_end,
            "allocated address {:#x} is out of [base={:#x}, heap_end={:#x})",
            addr,
            base,
            heap_end
        );
        count += 1;
        if count > runaway_bound {
            panic!(
                "alloc did not stop at total_pages boundary \
                 (count={} > runaway_bound={}, expected_pages={})",
                count, runaway_bound, expected_pages,
            );
        }
    }
    assert_eq!(
        count, expected_pages,
        "should allocate exactly {} pages before OOM",
        expected_pages,
    );
}

#[test]
fn test_alloc_does_not_return_phantom_pages() {
    let alloc = TestPageAllocator::new();
    let memory_size: u64 = 0x2000000; // 32 MB
    let (base, heap_end) = init_for_memory(&alloc, memory_size);
    let expected_pages = pages_for(memory_size);
    let mut pages = Vec::with_capacity(expected_pages);
    while let Some(addr) = alloc.alloc_page() {
        pages.push(addr);
    }

    assert_eq!(
        pages.len(),
        expected_pages,
        "must allocate exactly {} pages",
        expected_pages,
    );
    for &addr in &pages {
        assert!(
            addr >= base && addr < heap_end,
            "page address {:#x} is outside [base={:#x}, heap_end={:#x})",
            addr,
            base,
            heap_end
        );
    }

    assert!(
        alloc.alloc_page().is_none(),
        "alloc past total_pages (>{}) must return None",
        expected_pages,
    );
}

#[test]
fn test_free_rejects_out_of_bounds() {
    let alloc = TestPageAllocator::new();
    let (_, heap_end) = init_for_memory(&alloc, 0x2000000); // 32 MB

    // Allocate one page so we have a reference bitmap state
    let first = alloc.alloc_page().expect("should allocate first page");

    // Attempt to free an address beyond heap_pool_end — must not panic or corrupt
    alloc.free_page(heap_end);
    alloc.free_page(heap_end + PAGE_SIZE);
    alloc.free_page(usize::MAX);
    alloc.free_page(0); // below heap_base

    let base = alloc.heap_base();
    let page_idx = (first - base) / PAGE_SIZE;
    let word_idx = page_idx / 64;
    let bit_idx = page_idx % 64;
    let word = alloc.bitmap_word(word_idx);
    assert_ne!(
        word & (1u64 << bit_idx),
        0,
        "first page should still be marked allocated after spurious free calls"
    );
}

#[test]
fn test_init_with_different_memory_sizes() {
    struct Case {
        memory_size: u64,
        expected_pages: usize,
    }
    let cases = [
        Case {
            memory_size: 0x2000000,
            expected_pages: pages_for(0x2000000),
        }, // 32 MB
        Case {
            memory_size: 0x4000000,
            expected_pages: pages_for(0x4000000),
        }, // 64 MB
        Case {
            memory_size: 0x10000000,
            expected_pages: pages_for(0x10000000),
        }, // 256 MB
        Case {
            memory_size: 0x40000000,
            expected_pages: pages_for(0x40000000),
        }, // 1 GB
    ];

    for case in &cases {
        let alloc = TestPageAllocator::new();
        init_for_memory(&alloc, case.memory_size);
        assert_eq!(
            alloc.total_pages.load(Ordering::Relaxed),
            case.expected_pages,
            "memory_size={:#x} expected {} pages",
            case.memory_size,
            case.expected_pages
        );
    }
}

#[test]
fn test_alloc_after_init_works() {
    let alloc = TestPageAllocator::new();
    let (base, heap_end) = init_for_memory(&alloc, 0x2000000);
    let addr = alloc.alloc_page().expect("first alloc should succeed");
    assert!(
        addr >= base && addr < heap_end,
        "allocated address {:#x} should be within heap bounds",
        addr
    );
}

#[test]
fn test_alloc_free_alloc_cycle() {
    let alloc = TestPageAllocator::new();
    init_for_memory(&alloc, 0x2000000);

    let first = alloc.alloc_page().expect("first alloc");
    alloc.free_page(first);
    let second = alloc.alloc_page().expect("second alloc after free");

    assert_eq!(
        first, second,
        "after free, alloc should return the same page"
    );
}

#[test]
fn test_bitmap_beyond_total_pages_is_not_marked() {
    let memory_size: u64 = 0x2000000; // 32 MB
    let alloc = TestPageAllocator::new();
    init_for_memory(&alloc, memory_size);

    let total_pages = alloc.total_pages.load(Ordering::Relaxed);
    assert_eq!(
        total_pages,
        pages_for(memory_size),
        "total_pages must match the layout-derived expectation",
    );

    let first_full_beyond_word = total_pages.div_ceil(64);

    for word_idx in first_full_beyond_word..MAX_BITMAP_WORDS {
        let word = alloc.bitmap_word(word_idx);
        assert_eq!(
            word, 0,
            "bitmap word {} (beyond total_pages={}) should be 0 — no phantom marking",
            word_idx, total_pages
        );
    }
}
