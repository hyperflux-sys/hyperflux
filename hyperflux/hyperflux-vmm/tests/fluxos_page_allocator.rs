//! Exercise the actual FluxOS allocator without dereferencing guest addresses.
#[allow(dead_code)]
#[path = "../../hyperflux-fluxos/src/page_pool.rs"]
mod page_pool;

use hyperflux_common::PAGE_SIZE;
use page_pool::PageAllocator;

fn allocator(pages: usize) -> PageAllocator {
    let allocator = PageAllocator::new();
    allocator.init(0x1000_0000, 0x1000_0000 + pages * PAGE_SIZE);
    allocator
}

#[test]
fn occupied_prefix_and_aligned_hole_reuse() {
    let allocator = allocator(32768);
    let base = allocator.heap_base();
    assert_eq!(allocator.alloc_pages(16384) as usize, base);
    let first = allocator.alloc_pages_aligned(2, 8192);
    assert_eq!(first as usize, base + 16384 * PAGE_SIZE);
    assert_eq!(
        allocator.alloc_pages_aligned(2, 8192) as usize,
        first as usize + 8192
    );
    allocator.free_pages(first, 2);
    assert_eq!(allocator.alloc_pages_aligned(2, 8192), first);
}

#[test]
fn search_crosses_bitmap_words_and_rejects_phantom_tail_pages() {
    let allocator = allocator(130);
    let base = allocator.heap_base();
    assert_eq!(allocator.alloc_pages(63) as usize, base);
    assert_eq!(allocator.alloc_pages(65) as usize, base + 63 * PAGE_SIZE);
    assert_eq!(
        allocator.alloc_pages_aligned(2, 8192) as usize,
        base + 128 * PAGE_SIZE
    );
    assert!(allocator.alloc_pages(1).is_null());
    assert!(allocator.alloc_pages_aligned(2, 8192).is_null());
    allocator.free_pages((base + 62 * PAGE_SIZE) as *mut u8, 4);
    assert_eq!(allocator.alloc_pages(4) as usize, base + 62 * PAGE_SIZE);
    assert!(allocator.alloc_pages(1).is_null());
}

#[test]
fn fragmented_first_fit_matches_page_reference() {
    let allocator = allocator(193);
    let base = allocator.heap_base();
    let mut occupied = [false; 193];
    let mut live = Vec::new();
    let mut rng = 71u64;
    for step in 0..4000 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        if step % 3 == 0 && !live.is_empty() {
            let (start, count) = live.swap_remove(rng as usize % live.len());
            allocator.free_pages((base + start * PAGE_SIZE) as *mut u8, count);
            occupied[start..start + count].fill(false);
        } else {
            let count = 1 + (rng as usize % 17);
            let alignment = PAGE_SIZE << ((rng >> 32) % 4);
            let expected = (0..=occupied.len() - count).find(|&start| {
                (base + start * PAGE_SIZE).is_multiple_of(alignment)
                    && !occupied[start..start + count].iter().any(|&used| used)
            });
            let actual = allocator.alloc_pages_aligned(count, alignment) as usize;
            assert_eq!(actual, expected.map_or(0, |start| base + start * PAGE_SIZE));
            if let Some(start) = expected {
                occupied[start..start + count].fill(true);
                live.push((start, count));
            }
        }
    }
}

#[test]
fn concurrent_claims_remain_exclusive_and_reclaimable() {
    let allocator = allocator(8192);
    let ranges = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|worker| {
                let allocator = &allocator;
                scope.spawn(move || {
                    let count = 1 + worker % 4;
                    (0..128)
                        .map(|_| {
                            let address = allocator.alloc_pages_aligned(count, PAGE_SIZE) as usize;
                            assert_ne!(address, 0);
                            (address, count)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut sorted = ranges.clone();
    sorted.sort_unstable();
    for pair in sorted.windows(2) {
        assert!(pair[0].0 + pair[0].1 * PAGE_SIZE <= pair[1].0);
    }
    for (address, count) in ranges {
        allocator.free_pages(address as *mut u8, count);
    }
    assert_eq!(allocator.alloc_pages(8192) as usize, allocator.heap_base());
    assert!(allocator.alloc_pages(1).is_null());
}
