use core::alloc::{GlobalAlloc, Layout};

use crate::page_pool::PAGE_ALLOCATOR;
#[cfg(feature = "alloc-slab")]
use crate::percpu::{current_percpu_ptr_checked, preempt_disable, preempt_enable};
#[cfg(feature = "alloc-slab")]
use crate::slab::size_to_class;
#[cfg(feature = "alloc-slab")]
use crate::slab::{
    NUM_SIZE_CLASSES, SIZE_CLASSES, slab_alloc, slab_alloc_batch, slab_free, slab_free_batch,
};
#[cfg(feature = "alloc-slab")]
use crate::tcache::{
    Tcache, TcacheOps, TcacheShared, tcache_alloc_preempt_disabled, tcache_free_preempt_disabled,
};
use hyperflux_common::PAGE_SIZE;

#[cfg(feature = "alloc-slab")]
#[inline]
fn slab_layout_size(layout: Layout) -> usize {
    layout.size().max(layout.align())
}

#[cfg(feature = "alloc-slab")]
#[derive(Clone, Copy)]
pub struct HeapSlabBackend {
    size: usize,
}

#[cfg(feature = "alloc-slab")]
impl TcacheOps for HeapSlabBackend {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        slab_alloc_batch(self.size, &mut items[..count])
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        slab_free_batch(self.size, &items[..count]);
    }
}

#[cfg(feature = "alloc-slab")]
const fn build_heap_backends() -> [HeapSlabBackend; NUM_SIZE_CLASSES] {
    let mut backends = [HeapSlabBackend { size: 0 }; NUM_SIZE_CLASSES];
    let mut idx = 0;

    while idx < NUM_SIZE_CLASSES {
        backends[idx] = HeapSlabBackend {
            size: SIZE_CLASSES[idx],
        };
        idx += 1;
    }

    backends
}

#[cfg(feature = "alloc-slab")]
static HEAP_BACKENDS: [HeapSlabBackend; NUM_SIZE_CLASSES] = build_heap_backends();

#[cfg(feature = "alloc-slab")]
static HEAP_TCACHE_SHARED: [TcacheShared; NUM_SIZE_CLASSES] = build_heap_depots();

/// The slab never gives pages of small items back, so holding those in the
/// depot costs nothing and avoids the slab lock. Items over a page do go back
/// to the page pool, so their depots keep the default limit.
#[cfg(feature = "alloc-slab")]
const fn build_heap_depots() -> [TcacheShared; NUM_SIZE_CLASSES] {
    let mut depots = [const { TcacheShared::new() }; NUM_SIZE_CLASSES];
    let mut idx = 0;
    while idx < NUM_SIZE_CLASSES {
        if SIZE_CLASSES[idx] <= PAGE_SIZE {
            depots[idx] = TcacheShared::with_limit(usize::MAX);
        }
        idx += 1;
    }
    depots
}

#[cfg(feature = "alloc-slab")]
const MAX_HEAP_MAGAZINE: usize = 64;

/// Items per magazine. A vCPU caches up to two magazines of each class and
/// takes the depot lock once per magazine, so small items use large ones. That
/// is at most 32 KiB per class and vCPU for items up to a page.
#[cfg(feature = "alloc-slab")]
pub const fn heap_magazine_capacity(class_idx: usize) -> usize {
    match SIZE_CLASSES[class_idx] {
        0..=256 => MAX_HEAP_MAGAZINE,
        257..=512 => 32,
        513..=1024 => 16,
        _ => crate::tcache::DEFAULT_MAGAZINE_SIZE,
    }
}

/// The start of a free heap item: every size class has room for both links.
#[cfg(feature = "alloc-slab")]
pub type HeapItem = [usize; 2];

#[cfg(feature = "alloc-slab")]
pub fn make_heap_tcache(
    class_idx: usize,
) -> Tcache<'static, HeapItem, HeapSlabBackend, MAX_HEAP_MAGAZINE> {
    Tcache::new(&HEAP_BACKENDS[class_idx], &HEAP_TCACHE_SHARED[class_idx])
}

pub struct FluxHeapAllocator;

#[cfg(feature = "alloc-slab")]
unsafe impl GlobalAlloc for FluxHeapAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();

        if size == 0 {
            return layout.align() as *mut u8;
        }

        let slab_size = slab_layout_size(layout);
        let class_idx = match size_to_class(slab_size) {
            Some(idx) => idx,
            None => {
                if layout.align() > PAGE_SIZE {
                    return core::ptr::null_mut();
                }
                let pages_needed = size.div_ceil(PAGE_SIZE);
                return PAGE_ALLOCATOR.alloc_pages(pages_needed);
            }
        };

        preempt_disable();
        let percpu = current_percpu_ptr_checked();
        let item = if percpu.is_null() {
            core::ptr::null_mut()
        } else {
            let percpu_ref = unsafe { &mut *percpu };
            tcache_alloc_preempt_disabled(
                &make_heap_tcache(class_idx),
                &mut percpu_ref.heap_tcache_locals[class_idx],
            )
        };
        preempt_enable();
        if !item.is_null() {
            return item as *mut u8;
        }

        slab_alloc(slab_size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let size = layout.size();

        if size == 0 || ptr.is_null() {
            return;
        }

        let slab_size = slab_layout_size(layout);
        let class_idx = match size_to_class(slab_size) {
            Some(idx) => idx,
            None => {
                if layout.align() > PAGE_SIZE {
                    return;
                }
                let pages_needed = size.div_ceil(PAGE_SIZE);
                PAGE_ALLOCATOR.free_pages(ptr, pages_needed);
                return;
            }
        };

        preempt_disable();
        let percpu = current_percpu_ptr_checked();
        if percpu.is_null() {
            preempt_enable();
            slab_free(ptr, slab_size);
            return;
        }

        let percpu_ref = unsafe { &mut *percpu };
        tcache_free_preempt_disabled(
            &make_heap_tcache(class_idx),
            &mut percpu_ref.heap_tcache_locals[class_idx],
            ptr.cast::<HeapItem>(),
        );
        preempt_enable();
    }
}

#[cfg(all(feature = "alloc-buddy", not(feature = "alloc-slab")))]
unsafe impl GlobalAlloc for FluxHeapAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // Placeholder: use page allocator directly
        let size = layout.size();
        if size == 0 {
            return layout.align() as *mut u8;
        }
        let pages_needed = size.div_ceil(PAGE_SIZE);
        PAGE_ALLOCATOR.alloc_pages(pages_needed)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let size = layout.size();
        if size == 0 || ptr.is_null() {
            return;
        }
        let pages_needed = size.div_ceil(PAGE_SIZE);
        PAGE_ALLOCATOR.free_pages(ptr, pages_needed);
    }
}

#[cfg(feature = "alloc-slab")]
#[cfg_attr(not(test), global_allocator)]
pub static HEAP_ALLOCATOR: FluxHeapAllocator = FluxHeapAllocator;

#[cfg(all(feature = "alloc-buddy", not(feature = "alloc-slab")))]
#[cfg_attr(not(test), global_allocator)]
pub static HEAP_ALLOCATOR: FluxHeapAllocator = FluxHeapAllocator;
