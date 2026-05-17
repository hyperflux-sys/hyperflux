use core::alloc::{GlobalAlloc, Layout};
#[cfg(feature = "alloc-slab")]
use core::mem::{align_of, size_of};

use crate::page_pool::PAGE_ALLOCATOR;
#[cfg(feature = "alloc-slab")]
use crate::percpu::{PerVcpu, preempt_disable, preempt_enable, rdgsbase};
#[cfg(feature = "alloc-slab")]
use crate::slab::size_to_class;
#[cfg(feature = "alloc-slab")]
use crate::slab::{NUM_SIZE_CLASSES, SIZE_CLASSES, slab_alloc, slab_free};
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
        let mut n = 0;
        for slot in items.iter_mut().take(count) {
            let ptr = slab_alloc(self.size);
            if ptr.is_null() {
                break;
            }
            *slot = ptr;
            n += 1;
        }
        n
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        for &ptr in items.iter().take(count) {
            if !ptr.is_null() {
                slab_free(ptr, self.size);
            }
        }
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
static HEAP_TCACHE_SHARED: [TcacheShared; NUM_SIZE_CLASSES] =
    [const { TcacheShared::new() }; NUM_SIZE_CLASSES];

#[cfg(feature = "alloc-slab")]
pub fn make_heap_tcache(class_idx: usize) -> Tcache<'static, usize, HeapSlabBackend> {
    Tcache::new(&HEAP_BACKENDS[class_idx], &HEAP_TCACHE_SHARED[class_idx])
}

pub struct FluxHeapAllocator;

#[cfg(feature = "alloc-slab")]
#[inline]
fn current_percpu_ptr() -> *mut PerVcpu {
    let percpu = rdgsbase();
    if percpu.is_null() {
        return core::ptr::null_mut();
    }

    let addr = percpu as usize;
    let heap_end = crate::page_pool::PAGE_ALLOCATOR.heap_pool_end();
    if addr < crate::page_pool::PAGE_ALLOCATOR.heap_base() || addr + size_of::<PerVcpu>() > heap_end
    {
        return core::ptr::null_mut();
    }

    if (addr & (align_of::<PerVcpu>() - 1)) != 0 {
        return core::ptr::null_mut();
    }

    let self_ptr = unsafe { (*percpu).self_ptr };
    if !core::ptr::eq(self_ptr, percpu) {
        return core::ptr::null_mut();
    }

    percpu
}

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

        let percpu = current_percpu_ptr();
        if percpu.is_null() {
            // Bootstrap path: no per-vCPU data yet, go directly to slab
            return slab_alloc(slab_size);
        }

        preempt_disable();
        let percpu = current_percpu_ptr();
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

        let percpu = current_percpu_ptr();
        if percpu.is_null() {
            slab_free(ptr, slab_size);
            return;
        }

        preempt_disable();
        let percpu = current_percpu_ptr();
        if percpu.is_null() {
            preempt_enable();
            slab_free(ptr, slab_size);
            return;
        }

        let percpu_ref = unsafe { &mut *percpu };
        tcache_free_preempt_disabled(
            &make_heap_tcache(class_idx),
            &mut percpu_ref.heap_tcache_locals[class_idx],
            ptr.cast::<usize>(),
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
