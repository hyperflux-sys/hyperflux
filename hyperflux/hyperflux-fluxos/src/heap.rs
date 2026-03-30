use core::alloc::{GlobalAlloc, Layout};
#[cfg(feature = "alloc-slab")]
use core::mem::{align_of, size_of};
use core::ptr;

use hyperflux_common::PAGE_SIZE;
#[cfg(feature = "alloc-slab")]
use hyperflux_common::HEAP_POOL_START;

use crate::page_alloc::PAGE_ALLOCATOR;
#[cfg(feature = "alloc-slab")]
use crate::percpu::{PerVcpu, rdgsbase};
#[cfg(feature = "alloc-slab")]
use crate::slab::{size_to_class, slab_alloc, slab_free};

const MAG_SIZE: usize = 8;

#[repr(C)]
pub struct MagazineCache {
    pub items: [*mut u8; MAG_SIZE],
    pub count: usize,
}

impl MagazineCache {
    pub const fn new() -> Self {
        Self {
            items: [ptr::null_mut(); MAG_SIZE],
            count: 0,
        }
    }

    #[inline]
    pub fn pop(&mut self) -> *mut u8 {
        if self.count == 0 {
            return ptr::null_mut();
        }
        self.count -= 1;
        self.items[self.count]
    }

    #[inline]
    pub fn push(&mut self, item_ptr: *mut u8) -> bool {
        if self.count >= MAG_SIZE {
            return false;
        }
        self.items[self.count] = item_ptr;
        self.count += 1;
        true
    }
}

pub struct FluxHeapAllocator;

#[cfg(feature = "alloc-slab")]
#[inline]
fn current_percpu_ptr() -> *mut PerVcpu {
    let percpu = rdgsbase();
    if percpu.is_null() {
        return ptr::null_mut();
    }

    let addr = percpu as usize;
    let heap_end = crate::page_alloc::PAGE_ALLOCATOR.heap_pool_end();
    if addr < HEAP_POOL_START || addr + size_of::<PerVcpu>() > heap_end {
        return ptr::null_mut();
    }

    if (addr & (align_of::<PerVcpu>() - 1)) != 0 {
        return ptr::null_mut();
    }

    let self_ptr = unsafe { (*percpu).self_ptr };
    if !core::ptr::eq(self_ptr, percpu) {
        return ptr::null_mut();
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

        let class_idx = match size_to_class(size) {
            Some(idx) => idx,
            None => {
                let pages_needed = size.div_ceil(PAGE_SIZE);
                return PAGE_ALLOCATOR.alloc_pages(pages_needed);
            }
        };

        let percpu = current_percpu_ptr();
        if percpu.is_null() {
            // Bootstrap path: no per-vCPU data yet, go directly to slab
            return slab_alloc(size);
        }

        let percpu_ref = unsafe { &mut *percpu };
        let cached = &mut percpu_ref.mag_caches[class_idx];
        let item_ptr = cached.pop();
        if !item_ptr.is_null() {
            return item_ptr;
        }

        slab_alloc(size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let size = layout.size();

        if size == 0 || ptr.is_null() {
            return;
        }

        let class_idx = match size_to_class(size) {
            Some(idx) => idx,
            None => {
                let pages_needed = size.div_ceil(PAGE_SIZE);
                PAGE_ALLOCATOR.free_pages(ptr, pages_needed);
                return;
            }
        };

        let percpu = current_percpu_ptr();
        if percpu.is_null() {
            slab_free(ptr, size);
            return;
        }

        let percpu_ref = unsafe { &mut *percpu };
        let cache = &mut percpu_ref.mag_caches[class_idx];
        if cache.push(ptr) {
            return;
        }

        slab_free(ptr, size);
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
#[global_allocator]
pub static HEAP_ALLOCATOR: FluxHeapAllocator = FluxHeapAllocator;

#[cfg(all(feature = "alloc-buddy", not(feature = "alloc-slab")))]
#[global_allocator]
pub static HEAP_ALLOCATOR: FluxHeapAllocator = FluxHeapAllocator;
