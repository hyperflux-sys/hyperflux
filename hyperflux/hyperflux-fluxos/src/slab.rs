use core::ptr;

use hyperflux_common::PAGE_SIZE;
use hyperflux_common::cache::CachePadded;

use crate::sync::SpinLock;

pub const SIZE_CLASSES: [usize; 15] = [
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144,
];
pub const NUM_SIZE_CLASSES: usize = SIZE_CLASSES.len();
const MAX_SLAB_SIZE: usize = SIZE_CLASSES[NUM_SIZE_CLASSES - 1];

pub struct SlabClass {
    pub size: usize,
    /// Free items, linked through their first word.
    free_list: SpinLock<FreeList>,
}

struct FreeList {
    head: *mut u8,
}

unsafe impl Send for FreeList {}

impl SlabClass {
    pub const fn new(size: usize) -> Self {
        Self {
            size,
            free_list: SpinLock::new(FreeList {
                head: ptr::null_mut(),
            }),
        }
    }

    pub fn alloc(&self) -> *mut u8 {
        let mut item = [ptr::null_mut()];
        self.alloc_batch(&mut item);
        item[0]
    }

    pub fn free(&self, ptr: *mut u8) {
        self.free_batch(&[ptr]);
    }

    /// Fills `items` from the front under one lock acquisition and returns how
    /// many it got. It stops early only when the page pool is empty.
    fn alloc_batch(&self, items: &mut [*mut u8]) -> usize {
        let pages_per_item = self.size.div_ceil(PAGE_SIZE);
        let mut free_list = self.free_list.lock();
        for (count, slot) in items.iter_mut().enumerate() {
            if free_list.head.is_null() {
                if pages_per_item > 1 {
                    *slot = crate::page_pool::PAGE_ALLOCATOR
                        .alloc_pages_aligned(pages_per_item, self.size);
                    if slot.is_null() {
                        return count;
                    }
                    continue;
                }
                free_list.head = self.carve_page();
                if free_list.head.is_null() {
                    return count;
                }
            }
            *slot = free_list.head;
            free_list.head = unsafe { *(free_list.head as *const *mut u8) };
        }
        items.len()
    }

    /// Returns non-null items. They are linked before the lock is taken, so the
    /// lock is held for two stores however many there are.
    fn free_batch(&self, items: &[*mut u8]) {
        let (Some(&first), Some(&last)) = (items.first(), items.last()) else {
            return;
        };
        for pair in items.windows(2) {
            unsafe { *(pair[0] as *mut *mut u8) = pair[1] };
        }
        let mut free_list = self.free_list.lock();
        unsafe { *(last as *mut *mut u8) = free_list.head };
        free_list.head = first;
    }

    /// A new page split into linked items, or null.
    fn carve_page(&self) -> *mut u8 {
        let page = crate::page_pool::PAGE_ALLOCATOR.alloc_pages(1);
        if page.is_null() {
            return ptr::null_mut();
        }
        let items = PAGE_SIZE / self.size;
        for index in 0..items {
            unsafe {
                let item = page.add(index * self.size);
                let next = if index + 1 < items {
                    item.add(self.size)
                } else {
                    ptr::null_mut()
                };
                *(item as *mut *mut u8) = next;
            }
        }
        page
    }
}

/// Each class has its own lock and free list. Unpadded, two or three classes
/// share a cache line, and allocations of different sizes on different vCPUs
/// contend for it.
pub struct SlabAllocator {
    classes: [CachePadded<SlabClass>; NUM_SIZE_CLASSES],
}

const fn build_slab_classes() -> [CachePadded<SlabClass>; NUM_SIZE_CLASSES] {
    let mut classes = [const { CachePadded::new(SlabClass::new(0)) }; NUM_SIZE_CLASSES];
    let mut idx = 0;

    while idx < NUM_SIZE_CLASSES {
        classes[idx] = CachePadded::new(SlabClass::new(SIZE_CLASSES[idx]));
        idx += 1;
    }

    classes
}

pub fn size_to_class(size: usize) -> Option<usize> {
    if size == 0 {
        return Some(0);
    }

    if size > MAX_SLAB_SIZE {
        return None;
    }

    for (i, &class_size) in SIZE_CLASSES.iter().enumerate() {
        if size <= class_size {
            return Some(i);
        }
    }

    None
}

pub fn slab_alloc(size: usize) -> *mut u8 {
    match size_to_class(size) {
        Some(class_idx) => SLAB_ALLOCATOR.classes[class_idx].alloc(),
        None => {
            let pages_needed = size.div_ceil(PAGE_SIZE);
            crate::page_pool::PAGE_ALLOCATOR.alloc_pages(pages_needed)
        }
    }
}

pub fn slab_free(ptr: *mut u8, size: usize) {
    if ptr.is_null() {
        return;
    }

    match size_to_class(size) {
        Some(class_idx) => {
            let pages_per_item = SIZE_CLASSES[class_idx].div_ceil(PAGE_SIZE);
            if pages_per_item > 1 {
                crate::page_pool::PAGE_ALLOCATOR.free_pages(ptr, pages_per_item);
            } else {
                SLAB_ALLOCATOR.classes[class_idx].free(ptr);
            }
        }
        None => {
            let pages_needed = size.div_ceil(PAGE_SIZE);
            crate::page_pool::PAGE_ALLOCATOR.free_pages(ptr, pages_needed);
        }
    }
}

/// Like `slab_alloc` for each slot, but takes the class lock once. Returns how
/// many slots it filled, from the front.
pub fn slab_alloc_batch(size: usize, items: &mut [*mut u8]) -> usize {
    match size_to_class(size) {
        Some(class_idx) => SLAB_ALLOCATOR.classes[class_idx].alloc_batch(items),
        None => 0,
    }
}

/// Like `slab_free` for each item, but takes the class lock once. The items
/// are non-null and came from `size`'s class.
pub fn slab_free_batch(size: usize, items: &[*mut u8]) {
    match size_to_class(size) {
        Some(class_idx) if SIZE_CLASSES[class_idx] <= PAGE_SIZE => {
            SLAB_ALLOCATOR.classes[class_idx].free_batch(items);
        }
        _ => {
            for &item in items {
                slab_free(item, size);
            }
        }
    }
}

pub static SLAB_ALLOCATOR: SlabAllocator = SlabAllocator {
    classes: build_slab_classes(),
};
