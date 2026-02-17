use core::ptr;
use core::sync::atomic::{AtomicPtr, Ordering};

use hyperflux_common::PAGE_SIZE;

use crate::thread::SpinLock;

pub const SIZE_CLASSES: [usize; 15] = [
    16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144,
];
pub const NUM_SIZE_CLASSES: usize = SIZE_CLASSES.len();
const MAX_SLAB_SIZE: usize = SIZE_CLASSES[SIZE_CLASSES.len() - 1];

pub struct SlabClass {
    pub size: usize,
    free_list: AtomicPtr<u8>,
    lock: SpinLock<()>,
}

impl SlabClass {
    pub const fn new(size: usize) -> Self {
        Self {
            size,
            free_list: AtomicPtr::new(ptr::null_mut()),
            lock: SpinLock::new(()),
        }
    }

    pub fn alloc(&self) -> *mut u8 {
        loop {
            let head = self.free_list.load(Ordering::Acquire);
            if head.is_null() {
                break;
            }

            let next = unsafe { *(head as *const *mut u8) };
            if self
                .free_list
                .compare_exchange(head, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return head;
            }
        }

        let _guard = self.lock.lock();

        let head = self.free_list.load(Ordering::Acquire);
        if !head.is_null() {
            let next = unsafe { *(head as *const *mut u8) };
            self.free_list.store(next, Ordering::Release);
            return head;
        }

        let pages_per_item = self.size.div_ceil(PAGE_SIZE);
        if pages_per_item > 1 {
            return crate::page_alloc::PAGE_ALLOCATOR.alloc_pages(pages_per_item);
        }

        let page = crate::page_alloc::PAGE_ALLOCATOR.alloc_pages(1);
        if page.is_null() {
            return ptr::null_mut();
        }

        let mut offset = 0;
        let mut first_item: *mut u8 = ptr::null_mut();
        let mut prev_item: *mut u8 = ptr::null_mut();

        while offset + self.size <= PAGE_SIZE {
            let item = unsafe { page.add(offset) };
            if first_item.is_null() {
                first_item = item;
            } else {
                unsafe { *(prev_item as *mut *mut u8) = item };
            }

            prev_item = item;
            offset += self.size;
        }

        if prev_item.is_null() {
            return ptr::null_mut();
        }

        unsafe { *(prev_item as *mut *mut u8) = ptr::null_mut() };

        let next = unsafe { *(first_item as *const *mut u8) };
        self.free_list.store(next, Ordering::Release);
        first_item
    }

    pub fn free(&self, ptr: *mut u8) {
        loop {
            let head = self.free_list.load(Ordering::Acquire);
            unsafe { *(ptr as *mut *mut u8) = head };

            if self
                .free_list
                .compare_exchange(head, ptr, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }
}

pub struct SlabAllocator {
    classes: [SlabClass; NUM_SIZE_CLASSES],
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
            crate::page_alloc::PAGE_ALLOCATOR.alloc_pages(pages_needed)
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
                crate::page_alloc::PAGE_ALLOCATOR.free_pages(ptr, pages_per_item);
            } else {
                SLAB_ALLOCATOR.classes[class_idx].free(ptr);
            }
        }
        None => {
            let pages_needed = size.div_ceil(PAGE_SIZE);
            crate::page_alloc::PAGE_ALLOCATOR.free_pages(ptr, pages_needed);
        }
    }
}

pub static SLAB_ALLOCATOR: SlabAllocator = SlabAllocator {
    classes: [
        SlabClass::new(16),
        SlabClass::new(32),
        SlabClass::new(64),
        SlabClass::new(128),
        SlabClass::new(256),
        SlabClass::new(512),
        SlabClass::new(1024),
        SlabClass::new(2048),
        SlabClass::new(4096),
        SlabClass::new(8192),
        SlabClass::new(16384),
        SlabClass::new(32768),
        SlabClass::new(65536),
        SlabClass::new(131072),
        SlabClass::new(262144),
    ],
};
