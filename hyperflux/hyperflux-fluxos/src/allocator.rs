use core::alloc::Layout;
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_common::tcache::TcacheOps;
use hyperflux_common::{PAGE_PS, PAGE_PRESENT, PAGE_SIZE, PML4_ADDR, PTE_ADDR_MASK};

use crate::sync::SpinLock;
use crate::tcache::{Tcache, TcacheShared};
use crate::thread::THREAD_STACK_SIZE;

const STACK_GUARD_SIZE: usize = PAGE_SIZE;
pub const STACK_MAG_SIZE: usize = 8;

#[repr(C)]
pub struct StackTcacheNode {
    _next: *mut u8,
}

pub static STACK_TCACHE_SHARED: TcacheShared = TcacheShared::new();

#[repr(C)]
pub struct FreeStackPool {
    head: SpinLock<*mut u8>,
    count: AtomicUsize,
}

unsafe impl Send for FreeStackPool {}
unsafe impl Sync for FreeStackPool {}

impl FreeStackPool {
    pub const fn new() -> Self {
        Self {
            head: SpinLock::new(ptr::null_mut()),
            count: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn usable_area(stack_ptr: *mut u8) -> *mut u8 {
        unsafe { stack_ptr.add(STACK_GUARD_SIZE) }
    }

    pub fn push(&self, stack_ptr: *mut u8) {
        if stack_ptr.is_null() {
            return;
        }

        let mut head = self.head.lock();
        let usable = Self::usable_area(stack_ptr);
        unsafe {
            *(usable as *mut *mut u8) = *head;
        }
        *head = stack_ptr;
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn pop(&self) -> *mut u8 {
        let mut head = self.head.lock();
        let stack_ptr = *head;
        if stack_ptr.is_null() {
            return ptr::null_mut();
        }

        let usable = Self::usable_area(stack_ptr);
        let next = unsafe { *(usable as *const *mut u8) };
        *head = next;
        self.count.fetch_sub(1, Ordering::Relaxed);
        stack_ptr
    }

    pub fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        let mut allocated = 0;
        let limit = core::cmp::min(count, items.len());

        for slot in items.iter_mut().take(limit) {
            let stack_ptr = self.pop();
            if !stack_ptr.is_null() {
                *slot = Self::usable_area(stack_ptr);
                allocated += 1;
                continue;
            }

            let layout = unsafe {
                Layout::from_size_align_unchecked(THREAD_STACK_SIZE, STACK_GUARD_SIZE)
            };
            let stack_ptr = STACK_ALLOCATOR.alloc_stack(layout);
            if stack_ptr.is_null() {
                break;
            }

            *slot = Self::usable_area(stack_ptr);
            allocated += 1;
        }

        allocated
    }

    pub fn free_batch(&self, count: usize, items: &[*mut u8]) {
        for &usable_ptr in items.iter().take(core::cmp::min(count, items.len())) {
            if usable_ptr.is_null() {
                continue;
            }
            self.push(unsafe { usable_ptr.sub(STACK_GUARD_SIZE) });
        }
    }
}

impl TcacheOps for FreeStackPool {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        FreeStackPool::alloc_batch(self, count, items)
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        FreeStackPool::free_batch(self, count, items);
    }
}

pub struct StackAllocator {
    next: AtomicUsize,
    end: AtomicUsize,
}

pub unsafe fn set_page_not_present(vaddr: usize) -> Result<(), ()> {
    if (vaddr & (PAGE_SIZE - 1)) != 0 {
        return Err(());
    }

    let pml4_idx = (vaddr >> 39) & 0x1ff;
    let pdpt_idx = (vaddr >> 30) & 0x1ff;
    let pd_idx = (vaddr >> 21) & 0x1ff;
    let pt_idx = (vaddr >> 12) & 0x1ff;

    let pml4_ptr = (PML4_ADDR as usize + pml4_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pml4e = unsafe { ptr::read_volatile(pml4_ptr) };
    if (pml4e & PAGE_PRESENT) == 0 {
        return Err(());
    }

    let pdpt_base = (pml4e & PTE_ADDR_MASK) as usize;
    let pdpt_ptr = (pdpt_base + pdpt_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pdpte = unsafe { ptr::read_volatile(pdpt_ptr) };
    if (pdpte & PAGE_PRESENT) == 0 {
        return Err(());
    }

    let pd_base = (pdpte & PTE_ADDR_MASK) as usize;
    let pd_ptr = (pd_base + pd_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pde = unsafe { ptr::read_volatile(pd_ptr) };
    if (pde & PAGE_PRESENT) == 0 {
        return Err(());
    }

    if (pde & PAGE_PS) != 0 {
        return Err(());
    }

    let pt_base = (pde & PTE_ADDR_MASK) as usize;
    let pte_ptr = (pt_base + pt_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pte = unsafe { ptr::read_volatile(pte_ptr) };
    unsafe { ptr::write_volatile(pte_ptr, pte & !PAGE_PRESENT) };

    unsafe {
        asm!("invlpg [{}]", in(reg) vaddr, options(nostack, preserves_flags));
    }

    Ok(())
}

impl StackAllocator {
    pub const fn new() -> Self {
        Self {
            next: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
        }
    }

    pub fn init(&self, start: usize, end: usize) {
        self.next.store(start, Ordering::Release);
        self.end.store(end, Ordering::Release);
    }

    pub fn alloc_stack(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();
        let align = layout.align();
        let upper_bound = self.end.load(Ordering::Acquire);

        if upper_bound == 0 {
            return core::ptr::null_mut();
        }

        loop {
            let current = self.next.load(Ordering::Acquire);
            // Align UP from current
            let aligned = (current + align - 1) & !(align - 1);
            let next_ptr = match aligned.checked_add(size) {
                Some(n) => n,
                None => return core::ptr::null_mut(),
            };

            if next_ptr > upper_bound {
                return core::ptr::null_mut();
            }

            if self
                .next
                .compare_exchange(current, next_ptr, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return aligned as *mut u8;
            }
        }
    }
}

pub static STACK_ALLOCATOR: StackAllocator = StackAllocator::new();
pub static FREE_STACK_POOL: FreeStackPool = FreeStackPool::new();

pub fn make_stack_tcache() -> Tcache<'static, StackTcacheNode, FreeStackPool, STACK_MAG_SIZE> {
    Tcache::new(&FREE_STACK_POOL, &STACK_TCACHE_SHARED)
}

pub fn stack_free(stack_ptr: *mut u8) {
    FREE_STACK_POOL.push(stack_ptr);
}
