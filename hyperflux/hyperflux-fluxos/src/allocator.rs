use core::alloc::Layout;
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_common::{
    PAGE_PS, PAGE_PRESENT, PAGE_SIZE, PML4_ADDR, PTE_ADDR_MASK, stack_pd_boundary,
    stack_region_top,
};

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

    pub fn init(&self, memory_size: u64, lower_bound: Option<usize>) {
        let low = lower_bound.unwrap_or_else(|| stack_pd_boundary(memory_size) as usize);
        let top = stack_region_top(memory_size);
        self.next.store(top, Ordering::Release);
        self.end.store(low, Ordering::Release);
    }

    pub fn alloc_stack(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();
        let align = layout.align();
        let lower_bound = self.end.load(Ordering::Acquire);

        if lower_bound == 0 {
            return core::ptr::null_mut();
        }

        loop {
            let current = self.next.load(Ordering::Acquire);
            if current < size {
                return core::ptr::null_mut();
            }
            // Subtract size first, then align DOWN
            let raw_base = current - size;
            let aligned_base = raw_base & !(align - 1);

            if aligned_base < lower_bound {
                return core::ptr::null_mut();
            }

            if self
                .next
                .compare_exchange(current, aligned_base, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return aligned_base as *mut u8;
            }
        }
    }
}

pub static STACK_ALLOCATOR: StackAllocator = StackAllocator::new();
