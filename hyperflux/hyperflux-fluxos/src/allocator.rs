use core::alloc::{GlobalAlloc, Layout};
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_common::{PAGE_PRESENT, PAGE_SIZE, PML4_ADDR, PTE_ADDR_MASK};

pub const HEAP_START: usize = 0x100000;
pub const HEAP_END: usize = 0x800000;

pub struct BumpAllocator {
    next: AtomicUsize,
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

    let pt_base = (pde & PTE_ADDR_MASK) as usize;
    let pte_ptr = (pt_base + pt_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pte = unsafe { ptr::read_volatile(pte_ptr) };
    unsafe { ptr::write_volatile(pte_ptr, pte & !PAGE_PRESENT) };

    unsafe {
        asm!("invlpg [{}]", in(reg) vaddr, options(nostack, preserves_flags));
    }

    Ok(())
}

impl BumpAllocator {
    pub const fn new() -> Self {
        Self {
            next: AtomicUsize::new(HEAP_START),
        }
    }

    fn alloc_raw(&self, layout: Layout) -> Option<*mut u8> {
        let size = layout.size();
        let align = layout.align();

        loop {
            let current = self.next.load(Ordering::Acquire);
            let aligned = (current + align - 1) & !(align - 1);
            let next = aligned.checked_add(size)?;

            if next > HEAP_END {
                return None;
            }

            if self
                .next
                .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(aligned as *mut u8);
            }
        }
    }
}

unsafe impl GlobalAlloc for BumpAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.alloc_raw(layout).unwrap_or(core::ptr::null_mut())
    }

    unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
}

#[global_allocator]
pub static ALLOCATOR: BumpAllocator = BumpAllocator::new();
