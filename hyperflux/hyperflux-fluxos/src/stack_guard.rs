use core::arch::asm;
use core::ptr;

use hyperflux_common::{PAGE_PRESENT, PAGE_PS, PAGE_SIZE, PML4_ADDR, PTE_ADDR_MASK};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagePresenceChange {
    Changed,
    Unchanged,
}

#[cfg(feature = "stack-diag")]
pub unsafe fn page_is_present(vaddr: usize) -> Result<bool, ()> {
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
        return Ok(false);
    }

    let pdpt_base = (pml4e & PTE_ADDR_MASK) as usize;
    let pdpt_ptr = (pdpt_base + pdpt_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pdpte = unsafe { ptr::read_volatile(pdpt_ptr) };
    if (pdpte & PAGE_PRESENT) == 0 {
        return Ok(false);
    }

    let pd_base = (pdpte & PTE_ADDR_MASK) as usize;
    let pd_ptr = (pd_base + pd_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pde = unsafe { ptr::read_volatile(pd_ptr) };
    if (pde & PAGE_PRESENT) == 0 {
        return Ok(false);
    }

    if (pde & PAGE_PS) != 0 {
        return Ok(true);
    }

    let pt_base = (pde & PTE_ADDR_MASK) as usize;
    let pte_ptr = (pt_base + pt_idx * core::mem::size_of::<u64>()) as *mut u64;
    let pte = unsafe { ptr::read_volatile(pte_ptr) };
    Ok((pte & PAGE_PRESENT) != 0)
}

pub unsafe fn ensure_page_not_present(vaddr: usize) -> Result<PagePresenceChange, ()> {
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
    if (pte & PAGE_PRESENT) == 0 {
        return Ok(PagePresenceChange::Unchanged);
    }

    unsafe { ptr::write_volatile(pte_ptr, pte & !PAGE_PRESENT) };

    unsafe {
        asm!("invlpg [{}]", in(reg) vaddr, options(nostack, preserves_flags));
    }

    Ok(PagePresenceChange::Changed)
}
