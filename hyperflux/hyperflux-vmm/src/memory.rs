use hyperflux_common::{PAGE_PRESENT, PAGE_RW};
use hyperflux_common::{PAGE_SIZE, PAGE_TABLE_ENTRIES, PD_ADDR, PDPT_ADDR, PML4_ADDR, PT_ADDR};

use crate::{Error, Result};

pub struct MemoryRegion {
    pub guest_phys_addr: u64,
    pub memory_size: u64,
    pub host_addr: *mut u8,
    slot: u32,
}

impl MemoryRegion {
    pub fn new(guest_phys_addr: u64, memory_size: u64, slot: u32) -> Result<Self> {
        let layout = std::alloc::Layout::from_size_align(memory_size as usize, PAGE_SIZE)
            .map_err(|e| Error::MemoryAllocation(e.to_string()))?;

        // SAFETY: We're allocating page-aligned memory for the guest.
        // The memory is zeroed and will be properly deallocated in Drop.
        let host_addr = unsafe { std::alloc::alloc_zeroed(layout) };
        if host_addr.is_null() {
            return Err(Error::MemoryAllocation("alloc_zeroed returned null".into()));
        }

        Ok(Self {
            guest_phys_addr,
            memory_size,
            host_addr,
            slot,
        })
    }

    pub fn slot(&self) -> u32 {
        self.slot
    }

    pub fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        if offset + data.len() as u64 > self.memory_size {
            return Err(Error::MemoryAllocation("write out of bounds".into()));
        }
        // SAFETY: We verified the write is within bounds.
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.host_addr.add(offset as usize),
                data.len(),
            );
        }
        Ok(())
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: Memory was allocated with the correct size.
        unsafe { std::slice::from_raw_parts(self.host_addr, self.memory_size as usize) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: Memory was allocated with the correct size.
        unsafe { std::slice::from_raw_parts_mut(self.host_addr, self.memory_size as usize) }
    }
}

impl Drop for MemoryRegion {
    fn drop(&mut self) {
        if !self.host_addr.is_null() {
            let layout = std::alloc::Layout::from_size_align(self.memory_size as usize, PAGE_SIZE)
                .expect("layout was valid at allocation");
            // SAFETY: Memory was allocated with alloc_zeroed using this layout.
            unsafe { std::alloc::dealloc(self.host_addr, layout) };
        }
    }
}

pub fn setup_identity_page_tables(memory: &mut MemoryRegion, max_phys_addr: u64) -> Result<()> {
    let guest_phys_addr = memory.guest_phys_addr;
    let mem = memory.as_mut_slice();

    let pml4_offset = (PML4_ADDR - guest_phys_addr) as usize;
    let pdpt_offset = (PDPT_ADDR - guest_phys_addr) as usize;
    let pd_offset = (PD_ADDR - guest_phys_addr) as usize;
    let pt_base_offset = (PT_ADDR - guest_phys_addr) as usize;

    let pml4_entry = PDPT_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pml4_offset..pml4_offset + 8].copy_from_slice(&pml4_entry.to_le_bytes());

    let pdpt_entry = PD_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pdpt_offset..pdpt_offset + 8].copy_from_slice(&pdpt_entry.to_le_bytes());

    let pages_needed = ((max_phys_addr + PAGE_SIZE as u64 - 1) / PAGE_SIZE as u64) as usize;
    let pts_needed = (pages_needed + PAGE_TABLE_ENTRIES - 1) / PAGE_TABLE_ENTRIES;

    for pd_idx in 0..pts_needed.min(PAGE_TABLE_ENTRIES) {
        let pt_addr = PT_ADDR + (pd_idx as u64 * PAGE_SIZE as u64);
        let pd_entry = pt_addr | PAGE_PRESENT | PAGE_RW;
        let pd_entry_offset = pdpt_offset + PAGE_SIZE + (pd_idx * 8);
        if pd_entry_offset + 8 <= mem.len() {
            mem[pd_entry_offset..pd_entry_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());
        }
    }

    let pd_entry = PT_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pd_offset..pd_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());

    for page_idx in 0..pages_needed {
        let pd_idx = page_idx / PAGE_TABLE_ENTRIES;
        if pd_idx >= pts_needed {
            break;
        }

        let pt_idx = page_idx % PAGE_TABLE_ENTRIES;
        let pt_offset = pt_base_offset + (pd_idx * PAGE_SIZE) + (pt_idx * 8);
        if pt_offset + 8 > mem.len() {
            break;
        }

        let phys_addr = (page_idx as u64) * PAGE_SIZE as u64;
        let pt_entry = phys_addr | PAGE_PRESENT | PAGE_RW;
        mem[pt_offset..pt_offset + 8].copy_from_slice(&pt_entry.to_le_bytes());
    }

    Ok(())
}
