use hyperflux_common::{
    HUGE_PAGE_SIZE, PAGE_SIZE, PAGE_TABLE_ENTRIES, PD_ADDR, PDPT_ADDR, PML4_ADDR, PT_ADDR,
};
use hyperflux_common::{PAGE_PRESENT, PAGE_PS, PAGE_RW};

use std::sync::Arc;

use crate::{Error, Result};

/// The memory of a guest. It stays where it is until the last reference goes, so the kernel
/// can still write to it when the VM is gone already.
pub struct GuestMemory {
    address: *mut u8,
    size: u64,
}

// SAFETY: this only owns the memory. How threads use it at the same time is up to those who
// access it through the address.
unsafe impl Send for GuestMemory {}
unsafe impl Sync for GuestMemory {}

pub struct MemoryRegion {
    pub guest_phys_addr: u64,
    pub memory_size: u64,
    /// Inside `memory`.
    pub host_addr: *mut u8,
    slot: u32,
    memory: Arc<GuestMemory>,
}

impl GuestMemory {
    fn allocate(memory_size: u64) -> Result<Self> {
        #[cfg(feature = "lazy-mem")]
        let address = {
            // SAFETY: mmap(MAP_ANONYMOUS | MAP_PRIVATE) returns zero-filled, page-aligned
            // memory. Pages are lazily committed on first access by the kernel.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    memory_size as usize,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_ANONYMOUS | libc::MAP_PRIVATE,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(Error::MemoryAllocation(format!(
                    "mmap failed for {} bytes: {}",
                    memory_size,
                    std::io::Error::last_os_error()
                )));
            }

            // Disable THP for consistent 4KB EPT fault behavior.
            // Without this, mmap may back the region with 2MB transparent huge pages,
            // causing 16 EPT faults (~240μs) instead of 8192 EPT faults (~4ms).
            // This ensures reproducible benchmarking at the cost of slightly higher
            // cold-start latency (always 4KB pages).
            unsafe {
                libc::madvise(ptr, memory_size as usize, libc::MADV_NOHUGEPAGE);
            }

            ptr as *mut u8
        };

        #[cfg(not(feature = "lazy-mem"))]
        let address = {
            let layout = std::alloc::Layout::from_size_align(memory_size as usize, PAGE_SIZE)
                .map_err(|e| Error::MemoryAllocation(e.to_string()))?;
            // SAFETY: We're allocating page-aligned memory for the guest.
            // The memory is zeroed and will be properly deallocated in Drop.
            let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
            if ptr.is_null() {
                return Err(Error::MemoryAllocation("alloc_zeroed returned null".into()));
            }
            ptr
        };

        Ok(Self {
            address,
            size: memory_size,
        })
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Where the guest's memory at `offset` is on the host.
    pub fn at(&self, offset: u64) -> *mut u8 {
        assert!(offset <= self.size);
        // SAFETY: the address is inside the memory, or right after it.
        unsafe { self.address.add(offset as usize) }
    }
}

impl MemoryRegion {
    pub fn new(guest_phys_addr: u64, memory_size: u64, slot: u32) -> Result<Self> {
        let memory = Arc::new(GuestMemory::allocate(memory_size)?);
        Ok(Self {
            guest_phys_addr,
            memory_size,
            host_addr: memory.at(0),
            slot,
            memory,
        })
    }

    /// For those who use the memory after the region may be gone.
    pub fn shared(&self) -> Arc<GuestMemory> {
        self.memory.clone()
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

    /// Pre-populate writable backing pages for a guest-memory range.
    ///
    /// This keeps host-owned shared-memory hot paths from taking anonymous
    /// page faults or COW faults when they first write into a lazily-backed
    /// range. The fallback preserves existing bytes, so callers may use it
    /// after laying out metadata inside the range.
    pub fn prefault_range(&mut self, offset: u64, len: u64) -> Result<()> {
        let end = offset.checked_add(len).ok_or_else(|| {
            Error::MemoryAllocation(format!(
                "prefault_range overflow: offset={offset:#x} len={len:#x}"
            ))
        })?;
        if end > self.memory_size {
            return Err(Error::MemoryAllocation(format!(
                "prefault_range out of bounds: offset={offset:#x} len={len:#x} size={:#x}",
                self.memory_size
            )));
        }
        if len == 0 {
            return Ok(());
        }

        let page_size = PAGE_SIZE as u64;
        debug_assert!(page_size.is_power_of_two());
        let start = offset & !(page_size - 1);
        let prefault_len = end - start;

        #[cfg(feature = "lazy-mem")]
        {
            let ret = unsafe {
                libc::madvise(
                    self.host_addr.add(start as usize) as *mut libc::c_void,
                    prefault_len as usize,
                    libc::MADV_POPULATE_WRITE,
                )
            };
            if ret == 0 {
                return Ok(());
            }

            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINVAL) | Some(libc::ENOSYS) => {}
                _ => {
                    return Err(Error::MemoryAllocation(format!(
                        "madvise(MADV_POPULATE_WRITE) failed: {err}"
                    )));
                }
            }
        }

        let mut page = start;
        while page < end {
            unsafe {
                let ptr = self.host_addr.add(page as usize);
                let byte = std::ptr::read_volatile(ptr);
                std::ptr::write_volatile(ptr, byte);
            }
            page = page.saturating_add(page_size);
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

    /// Reset a guest-memory range back to zero for VM-shell reuse.
    ///
    /// With `lazy-mem`, this releases physical pages back to the kernel via
    /// `MADV_DONTNEED` so they are re-committed lazily on next access. Without
    /// `lazy-mem`, the same API falls back to an explicit zero-fill of the
    /// existing mapping.
    pub fn reset_region(&mut self, offset: u64, len: u64) -> Result<()> {
        if offset + len > self.memory_size {
            return Err(Error::MemoryAllocation(format!(
                "reset_region out of bounds: offset={:#x} len={:#x} size={:#x}",
                offset, len, self.memory_size
            )));
        }

        #[cfg(feature = "lazy-mem")]
        {
            let ret = unsafe {
                libc::madvise(
                    self.host_addr.add(offset as usize) as *mut libc::c_void,
                    len as usize,
                    libc::MADV_DONTNEED,
                )
            };
            if ret != 0 {
                return Err(Error::MemoryAllocation(format!(
                    "madvise(MADV_DONTNEED) failed: {}",
                    std::io::Error::last_os_error()
                )));
            }
        }

        #[cfg(not(feature = "lazy-mem"))]
        unsafe {
            std::ptr::write_bytes(self.host_addr.add(offset as usize), 0, len as usize);
        }

        Ok(())
    }
}

impl Drop for GuestMemory {
    fn drop(&mut self) {
        #[cfg(feature = "lazy-mem")]
        // SAFETY: Memory was allocated with mmap using this size.
        unsafe {
            libc::munmap(self.address as *mut libc::c_void, self.size as usize);
        }

        #[cfg(not(feature = "lazy-mem"))]
        {
            let layout = std::alloc::Layout::from_size_align(self.size as usize, PAGE_SIZE)
                .expect("layout was valid at allocation");
            // SAFETY: Memory was allocated with alloc_zeroed using this layout.
            unsafe { std::alloc::dealloc(self.address, layout) };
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

    let total_pd_entries = max_phys_addr.div_ceil(HUGE_PAGE_SIZE) as usize;

    // PML4[0] → PDPT
    let pml4_entry = PDPT_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pml4_offset..pml4_offset + 8].copy_from_slice(&pml4_entry.to_le_bytes());

    // PDPT[0] → PD
    let pdpt_entry = PD_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pdpt_offset..pdpt_offset + 8].copy_from_slice(&pdpt_entry.to_le_bytes());

    // Phase 1: PD[0] → PT[0] with 512 × 4KB identity entries (0x000000–0x1FFFFF)
    {
        let pd_entry = PT_ADDR | PAGE_PRESENT | PAGE_RW;
        mem[pd_offset..pd_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());

        for pt_idx in 0..PAGE_TABLE_ENTRIES {
            let phys_addr = (pt_idx as u64) * PAGE_SIZE as u64;
            if phys_addr >= max_phys_addr {
                break;
            }
            let pt_entry = phys_addr | PAGE_PRESENT | PAGE_RW;
            let pt_offset = pt_base_offset + pt_idx * 8;
            mem[pt_offset..pt_offset + 8].copy_from_slice(&pt_entry.to_le_bytes());
        }
    }

    for pd_idx in 1..total_pd_entries {
        let phys_addr = pd_idx as u64 * HUGE_PAGE_SIZE;
        let pd_entry = phys_addr | PAGE_PS | PAGE_PRESENT | PAGE_RW;
        let pd_entry_offset = pd_offset + pd_idx * 8;
        mem[pd_entry_offset..pd_entry_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());
    }

    Ok(())
}

pub fn finalize_binary_layout(
    memory: &mut MemoryRegion,
    binary_pd_count: usize,
    stack_pd_count: usize,
) -> Result<()> {
    let guest_phys_addr = memory.guest_phys_addr;
    let mem = memory.as_mut_slice();

    let pd_offset = (PD_ADDR - guest_phys_addr) as usize;
    let pt_base_offset = (PT_ADDR - guest_phys_addr) as usize;

    for pd_idx in (1 + binary_pd_count)..(1 + binary_pd_count + stack_pd_count) {
        let stack_slot = pd_idx - 1 - binary_pd_count;
        let pt_addr = PT_ADDR + (1 + stack_slot as u64) * PAGE_SIZE as u64;
        let base_phys = pd_idx as u64 * HUGE_PAGE_SIZE;
        let pt_page_offset = pt_base_offset + (1 + stack_slot) * PAGE_SIZE;

        for pt_idx in 0..PAGE_TABLE_ENTRIES {
            let phys_addr = base_phys + (pt_idx as u64) * PAGE_SIZE as u64;
            let pt_entry = phys_addr | PAGE_PRESENT | PAGE_RW;
            let pt_offset = pt_page_offset + pt_idx * 8;
            mem[pt_offset..pt_offset + 8].copy_from_slice(&pt_entry.to_le_bytes());
        }

        let pd_entry = pt_addr | PAGE_PRESENT | PAGE_RW;
        let pd_entry_offset = pd_offset + pd_idx * 8;
        mem[pd_entry_offset..pd_entry_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::{PD_ADDR, PT_ADDR, PTE_ADDR_MASK};

    fn read_pde(mem: &MemoryRegion, pd_idx: usize) -> u64 {
        let offset = (PD_ADDR as usize) + pd_idx * 8;
        let bytes: [u8; 8] = mem.as_slice()[offset..offset + 8].try_into().unwrap();
        u64::from_le_bytes(bytes)
    }

    fn read_entry(mem: &MemoryRegion, table_addr: u64, idx: usize) -> u64 {
        let offset = table_addr as usize + idx * 8;
        let bytes: [u8; 8] = mem.as_slice()[offset..offset + 8].try_into().unwrap();
        u64::from_le_bytes(bytes)
    }

    #[test]
    fn test_prefault_range_preserves_existing_bytes() {
        let mut mem = MemoryRegion::new(0, (PAGE_SIZE * 4) as u64, 0).unwrap();
        mem.write_at(PAGE_SIZE as u64 - 1, &[0x5a, 0xa5, 0x33])
            .unwrap();

        mem.prefault_range(PAGE_SIZE as u64 - 1, PAGE_SIZE as u64 + 2)
            .unwrap();

        assert_eq!(
            &mem.as_slice()[PAGE_SIZE - 1..PAGE_SIZE + 2],
            &[0x5a, 0xa5, 0x33]
        );
    }

    #[test]
    fn test_prefault_range_rejects_out_of_bounds() {
        let mut mem = MemoryRegion::new(0, (PAGE_SIZE * 2) as u64, 0).unwrap();

        assert!(
            mem.prefault_range(PAGE_SIZE as u64, PAGE_SIZE as u64)
                .is_ok()
        );
        assert!(
            mem.prefault_range(PAGE_SIZE as u64, PAGE_SIZE as u64 + 1)
                .is_err()
        );
        assert!(mem.prefault_range(u64::MAX, 2).is_err());
    }

    #[test]
    fn test_pd_structure_32mb() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();

        let pde0 = read_pde(&mem, 0);
        assert_ne!(pde0 & PAGE_PRESENT, 0);
        assert_ne!(pde0 & PAGE_RW, 0);
        assert_eq!(pde0 & PAGE_PS, 0, "PD[0] must not have PS bit");
        assert_eq!(pde0 & PTE_ADDR_MASK, PT_ADDR);

        for i in 1..16 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
            assert_ne!(pde & PAGE_RW, 0, "PD[{i}] not writable");
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] missing PS bit");
            let expected = i as u64 * HUGE_PAGE_SIZE;
            assert_eq!(pde & PTE_ADDR_MASK, expected, "PD[{i}] addr mismatch");
        }
    }

    #[test]
    fn test_pd_structure_256mb() {
        let mut mem = MemoryRegion::new(0, 0x10000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x10000000).unwrap();

        let pde0 = read_pde(&mem, 0);
        assert_ne!(pde0 & PAGE_PRESENT, 0);
        assert_ne!(pde0 & PAGE_RW, 0);
        assert_eq!(pde0 & PAGE_PS, 0, "PD[0] must not have PS bit");
        assert_eq!(pde0 & PTE_ADDR_MASK, PT_ADDR);

        for i in 1..128 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
            assert_ne!(pde & PAGE_RW, 0, "PD[{i}] not writable");
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] missing PS bit");
            let expected = i as u64 * HUGE_PAGE_SIZE;
            assert_eq!(pde & PTE_ADDR_MASK, expected, "PD[{i}] addr mismatch");
        }
    }

    #[test]
    fn test_stage1_all_huge_pages() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();

        for i in 1..16 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
            assert_ne!(pde & PAGE_RW, 0, "PD[{i}] not writable");
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] missing PS bit");
        }
    }

    #[test]
    fn test_finalize_binary_layout_splits_pds() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 1, 4).unwrap();

        let binary_pde = read_pde(&mem, 1);
        assert_ne!(binary_pde & PAGE_PS, 0, "PD[1] should remain a huge page");

        for i in 2..=5 {
            let pde = read_pde(&mem, i);
            assert_eq!(pde & PAGE_PS, 0, "PD[{i}] should point to a PT");
        }

        for i in 6..16 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] should remain a huge page");
        }
    }

    #[test]
    fn test_finalize_stack_identity_mapping() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 1, 4).unwrap();

        let stack_pde = read_pde(&mem, 2);
        let pt_addr = stack_pde & PTE_ADDR_MASK;
        assert_eq!(
            pt_addr,
            PT_ADDR + PAGE_SIZE as u64,
            "PD[2] should use PT[1]"
        );

        let pte0 = read_entry(&mem, pt_addr, 0);
        let pte1 = read_entry(&mem, pt_addr, 1);
        assert_eq!(
            pte0 & PTE_ADDR_MASK,
            2 * HUGE_PAGE_SIZE,
            "PT[1][0] addr mismatch"
        );
        assert_eq!(pte1 & PTE_ADDR_MASK, 2 * HUGE_PAGE_SIZE + PAGE_SIZE as u64);
        assert_ne!(pte0 & PAGE_PRESENT, 0);
        assert_ne!(pte0 & PAGE_RW, 0);
    }

    #[test]
    fn test_binary_spans_multiple_pds() {
        // Binary occupying 2 PDs (PD[1], PD[2]), stacks in PD[3..6], heap in PD[7..15]
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 2, 4).unwrap();

        // PD[1] and PD[2] are binary — keep PAGE_PS (huge pages)
        for i in 1..=2 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] (binary) should have PAGE_PS");
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
        }

        // PD[3..6] are stacks — must NOT have PAGE_PS (4KB PTEs for guard pages)
        for i in 3..=6 {
            let pde = read_pde(&mem, i);
            assert_eq!(pde & PAGE_PS, 0, "PD[{i}] (stack) should not have PAGE_PS");
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
        }

        // PD[7..15] are heap — keep PAGE_PS (huge pages)
        for i in 7..16 {
            let pde = read_pde(&mem, i);
            assert_ne!(pde & PAGE_PS, 0, "PD[{i}] (heap) should have PAGE_PS");
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] not present");
        }
    }

    #[test]
    fn test_binary_exactly_on_2mb_boundary() {
        // Binary ends exactly at PD[1] end (0x400000), so no wasted PD at boundary.
        // First stack PD is PD[2], which should use PT[1].
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 1, 4).unwrap();

        // PD[2] (first stack PD) should point to PT[1]
        let stack_pde = read_pde(&mem, 2);
        let pt_addr = stack_pde & PTE_ADDR_MASK;
        assert_eq!(
            pt_addr,
            PT_ADDR + PAGE_SIZE as u64,
            "PD[2] should map to PT[1]"
        );

        // PTE[0] of PT[1] should map physical 2*HUGE_PAGE_SIZE (0x400000)
        let pte0 = read_entry(&mem, pt_addr, 0);
        assert_eq!(
            pte0 & PTE_ADDR_MASK,
            2 * HUGE_PAGE_SIZE,
            "PT[1][0] should map 0x400000 (no gap between binary and stack)"
        );
        assert_ne!(pte0 & PAGE_PRESENT, 0);
        assert_ne!(pte0 & PAGE_RW, 0);
    }

    #[test]
    fn test_pd_binary_entries_have_page_ps() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 1, 4).unwrap();

        let binary_pde = read_pde(&mem, 1);
        assert_ne!(
            binary_pde & PAGE_PS,
            0,
            "PD[1] (binary) must have PAGE_PS for 2MB huge page mapping"
        );
        assert_ne!(binary_pde & PAGE_PRESENT, 0);
        assert_ne!(binary_pde & PAGE_RW, 0);
    }

    #[test]
    fn test_pd_stack_entries_no_page_ps() {
        let mut mem = MemoryRegion::new(0, 0x2000000, 0).unwrap();
        setup_identity_page_tables(&mut mem, 0x2000000).unwrap();
        finalize_binary_layout(&mut mem, 1, 4).unwrap();

        // PD[2..5] are stack PDs — must NOT have PAGE_PS (need 4KB PTEs for guards)
        for i in 2..=5 {
            let pde = read_pde(&mem, i);
            assert_eq!(
                pde & PAGE_PS,
                0,
                "PD[{i}] (stack) must not have PAGE_PS — needs 4KB page table"
            );
            assert_ne!(pde & PAGE_PRESENT, 0, "PD[{i}] must still be present");
            assert_ne!(pde & PAGE_RW, 0, "PD[{i}] must still be writable");
        }
    }
}
