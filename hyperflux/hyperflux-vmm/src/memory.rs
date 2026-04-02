use hyperflux_common::{
    HUGE_PAGE_SIZE, PAGE_SIZE, PAGE_TABLE_ENTRIES, PD_ADDR, PDPT_ADDR, PML4_ADDR, PT_4KB_COUNT,
    PT_ADDR,
};
use hyperflux_common::{PAGE_PRESENT, PAGE_PS, PAGE_RW};

use crate::{Error, Result};

pub struct MemoryRegion {
    pub guest_phys_addr: u64,
    pub memory_size: u64,
    pub host_addr: *mut u8,
    slot: u32,
}

impl MemoryRegion {
    pub fn new(guest_phys_addr: u64, memory_size: u64, slot: u32) -> Result<Self> {
        #[cfg(feature = "lazy-mem")]
        let host_addr = {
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
        let host_addr = {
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

    /// Release physical pages back to the OS via MADV_DONTNEED.
    /// Pages are lazily zero-filled by the kernel on next access.
    /// Only available with mmap-backed memory (lazy-mem feature).
    #[cfg(feature = "lazy-mem")]
    pub fn release_region(&self, offset: u64, len: u64) -> Result<()> {
        if offset + len > self.memory_size {
            return Err(Error::MemoryAllocation(format!(
                "release_region out of bounds: offset={:#x} len={:#x} size={:#x}",
                offset, len, self.memory_size
            )));
        }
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
        Ok(())
    }
}

impl Drop for MemoryRegion {
    fn drop(&mut self) {
        if !self.host_addr.is_null() {
            #[cfg(feature = "lazy-mem")]
            {
                // SAFETY: Memory was allocated with mmap using this size.
                unsafe {
                    libc::munmap(
                        self.host_addr as *mut libc::c_void,
                        self.memory_size as usize,
                    );
                }
            }

            #[cfg(not(feature = "lazy-mem"))]
            {
                let layout =
                    std::alloc::Layout::from_size_align(self.memory_size as usize, PAGE_SIZE)
                        .expect("layout was valid at allocation");
                // SAFETY: Memory was allocated with alloc_zeroed using this layout.
                unsafe { std::alloc::dealloc(self.host_addr, layout) };
            }
        }
    }
}

/// Build hybrid 2MB/4KB identity-mapped page tables.
///
/// Layout:
///   PML4[0] → PDPT
///   PDPT[0] → PD
///   PD[0]   → PT[0] (512 × 4KB entries for 0x000000..0x1FFFFF)
///   PD[1]   → PT[1] (512 × 4KB entries for 0x200000..0x3FFFFF)
///   PD[2..N] (PS=1) → 2MB direct maps for the rest of memory
///
/// The 4KB-mapped low region supports FluxOS guard pages (unmapping
/// individual 4KB pages in the stack pool). The 2MB region above
/// 0x400000 provides constant PT overhead regardless of VM memory size.
pub fn setup_identity_page_tables(memory: &mut MemoryRegion, max_phys_addr: u64) -> Result<()> {
    let guest_phys_addr = memory.guest_phys_addr;
    let mem = memory.as_mut_slice();

    let pml4_offset = (PML4_ADDR - guest_phys_addr) as usize;
    let pdpt_offset = (PDPT_ADDR - guest_phys_addr) as usize;
    let pd_offset = (PD_ADDR - guest_phys_addr) as usize;
    let pt_base_offset = (PT_ADDR - guest_phys_addr) as usize;

    // PML4[0] → PDPT
    let pml4_entry = PDPT_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pml4_offset..pml4_offset + 8].copy_from_slice(&pml4_entry.to_le_bytes());

    // PDPT[0] → PD
    let pdpt_entry = PD_ADDR | PAGE_PRESENT | PAGE_RW;
    mem[pdpt_offset..pdpt_offset + 8].copy_from_slice(&pdpt_entry.to_le_bytes());

    // Phase 1: 4KB-mapped PD entries (PD[0..PT_4KB_COUNT])
    // Each PD entry points to a PT page with 512 × 4KB identity-mapped entries.
    for pd_idx in 0..PT_4KB_COUNT {
        let pt_addr = PT_ADDR + (pd_idx as u64 * PAGE_SIZE as u64);
        let pd_entry = pt_addr | PAGE_PRESENT | PAGE_RW;
        let pd_entry_offset = pd_offset + pd_idx * 8;
        mem[pd_entry_offset..pd_entry_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());

        // Fill PT entries: 512 × 4KB identity map
        let base_phys = (pd_idx as u64) * HUGE_PAGE_SIZE;
        for pt_idx in 0..PAGE_TABLE_ENTRIES {
            let phys_addr = base_phys + (pt_idx as u64) * PAGE_SIZE as u64;
            if phys_addr >= max_phys_addr {
                break;
            }
            let pt_entry = phys_addr | PAGE_PRESENT | PAGE_RW;
            let pt_offset = pt_base_offset + (pd_idx * PAGE_SIZE) + (pt_idx * 8);
            mem[pt_offset..pt_offset + 8].copy_from_slice(&pt_entry.to_le_bytes());
        }
    }

    // Phase 2: 2MB huge page PD entries (PD[PT_4KB_COUNT..])
    // Each PD entry directly maps a 2MB region using the PS (Page Size) bit.
    let huge_start = PT_4KB_COUNT as u64 * HUGE_PAGE_SIZE;
    let mut phys_addr = huge_start;
    let mut pd_idx = PT_4KB_COUNT;

    while phys_addr < max_phys_addr && pd_idx < PAGE_TABLE_ENTRIES {
        let pd_entry = phys_addr | PAGE_PS | PAGE_PRESENT | PAGE_RW;
        let pd_entry_offset = pd_offset + pd_idx * 8;
        mem[pd_entry_offset..pd_entry_offset + 8].copy_from_slice(&pd_entry.to_le_bytes());

        phys_addr += HUGE_PAGE_SIZE;
        pd_idx += 1;
    }

    Ok(())
}
