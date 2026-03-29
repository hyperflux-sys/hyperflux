pub const PAGE_SIZE: usize = 4096;
pub const PAGE_SHIFT: usize = 12;

pub const PML4_ADDR: u64 = 0x1000;
pub const PDPT_ADDR: u64 = 0x2000;
pub const PD_ADDR: u64 = 0x3000;
pub const PT_ADDR: u64 = 0x4000;
pub const GDT_ADDR: u64 = 0x18000;
pub const GDT_ENTRIES: usize = 3;
pub const GDT_SIZE: usize = GDT_ENTRIES * 8;

pub const GUEST_PHYS_START: u64 = 0x0;
pub const GUEST_CODE_START: u64 = 0x20000;

pub const STACK_SIZE: u64 = 0x4000;
pub const STACK_TOP: u64 = 0x100000;
pub const STACK_BASE: u64 = STACK_TOP - STACK_SIZE;

pub const MAX_GPA: u64 = 0x0000_000f_ffff_ffff;
pub const MAX_VCPUS: usize = 256;

/// Stack pool start address (same as STACK_TOP, start of 3MB stack pool for thread stacks)
pub const STACK_POOL_START: usize = 0x100000; // == STACK_TOP as usize
/// Stack pool end address (exclusive), 3MB total
pub const STACK_POOL_END: usize = 0x400000; // 3MB stack pool
/// Heap pool start address (where slab allocator manages memory)
pub const HEAP_POOL_START: usize = 0x400000;
/// Heap pool end address (exclusive). The last 64KB of VM memory is reserved
/// for the network I/O ring buffer region (NET_REGION_BASE..NET_REGION_BASE+NET_REGION_SIZE).
pub const HEAP_POOL_END: usize = 0x1FF0000; // ~27.9MB heap pool
/// Default VM memory size for FluxOS guests (32MB)
pub const DEFAULT_VM_MEMORY_SIZE: u64 = 0x2000000;

// Compile-time validation of memory layout invariants
const _: () = assert!(STACK_POOL_START == STACK_TOP as usize);
const _: () = assert!(STACK_POOL_END == HEAP_POOL_START);
// Heap pool + net region = total VM memory
const _: () = assert!(
    HEAP_POOL_END + crate::net::NET_REGION_SIZE as usize == DEFAULT_VM_MEMORY_SIZE as usize
);
const _: () = assert!(STACK_POOL_END > STACK_POOL_START);
const _: () = assert!(HEAP_POOL_END > HEAP_POOL_START);

/// Number of 4KB guard pages between the lowest vCPU stack and the page table region.
/// Provides a safety buffer to catch stack overflows before they corrupt page tables.
pub const STACK_GUARD_PAGES: u64 = 1;

/// Page table entries per table (512 for x86_64 4-level paging).
const PT_ENTRIES_PER_TABLE: usize = 512;

/// Computed memory layout for a VM configuration.
///
/// Validates that all memory regions (page tables, guest code, control plane,
/// vCPU stacks) fit within allocated memory without overlapping.
///
/// # Memory Map (low → high)
///
/// ```text
/// 0x0000           Guest physical start
/// 0x1000           PML4 (4KB)
/// 0x2000           PDPT (4KB)
/// 0x3000           PD   (4KB)
/// 0x4000           PT   (N × 4KB, N = ceil(memory_size / (512 × 4096)))
/// pt_end           End of page tables
/// ...              [guard gap]
/// stack_floor      Bottom of last vCPU's stack (lowest address)
/// ...              vCPU stacks grow downward
/// 0x100000         STACK_TOP (top of vCPU 0's stack)
/// ```
#[derive(Debug, Clone)]
pub struct MemoryLayout {
    /// Total guest physical memory size in bytes.
    pub memory_size: u64,
    /// Number of vCPUs.
    pub num_vcpus: usize,
    /// Number of page table pages needed (at PT_ADDR level).
    pub pt_pages: u64,
    /// End address of the page table region (exclusive).
    pub pt_end: u64,
    /// Lowest address of any vCPU stack (bottom of last vCPU's stack).
    pub stack_floor: u64,
    /// Guard gap in bytes between pt_end and stack_floor.
    pub guard_gap: u64,
    /// Per-vCPU stack size.
    pub vcpu_stack_size: u64,
}

/// Errors from memory layout validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryLayoutError {
    /// No vCPUs requested.
    ZeroVcpus,
    /// Requested more vCPUs than MAX_VCPUS.
    TooManyVcpus { requested: usize, max: usize },
    /// Memory too small to hold page tables + guard + stacks.
    InsufficientMemory {
        memory_size: u64,
        minimum_required: u64,
        reason: &'static str,
    },
    /// vCPU stacks overlap the page table region.
    StackPageTableOverlap {
        pt_end: u64,
        stack_floor: u64,
        num_vcpus: usize,
    },
    /// Guest code load base overlaps the page table region.
    CodePageTableOverlap { guest_code_start: u64, pt_end: u64 },
    /// Boot GDT overlaps page tables or guest code.
    BootGdtOverlap {
        gdt_addr: u64,
        gdt_end: u64,
        pt_end: u64,
        guest_code_start: u64,
    },
    /// vCPU stacks overlap the control plane region.
    StackControlPlaneOverlap {
        control_plane_end: u64,
        stack_floor: u64,
        num_vcpus: usize,
    },
    /// Memory too small to cover STACK_TOP.
    MemoryBelowStackTop { memory_size: u64, stack_top: u64 },
}

impl core::fmt::Display for MemoryLayoutError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::ZeroVcpus => write!(f, "num_vcpus must be at least 1"),
            Self::TooManyVcpus { requested, max } => {
                write!(f, "requested {requested} vCPUs, maximum is {max}")
            }
            Self::InsufficientMemory {
                memory_size,
                minimum_required,
                reason,
            } => write!(
                f,
                "insufficient memory: have {memory_size:#x} ({} KB), need at least {minimum_required:#x} ({} KB): {reason}",
                memory_size / 1024,
                minimum_required / 1024,
            ),
            Self::StackPageTableOverlap {
                pt_end,
                stack_floor,
                num_vcpus,
            } => write!(
                f,
                "vCPU stack overflow into page tables: {num_vcpus} vCPUs with {:#x} stacks each \
                 would place stack floor at {stack_floor:#x}, but page tables end at {pt_end:#x}",
                STACK_SIZE,
            ),
            Self::CodePageTableOverlap {
                guest_code_start,
                pt_end,
            } => write!(
                f,
                "guest code start {guest_code_start:#x} overlaps page tables ending at {pt_end:#x}",
            ),
            Self::BootGdtOverlap {
                gdt_addr,
                gdt_end,
                pt_end,
                guest_code_start,
            } => write!(
                f,
                "boot GDT range {gdt_addr:#x}..{gdt_end:#x} overlaps page tables ending at \
                 {pt_end:#x} or guest code starting at {guest_code_start:#x}",
            ),
            Self::StackControlPlaneOverlap {
                control_plane_end,
                stack_floor,
                num_vcpus,
            } => write!(
                f,
                "vCPU stacks overlap control plane: {num_vcpus} vCPUs with stack floor at \
                 {stack_floor:#x}, but control plane ends at {control_plane_end:#x}",
            ),
            Self::MemoryBelowStackTop {
                memory_size,
                stack_top,
            } => write!(
                f,
                "memory size {memory_size:#x} is below STACK_TOP {stack_top:#x}: \
                 stacks would be unmapped",
            ),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for MemoryLayoutError {}

impl MemoryLayout {
    /// Compute and validate the memory layout for the given configuration.
    ///
    /// Returns `Err` with a descriptive error if the configuration is invalid.
    pub fn validate(
        num_vcpus: usize,
        memory_size: u64,
        vcpu_stack_size: u64,
    ) -> Result<Self, MemoryLayoutError> {
        if num_vcpus == 0 {
            return Err(MemoryLayoutError::ZeroVcpus);
        }
        if num_vcpus > MAX_VCPUS {
            return Err(MemoryLayoutError::TooManyVcpus {
                requested: num_vcpus,
                max: MAX_VCPUS,
            });
        }

        // Memory must cover at least up to STACK_TOP so vCPU stacks are mapped
        if memory_size < STACK_TOP {
            return Err(MemoryLayoutError::MemoryBelowStackTop {
                memory_size,
                stack_top: STACK_TOP,
            });
        }

        let pages_needed = (memory_size + PAGE_SIZE as u64 - 1) / PAGE_SIZE as u64;
        let pt_pages =
            (pages_needed + PT_ENTRIES_PER_TABLE as u64 - 1) / PT_ENTRIES_PER_TABLE as u64;
        let pt_end = PT_ADDR + pt_pages * PAGE_SIZE as u64;
        if GUEST_CODE_START < pt_end {
            return Err(MemoryLayoutError::CodePageTableOverlap {
                guest_code_start: GUEST_CODE_START,
                pt_end,
            });
        }
        let gdt_end = GDT_ADDR + GDT_SIZE as u64;
        if GDT_ADDR < pt_end || gdt_end > GUEST_CODE_START {
            return Err(MemoryLayoutError::BootGdtOverlap {
                gdt_addr: GDT_ADDR,
                gdt_end,
                pt_end,
                guest_code_start: GUEST_CODE_START,
            });
        }

        let total_stack_bytes = num_vcpus as u64 * vcpu_stack_size;
        let stack_floor = STACK_TOP.checked_sub(total_stack_bytes).ok_or(
            MemoryLayoutError::InsufficientMemory {
                memory_size,
                minimum_required: total_stack_bytes + STACK_TOP,
                reason: "stack region arithmetic overflow",
            },
        )?;

        let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;
        let required_floor = pt_end + guard_bytes;

        if stack_floor < required_floor {
            return Err(MemoryLayoutError::StackPageTableOverlap {
                pt_end,
                stack_floor,
                num_vcpus,
            });
        }

        let guard_gap = stack_floor - pt_end;

        Ok(Self {
            memory_size,
            num_vcpus,
            pt_pages,
            pt_end,
            stack_floor,
            guard_gap,
            vcpu_stack_size,
        })
    }

    /// Maximum number of vCPUs that can fit given the current memory size
    /// and stack size, respecting page table and guard constraints.
    pub fn max_vcpus_for_memory(memory_size: u64, vcpu_stack_size: u64) -> usize {
        if memory_size < STACK_TOP {
            return 0;
        }

        let pages_needed = (memory_size + PAGE_SIZE as u64 - 1) / PAGE_SIZE as u64;
        let pt_pages =
            (pages_needed + PT_ENTRIES_PER_TABLE as u64 - 1) / PT_ENTRIES_PER_TABLE as u64;
        let pt_end = PT_ADDR + pt_pages * PAGE_SIZE as u64;
        let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;
        let required_floor = pt_end + guard_bytes;

        if STACK_TOP <= required_floor {
            return 0;
        }

        let available = STACK_TOP - required_floor;
        let max = available / vcpu_stack_size;
        max.min(MAX_VCPUS as u64) as usize
    }

    /// Minimum memory size required for the given number of vCPUs.
    /// Returns the smallest power-of-two-aligned memory that accommodates
    /// page tables + guard + stacks + STACK_TOP.
    pub fn minimum_memory_for_vcpus(num_vcpus: usize, vcpu_stack_size: u64) -> u64 {
        // Memory must be at least STACK_TOP (so stacks are mapped).
        // Page table size also depends on memory_size, creating a circular dependency.
        // Since PT grows very slowly (1 page per 2MB of memory), we iterate:
        // start from STACK_TOP and increase if PT region is too large.
        let total_stack = num_vcpus as u64 * vcpu_stack_size;
        let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;

        // The stack floor must be ≥ pt_end + guard.
        // stack_floor = STACK_TOP - total_stack
        // So we need: STACK_TOP - total_stack ≥ PT_ADDR + pt_pages * PAGE_SIZE + guard
        // And memory must be ≥ STACK_TOP.
        // This is well-bounded, so a simple check suffices.
        let mut mem = STACK_TOP;
        loop {
            let pages = (mem + PAGE_SIZE as u64 - 1) / PAGE_SIZE as u64;
            let pt_p = (pages + PT_ENTRIES_PER_TABLE as u64 - 1) / PT_ENTRIES_PER_TABLE as u64;
            let pt_end = PT_ADDR + pt_p * PAGE_SIZE as u64;
            let required_floor = pt_end + guard_bytes;
            let stack_floor = STACK_TOP.saturating_sub(total_stack);

            if stack_floor >= required_floor && mem >= STACK_TOP {
                return mem;
            }
            // This shouldn't happen for reasonable inputs since stacks are below STACK_TOP
            // and STACK_TOP is fixed. If stacks can't fit, return a sentinel.
            mem += PAGE_SIZE as u64;
            if mem > MAX_GPA {
                return MAX_GPA;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VCPU_STACK_SIZE;

    #[test]
    fn test_single_vcpu_8mb() {
        let layout = MemoryLayout::validate(1, 0x800000, VCPU_STACK_SIZE).unwrap();
        assert_eq!(layout.num_vcpus, 1);
        assert!(layout.stack_floor > layout.pt_end);
        assert!(layout.guard_gap >= PAGE_SIZE as u64);
    }

    #[test]
    fn test_four_vcpus_8mb() {
        let layout = MemoryLayout::validate(4, 0x800000, VCPU_STACK_SIZE).unwrap();
        assert_eq!(layout.num_vcpus, 4);
        // vCPU 3 stack bottom: 0x100000 - 4*0x4000 = 0xF0000
        assert_eq!(layout.stack_floor, STACK_TOP - 4 * VCPU_STACK_SIZE);
        assert!(layout.stack_floor > layout.pt_end);
    }

    #[test]
    fn test_64_vcpus_would_collide() {
        // 64 vCPUs: stack_floor = 0x100000 - 64*0x4000 = 0x0 → overlaps PT at 0x4000
        let result = MemoryLayout::validate(64, 0x800000, VCPU_STACK_SIZE);
        assert!(result.is_err());
        match result.unwrap_err() {
            MemoryLayoutError::StackPageTableOverlap { num_vcpus, .. } => {
                assert_eq!(num_vcpus, 64);
            }
            e => panic!("expected StackPageTableOverlap, got: {:?}", e),
        }
    }

    #[test]
    fn test_zero_vcpus() {
        let result = MemoryLayout::validate(0, 0x800000, VCPU_STACK_SIZE);
        assert!(matches!(result.unwrap_err(), MemoryLayoutError::ZeroVcpus));
    }

    #[test]
    fn test_too_many_vcpus() {
        let result = MemoryLayout::validate(257, 0x800000, VCPU_STACK_SIZE);
        assert!(matches!(
            result.unwrap_err(),
            MemoryLayoutError::TooManyVcpus {
                requested: 257,
                max: 256
            }
        ));
    }

    #[test]
    fn test_memory_too_small() {
        // 512KB < STACK_TOP (1MB)
        let result = MemoryLayout::validate(1, 0x80000, VCPU_STACK_SIZE);
        assert!(matches!(
            result.unwrap_err(),
            MemoryLayoutError::MemoryBelowStackTop { .. }
        ));
    }

    #[test]
    fn test_max_vcpus_for_8mb() {
        let max = MemoryLayout::max_vcpus_for_memory(0x800000, VCPU_STACK_SIZE);
        // PT for 8MB: ceil(2048/512) = 4 pages → pt_end = 0x4000 + 4*0x1000 = 0x8000
        // guard = 0x1000
        // available = 0x100000 - 0x9000 = 0xF7000 = 1,011,712 bytes
        // max = 1011712 / 16384 = 61
        assert_eq!(max, 61);
        // Verify 61 works
        assert!(MemoryLayout::validate(61, 0x800000, VCPU_STACK_SIZE).is_ok());
        // Verify 62 fails (guard page eaten)
        assert!(MemoryLayout::validate(62, 0x800000, VCPU_STACK_SIZE).is_err());
    }

    #[test]
    fn test_display_messages_are_actionable() {
        let err = MemoryLayout::validate(64, 0x800000, VCPU_STACK_SIZE).unwrap_err();
        let msg = err.to_string();
        // Should contain both addresses and vCPU count
        assert!(
            msg.contains("64"),
            "message should mention vCPU count: {msg}"
        );
        assert!(
            msg.contains("0x"),
            "message should contain hex addresses: {msg}"
        );
    }

    #[test]
    fn test_guest_code_starts_above_page_tables_for_default_vm_size() {
        let layout = MemoryLayout::validate(1, DEFAULT_VM_MEMORY_SIZE, VCPU_STACK_SIZE).unwrap();
        assert!(
            GUEST_CODE_START >= layout.pt_end,
            "guest code start {:#x} must stay above pt_end {:#x}",
            GUEST_CODE_START,
            layout.pt_end
        );
    }
}
