//! Guest physical memory layout for FluxOS VMs.
//!
//! # Memory Map (default 32 MB VM, 4 vCPUs)
//!
//! ```text
//!  Guest Physical Address
//!
//!  0x0000_0000 ┌────────────────────────────────────────────┐
//!              │ (unmapped / null guard)                    │ 4 KB
//!  0x0000_1000 ├────────────────────────────────────────────┤
//!              │ PML4  (page map level 4)                   │ 4 KB
//!  0x0000_2000 ├────────────────────────────────────────────┤
//!              │ PDPT  (page directory pointer table)       │ 4 KB
//!  0x0000_3000 ├────────────────────────────────────────────┤
//!              │ PD    (page directory)                     │ 4 KB
//!  0x0000_4000 ├────────────────────────────────────────────┤
//!              │ PT[0] (4KB ptes for 0x00_0000–0x1F_FFFF)   │ 4 KB ─┐
//!  0x0000_5000 ├────────────────────────────────────────────┤       │ 4 KB-mapped
//!              │ PT[1] (4KB ptes for 0x20_0000–0x3F_FFFF)   │ 4 KB ─┘
//!  0x0000_6000 ├────────────────────────────────────────────┤ ← PT_END
//!              │ (mapped, unused)                           │
//!  0x0000_7000 ├────────────────────────────────────────────┤ ← BOOT_INFO_ADDR
//!              │ BootInfo (memory_size + reserved, 64 B)    │ 4 KB
//!  0x0000_8000 ├────────────────────────────────────────────┤
//!              │ (mapped, unused)                           │
//!  0x0001_8000 ├────────────────────────────────────────────┤ ← GDT_ADDR
//!              │ GDT (3 entries × 8 B = 24 B)               │
//!  0x0002_0000 ├────────────────────────────────────────────┤ ← GUEST_CODE_START
//!              │ FluxOS kernel + app binary (entrypoint)    │
//!              │                                            │
//!  0x0003_0000 ├────────────────────────────────────────────┤ ← CONTROL_PLANE_BASE
//!              │ Per-vCPU control blocks (N × 64 B)         │
//!              │ (MMIO-based guest <-> host signaling)      │
//!              ├ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┤
//!              │                                            │
//!              │ ┌── vCPU 3 ──┐ 0x0F_0000 ─ 0x0F_4000       │
//!              │ ┌── vCPU 2 ──┐ 0x0F_4000 ─ 0x0F_8000       │
//!              │ ┌── vCPU 1 ──┐ 0x0F_8000 ─ 0x0F_C000       │
//!              │ ┌── vCPU 0 ──┐ 0x0F_C000 ─ 0x10_0000       │ 16 KB each
//!  0x0010_0000 ├════════════════════════════════════════════╡ ← STACK_TOP (1 MB)
//!              │                                            │   STACK_POOL_START
//!              │ Thread stack pool (FluxOS runtime)         │
//!              │  ┌─ 64 KB per thread ──────────────────┐   │ 3 MB
//!              │  │ guard page (4 KB, unmapped at boot) │   │
//!              │  │ usable stack (60 KB)                │   │
//!              │  └─────────────────────────────────────┘   │
//!              │                                            │
//!  0x0040_0000 ├════════════════════════════════════════════╡ ← STACK_POOL_END
//!              │                                            │   HEAP_POOL_START (4 MB)
//!              │                                            │
//!              │ Heap pool                                  │
//!              │ (slab allocator: 64/128/256/512/1024 B)    │
//!              │                                            │
//!              │     scales with VmConfig::memory_size      │
//!              │                                            │
//!              │                                            │
//!    M - 64 KB ├────────────────────────────────────────────┤ ← heap_pool_end(M)
//!              │ Net region (64 KB)                         │   net_region_base(M)
//!              │  +0x0000  NetControlBlock (64 B)           │
//!              │  +0x0040  TX ring header + slots           │
//!              │  +0x8000  RX ring header + slots           │
//!           M  └────────────────────────────────────────────┘ ← end of guest memory
//! ```
//!
//! `M` = `VmConfig::memory_size`, set by the VMM at VM creation (default 32 MB).
//! The guest reads `M` from [`BootInfo`] at boot to discover its heap boundary.
//! Valid range: `STACK_TOP` (1 MB) ≤ M ≤ `MAX_SUPPORTED_MEMORY` (1 GB).
//!
//! # Paging Scheme (hybrid 4 KB / 2 MB)
//!
//! ```text
//!  PD entry   Range                   Mapping     Why
//!  ────────   ─────────────────────   ─────────   ─────────────────────────────
//!  PD[0]      0x00_0000 – 0x1F_FFFF  4 KB (PT[0]) page tables, GDT, code, stacks
//!  PD[1]      0x20_0000 – 0x3F_FFFF  4 KB (PT[1]) thread stack pool (guard pages)
//!  PD[2..N]   0x40_0000 – M          2 MB huge    heap + net (no per-page guards)
//! ```
//!
//! PT footprint is **fixed at 2 pages** regardless of VM memory size.
//! A single PD supports up to 512 × 2 MB = **1 GB** (`MAX_SUPPORTED_MEMORY`).
//!
//! # Concrete Addresses by VM Size
//!
//! Everything below `HEAP_POOL_START` (0x40_0000) is identical across all sizes.
//!
//! ```text
//!  M (VmConfig)   heap_pool_end(M)   net_region_base(M)   Heap size
//!  ─────────────  ─────────────────  ──────────────────── ──────────
//!   32 MB          0x01FF_0000        0x01FF_0000          ~27.9 MB
//!  256 MB          0x0FFF_0000        0x0FFF_0000          ~252  MB
//!    1 GB          0x3FFF_0000        0x3FFF_0000          ~1020 MB
//! ```

pub const PAGE_SIZE: usize = 4096;
pub const PAGE_SHIFT: usize = 12;

pub const PML4_ADDR: u64 = 0x1_000;
pub const PDPT_ADDR: u64 = 0x2_000;
pub const PD_ADDR: u64 = 0x3_000;
pub const PT_ADDR: u64 = 0x4_000;

/// Boot info page written by the VMM before guest entry.
/// Located in the gap between PT_END (0x6000) and GDT_ADDR (0x18000).
pub const BOOT_INFO_ADDR: u64 = 0x7_000;

pub const METRICS_BASE: u64 = 0x8_000;
pub const METRICS_BLOCK_SIZE: usize = 0x1000;
pub const MAX_METRICS_VCPUS: usize = 16;
pub const METRICS_MAGIC: u64 = 0x4846_5F4D_4554_5249;
pub const METRICS_VERSION: u32 = 1;
pub const METRICS_FLAG_SEALED: u32 = 1;

pub const GDT_ADDR: u64 = 0x18_000;
pub const GDT_ENTRIES: usize = 3;
pub const GDT_SIZE: usize = GDT_ENTRIES * 8;

pub const GUEST_PHYS_START: u64 = 0x0;
pub const GUEST_CODE_START: u64 = 0x20_000;

pub const STACK_SIZE: u64 = 0x4_000;
pub const STACK_TOP: u64 = 0x100_000;
pub const STACK_BASE: u64 = STACK_TOP - STACK_SIZE;

pub const MAX_GPA: u64 = 0x0000_000f_ffff_ffff;
pub const MAX_VCPUS: usize = 256;

/// Stack pool start address (same as STACK_TOP, start of 3MB stack pool for thread stacks)
pub const STACK_POOL_START: usize = 0x100_000; // == STACK_TOP as usize
/// Stack pool end address (exclusive), 3MB total
pub const STACK_POOL_END: usize = 0x400_000; // 3MB stack pool
/// Heap pool start address (where slab allocator manages memory)
pub const HEAP_POOL_START: usize = 0x400_000;
/// Heap pool end address (exclusive) for the **default 32 MB** VM layout.
/// For VMs with more memory, use [`heap_pool_end(memory_size)`] instead.
pub const HEAP_POOL_END: usize = 0x1_FF0_000; // ~27.9MB heap pool (32MB default)
/// Default VM memory size for FluxOS guests (32MB)
pub const DEFAULT_VM_MEMORY_SIZE: u64 = 0x2_000_000;
/// Maximum supported VM memory size (1 GB).
/// Limited by single PD with 512 × 2MB huge page entries.
pub const MAX_SUPPORTED_MEMORY: u64 = 0x4_000_0000;

/// Compute the heap pool end address for a given VM memory size.
/// The net region (NET_REGION_SIZE bytes) is always placed at the top of memory,
/// so the heap ends at `memory_size - NET_REGION_SIZE`.
#[inline]
pub const fn heap_pool_end(memory_size: u64) -> usize {
    (memory_size - crate::net::NET_REGION_SIZE) as usize
}

/// Maximum number of heap pages that can exist for MAX_SUPPORTED_MEMORY.
/// Used to size the page allocator bitmap statically.
pub const MAX_HEAP_PAGES: usize =
    (MAX_SUPPORTED_MEMORY as usize - crate::net::NET_REGION_SIZE as usize - HEAP_POOL_START)
        / PAGE_SIZE;

// Compile-time validation of memory layout invariants
const _: () = assert!(STACK_POOL_START == STACK_TOP as usize);
const _: () = assert!(STACK_POOL_END == HEAP_POOL_START);
// Heap pool + net region = total VM memory (for 32MB default)
const _: () = assert!(
    HEAP_POOL_END + crate::net::NET_REGION_SIZE as usize == DEFAULT_VM_MEMORY_SIZE as usize
);
const _: () = assert!(STACK_POOL_END > STACK_POOL_START);
const _: () = assert!(HEAP_POOL_END > HEAP_POOL_START);
// Boot info page fits in the gap between PT_END and GDT_ADDR
const _: () = assert!(BOOT_INFO_ADDR >= PT_ADDR + 2 * PAGE_SIZE as u64); // above PT[0],PT[1]
const _: () = assert!(BOOT_INFO_ADDR + PAGE_SIZE as u64 <= GDT_ADDR);
const _: () = assert!(METRICS_BASE + (MAX_METRICS_VCPUS * METRICS_BLOCK_SIZE) as u64 <= GDT_ADDR);
// MAX_SUPPORTED_MEMORY fits in a single PD (512 × 2MB = 1GB)
const _: () = assert!(MAX_SUPPORTED_MEMORY <= 512 * 0x200000);

pub const fn metrics_block_addr(vcpu_id: u32) -> u64 {
    METRICS_BASE + vcpu_id as u64 * METRICS_BLOCK_SIZE as u64
}

/// Number of 4KB guard pages between the lowest vCPU stack and the page table region.
/// Provides a safety buffer to catch stack overflows before they corrupt page tables.
pub const STACK_GUARD_PAGES: u64 = 1;

/// Page table entries per table (512 for x86_64 4-level paging).
const PT_ENTRIES_PER_TABLE: usize = 512;

/// Number of PD entries that use 4KB page tables (for guard page support).
/// PD[0] covers 0x000000..0x1FFFFF, PD[1] covers 0x200000..0x3FFFFF.
/// These regions contain page tables, GDT, guest code, and the stack pool
/// where FluxOS needs per-page granularity for guard pages.
pub const PT_4KB_COUNT: usize = 2;

/// Fixed number of PT pages (one per 4KB-mapped PD entry).
/// With 2MB huge pages for everything above 0x400000, the PT footprint
/// is constant regardless of VM memory size.
pub const PT_PAGES: u64 = PT_4KB_COUNT as u64;

/// Fixed end of the page table region.
/// PML4 at 0x1000, PDPT at 0x2000, PD at 0x3000, PT[0] at 0x4000, PT[1] at 0x5000.
/// pt_end = PT_ADDR + PT_PAGES * PAGE_SIZE = 0x4000 + 2 * 0x1000 = 0x6000.
pub const PT_END: u64 = PT_ADDR + PT_PAGES * PAGE_SIZE as u64;

/// 2MB huge page size (PD-level mapping granularity).
pub const HUGE_PAGE_SIZE: u64 = PT_ENTRIES_PER_TABLE as u64 * PAGE_SIZE as u64; // 0x200000

// Compile-time validation: page tables never overlap guest code or GDT
const _: () = assert!(PT_END <= GDT_ADDR);
const _: () = assert!(PT_END <= GUEST_CODE_START);

/// Metrics block header written by the VMM at [`metrics_block_addr`].
///
/// The guest uses this to identify the block, discover the vCPU id,
/// and read timing metadata before the probe payload.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsBlockHeader {
    pub magic: u64,
    pub version: u32,
    pub vcpu_id: u32,
    pub tsc_offset: i64,
    pub host_tsc_khz: u64,
    pub probe_count: u32,
    pub flags: u32,
    pub reserved: [u8; 24],
}

impl MetricsBlockHeader {
    pub fn to_bytes(&self) -> [u8; 64] {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&self.magic.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.version.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.vcpu_id.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.tsc_offset.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.host_tsc_khz.to_le_bytes());
        bytes[32..36].copy_from_slice(&self.probe_count.to_le_bytes());
        bytes[36..40].copy_from_slice(&self.flags.to_le_bytes());
        bytes[40..64].copy_from_slice(&self.reserved);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; 64]) -> Self {
        let magic = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let vcpu_id = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        let tsc_offset = i64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let host_tsc_khz = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        let probe_count = u32::from_le_bytes(bytes[32..36].try_into().unwrap());
        let flags = u32::from_le_bytes(bytes[36..40].try_into().unwrap());
        let mut reserved = [0u8; 24];
        reserved.copy_from_slice(&bytes[40..64]);
        Self {
            magic,
            version,
            vcpu_id,
            tsc_offset,
            host_tsc_khz,
            probe_count,
            flags,
            reserved,
        }
    }
}

/// Probe record stored after [`MetricsBlockHeader`] inside each metrics block.
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsProbe {
    pub probe_id: u16,
    pub tsc: u64,
}

pub const MAX_PROBES_PER_BLOCK: usize =
    (METRICS_BLOCK_SIZE - core::mem::size_of::<MetricsBlockHeader>())
        / core::mem::size_of::<MetricsProbe>();

const _: () = assert!(core::mem::size_of::<MetricsBlockHeader>() == 64);
const _: () = assert!(core::mem::size_of::<MetricsProbe>() == 10);
const _: () = assert!(MAX_PROBES_PER_BLOCK == 403);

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
    /// With the hybrid 2MB/4KB page table scheme, the PT footprint is fixed
    /// (2 PT pages) regardless of memory size. Validation focuses on vCPU
    /// stack fitting between pt_end and STACK_TOP.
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

        // With fixed PT geometry (2MB huge pages), pt_end is constant.
        let pt_pages = PT_PAGES;
        let pt_end = PT_END;

        // GDT overlap check (compile-time assertion covers the static case,
        // but keep runtime check for clarity in error messages)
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
    ///
    /// With fixed PT geometry, this is independent of memory size (as long
    /// as memory >= STACK_TOP).
    pub fn max_vcpus_for_memory(memory_size: u64, vcpu_stack_size: u64) -> usize {
        if memory_size < STACK_TOP {
            return 0;
        }

        let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;
        let required_floor = PT_END + guard_bytes;

        if STACK_TOP <= required_floor {
            return 0;
        }

        let available = STACK_TOP - required_floor;
        let max = available / vcpu_stack_size;
        max.min(MAX_VCPUS as u64) as usize
    }

    /// Minimum memory size required for the given number of vCPUs.
    /// With fixed PT geometry, this is simply STACK_TOP (stacks must be mapped)
    /// as long as the stacks fit between pt_end and STACK_TOP.
    pub fn minimum_memory_for_vcpus(num_vcpus: usize, vcpu_stack_size: u64) -> u64 {
        let total_stack = num_vcpus as u64 * vcpu_stack_size;
        let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;
        let stack_floor = STACK_TOP.saturating_sub(total_stack);
        let required_floor = PT_END + guard_bytes;

        if stack_floor >= required_floor {
            // Stacks fit — minimum memory is STACK_TOP
            STACK_TOP
        } else {
            // Stacks can't fit between PT and STACK_TOP — return sentinel
            MAX_GPA
        }
    }
}

/// Boot info block written by the VMM at [`BOOT_INFO_ADDR`] before guest entry.
///
/// The guest reads this once at boot to discover the actual VM memory size,
/// which determines the heap pool boundary and net region placement.
///
/// Layout (64 bytes, cache-line aligned):
///   [0..8]   memory_size
///   [8..16]  boot_tsc        (written by VMM at boot_internal entry, host TSC domain)
///   [16..24] startup_cycles  (written by guest after it finishes startup)
///   [24..32] vcpu_start_tsc  (written by VMM just before barrier releases into KVM_RUN, host TSC domain)
///   [32..40] phase_entry_tsc  (guest TSC at _start entry, before BSS clear)
///   [40..48] phase_bss_tsc    (guest TSC after BSS clear)
///   [48..56] phase_pgalloc_tsc (guest TSC after page allocator init)
///   [56..64] phase_sched_tsc  (guest TSC after scheduler+net init)
///
/// TSC domain note: boot_tsc and vcpu_start_tsc are both host-domain TSC values.
/// The guest TSC starts at ~0 when KVM_RUN begins (KVM resets vCPU TSC to 0 by default).
/// Guest startup latency in cycles = (vcpu_start_tsc - boot_tsc) + guest_now_tsc
///   where (vcpu_start_tsc - boot_tsc) = host-side setup overhead (ELF load, vCPU setup)
///   and   guest_now_tsc               = guest TSC at measurement point (~= host TSC elapsed since KVM_RUN)
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct BootInfo {
    /// Actual VM memory size in bytes (set by VMM from VmConfig::memory_size).
    pub memory_size: u64,        // [0..8]
    /// Host TSC captured at the very start of boot_internal() (host domain).
    pub boot_tsc: u64,           // [8..16]
    /// TSC delta written by the guest after it finishes startup (host reads this back).
    pub startup_cycles: u64,     // [16..24]
    /// Host TSC captured just before the barrier releases vCPU threads into KVM_RUN (host domain).
    /// Guest TSC is ~0 at this point, so: total_cycles = (vcpu_start_tsc - boot_tsc) + guest_now_tsc
    pub vcpu_start_tsc: u64,     // [24..32]
    // Phase timing probes (guest writes, host reads — all guest TSC domain)
    /// TSC at the very first instruction of _start (before BSS clear).
    /// Measures KVM_RUN entry overhead (VMLAUNCH + initial EPT faults).
    pub phase_entry_tsc: u64,    // [32..40]
    /// TSC after BSS clear completes.
    pub phase_bss_tsc: u64,      // [40..48]
    /// TSC after page allocator init.
    pub phase_pgalloc_tsc: u64,  // [48..56]
    /// TSC after scheduler init + net init + entering main.
    pub phase_sched_tsc: u64,    // [56..64]
}

impl BootInfo {
    pub const fn new(memory_size: u64) -> Self {
        Self {
            memory_size,
            boot_tsc: 0,
            startup_cycles: 0,
            vcpu_start_tsc: 0,
            phase_entry_tsc: 0,
            phase_bss_tsc: 0,
            phase_pgalloc_tsc: 0,
            phase_sched_tsc: 0,
        }
    }

    pub fn to_bytes(&self) -> [u8; 64] {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&self.memory_size.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.boot_tsc.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.startup_cycles.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.vcpu_start_tsc.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.phase_entry_tsc.to_le_bytes());
        bytes[40..48].copy_from_slice(&self.phase_bss_tsc.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.phase_pgalloc_tsc.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.phase_sched_tsc.to_le_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8; 64]) -> Self {
        let memory_size = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let boot_tsc = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let startup_cycles = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let vcpu_start_tsc = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        let phase_entry_tsc = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
        let phase_bss_tsc = u64::from_le_bytes(bytes[40..48].try_into().unwrap());
        let phase_pgalloc_tsc = u64::from_le_bytes(bytes[48..56].try_into().unwrap());
        let phase_sched_tsc = u64::from_le_bytes(bytes[56..64].try_into().unwrap());
        Self {
            memory_size,
            boot_tsc,
            startup_cycles,
            vcpu_start_tsc,
            phase_entry_tsc,
            phase_bss_tsc,
            phase_pgalloc_tsc,
            phase_sched_tsc,
        }
    }
}

// Ensure BootInfo is cache-line sized
const _: () = assert!(core::mem::size_of::<BootInfo>() == 64);
const _: () = assert!(core::mem::align_of::<BootInfo>() == 64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VCPU_STACK_SIZE;

    #[test]
    fn test_pt_end_is_fixed() {
        // With hybrid 2MB/4KB pages, pt_end is always 0x6000 regardless of memory size
        let layout_8mb = MemoryLayout::validate(1, 0x800000, VCPU_STACK_SIZE).unwrap();
        let layout_256mb = MemoryLayout::validate(1, 0x10000000, VCPU_STACK_SIZE).unwrap();
        let layout_1gb = MemoryLayout::validate(1, 0x40000000, VCPU_STACK_SIZE).unwrap();

        assert_eq!(layout_8mb.pt_end, PT_END);
        assert_eq!(layout_256mb.pt_end, PT_END);
        assert_eq!(layout_1gb.pt_end, PT_END);
        assert_eq!(PT_END, 0x6000);
    }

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
    fn test_256mb_memory_validates() {
        // This was the original failure — 256MB required 128 PT pages with 4KB-only,
        // overflowing GUEST_CODE_START. With 2MB huge pages it's fine.
        let layout = MemoryLayout::validate(4, 0x10000000, VCPU_STACK_SIZE).unwrap();
        assert_eq!(layout.pt_end, PT_END); // 0x6000, not 0x84000
        assert!(GUEST_CODE_START > layout.pt_end);
    }

    #[test]
    fn test_1gb_memory_validates() {
        let layout = MemoryLayout::validate(4, 0x40000000, VCPU_STACK_SIZE).unwrap();
        assert_eq!(layout.pt_end, PT_END);
    }

    #[test]
    fn test_64_vcpus_would_collide() {
        // 64 vCPUs: stack_floor = 0x100000 - 64*0x4000 = 0x0 → overlaps PT at 0x6000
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
        // Fixed PT: pt_end = 0x6000, guard = 0x1000
        // available = 0x100000 - 0x7000 = 0xF9000 = 1,019,904 bytes
        // max = 1019904 / 16384 = 62
        assert_eq!(max, 62);
        // Verify 62 works
        assert!(MemoryLayout::validate(62, 0x800000, VCPU_STACK_SIZE).is_ok());
        // Verify 63 fails
        assert!(MemoryLayout::validate(63, 0x800000, VCPU_STACK_SIZE).is_err());
    }

    #[test]
    fn test_max_vcpus_independent_of_memory_size() {
        // With fixed PT geometry, max vCPUs should be the same for any memory >= STACK_TOP
        let max_8mb = MemoryLayout::max_vcpus_for_memory(0x800000, VCPU_STACK_SIZE);
        let max_256mb = MemoryLayout::max_vcpus_for_memory(0x10000000, VCPU_STACK_SIZE);
        let max_1gb = MemoryLayout::max_vcpus_for_memory(0x40000000, VCPU_STACK_SIZE);
        assert_eq!(max_8mb, max_256mb);
        assert_eq!(max_256mb, max_1gb);
    }

    #[test]
    fn test_display_messages_are_actionable() {
        let err = MemoryLayout::validate(64, 0x800000, VCPU_STACK_SIZE).unwrap_err();
        let msg = err.to_string();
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

    #[test]
    fn test_heap_pool_end_scales_with_memory() {
        // 32 MB default → same as HEAP_POOL_END constant
        assert_eq!(heap_pool_end(DEFAULT_VM_MEMORY_SIZE), HEAP_POOL_END);
        // 256 MB
        assert_eq!(heap_pool_end(0x10000000), 0x10000000 - 0x10000);
        // 1 GB
        assert_eq!(heap_pool_end(0x4000_0000), 0x4000_0000 - 0x10000);
    }

    #[test]
    fn test_boot_info_fits_between_pt_and_gdt() {
        assert!(BOOT_INFO_ADDR >= PT_END);
        assert!(BOOT_INFO_ADDR + PAGE_SIZE as u64 <= GDT_ADDR);
    }

    #[test]
    fn test_boot_info_struct_layout() {
        let info = BootInfo::new(0x10000000);
        assert_eq!(info.memory_size, 0x10000000);
        assert_eq!(info.boot_tsc, 0);
        assert_eq!(info.startup_cycles, 0);
        assert_eq!(info.vcpu_start_tsc, 0);
        assert_eq!(info.phase_entry_tsc, 0);
        assert_eq!(info.phase_bss_tsc, 0);
        assert_eq!(info.phase_pgalloc_tsc, 0);
        assert_eq!(info.phase_sched_tsc, 0);
        let bytes = info.to_bytes();
        assert_eq!(
            u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            0x10000000
        );
        assert_eq!(u64::from_le_bytes(bytes[8..16].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[16..24].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[24..32].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[32..40].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[40..48].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[48..56].try_into().unwrap()), 0u64);
        assert_eq!(u64::from_le_bytes(bytes[56..64].try_into().unwrap()), 0u64);
    }

    #[test]
    fn test_boot_info_round_trip() {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&0x2000000u64.to_le_bytes());
        bytes[8..16].copy_from_slice(&0xdeadbeef_cafeu64.to_le_bytes());
        bytes[16..24].copy_from_slice(&12345u64.to_le_bytes());
        bytes[24..32].copy_from_slice(&0xabcd_1234_5678u64.to_le_bytes());
        bytes[32..40].copy_from_slice(&111u64.to_le_bytes());
        bytes[40..48].copy_from_slice(&222u64.to_le_bytes());
        bytes[48..56].copy_from_slice(&333u64.to_le_bytes());
        bytes[56..64].copy_from_slice(&444u64.to_le_bytes());
        let info = BootInfo::from_bytes(&bytes);
        assert_eq!(info.memory_size, 0x2000000);
        assert_eq!(info.boot_tsc, 0xdeadbeef_cafe);
        assert_eq!(info.startup_cycles, 12345);
        assert_eq!(info.vcpu_start_tsc, 0xabcd_1234_5678);
        assert_eq!(info.phase_entry_tsc, 111);
        assert_eq!(info.phase_bss_tsc, 222);
        assert_eq!(info.phase_pgalloc_tsc, 333);
        assert_eq!(info.phase_sched_tsc, 444);
        let out = info.to_bytes();
        assert_eq!(out, bytes);
    }

    #[test]
    fn test_metrics_block_header_round_trip() {
        let header = MetricsBlockHeader {
            magic: METRICS_MAGIC,
            version: METRICS_VERSION,
            vcpu_id: 7,
            tsc_offset: -12345,
            host_tsc_khz: 2_400_000,
            probe_count: MAX_PROBES_PER_BLOCK as u32,
            flags: METRICS_FLAG_SEALED,
            reserved: [0xAB; 24],
        };

        let bytes = header.to_bytes();
        let decoded = MetricsBlockHeader::from_bytes(&bytes);

        assert_eq!(decoded, header);
        assert_eq!(bytes.len(), 64);
        assert_eq!(decoded.magic, METRICS_MAGIC);
        assert_eq!(decoded.version, METRICS_VERSION);
        assert_eq!(decoded.vcpu_id, 7);
        assert_eq!(decoded.tsc_offset, -12345);
        assert_eq!(decoded.host_tsc_khz, 2_400_000);
        assert_eq!(decoded.probe_count as usize, MAX_PROBES_PER_BLOCK);
        assert_eq!(decoded.flags, METRICS_FLAG_SEALED);
        assert_eq!(decoded.reserved, [0xAB; 24]);
    }

    #[test]
    fn test_metrics_block_layout_constants() {
        assert_eq!(MAX_PROBES_PER_BLOCK, 403);
        assert_eq!(metrics_block_addr(0), METRICS_BASE);
        assert_eq!(metrics_block_addr(3), METRICS_BASE + 3 * METRICS_BLOCK_SIZE as u64);
    }

    #[test]
    fn test_max_heap_pages() {
        // For 1 GB: (1GB - 64KB - 4MB) / 4KB
        let expected = (0x4000_0000usize - 0x10000 - 0x400000) / 4096;
        assert_eq!(MAX_HEAP_PAGES, expected);
    }

    #[test]
    fn test_minimum_memory_for_vcpus() {
        // With fixed PT, minimum memory is always STACK_TOP for reasonable vCPU counts
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(1, VCPU_STACK_SIZE),
            STACK_TOP
        );
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(4, VCPU_STACK_SIZE),
            STACK_TOP
        );
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(62, VCPU_STACK_SIZE),
            STACK_TOP
        );
    }
}
