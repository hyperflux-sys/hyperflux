//! Guest physical memory layout for FluxOS VMs.
//!
//! # Memory Map (default 64 MB VM, 4 vCPUs)
//!
//! ```text
//!  Guest Physical Address
//!
//!         0x0000_0000 ┌────────────────────────────────────────────┐
//!                     │ (unmapped / null guard)                    │ 4 KB
//!         0x0000_1000 ├────────────────────────────────────────────┤
//!                     │ PML4  (page map level 4)                   │ 4 KB
//!         0x0000_2000 ├────────────────────────────────────────────┤
//!                     │ PDPT  (page directory pointer table)       │ 4 KB
//!         0x0000_3000 ├────────────────────────────────────────────┤
//!                     │ PD    (page directory)                     │ 4 KB
//!         0x0000_4000 ├────────────────────────────────────────────┤
//!                     │ PT[0] (4KB ptes for 0x00_0000–0x1F_FFFF)   │ 4 KB
//!         0x0000_5000 ├────────────────────────────────────────────┤
//!                     │ PT[1..128] (stack PT pages)                │ 128 × 4 KB
//!         0x0008_5000 ├────────────────────────────────────────────┤ ← PT_END
//!                     │ (mapped, unused)                           │
//!         0x0008_6000 ├────────────────────────────────────────────┤ ← BOOT_INFO_ADDR
//!                     │ BootInfo (memory_size, stack_start, etc.)  │ 4 KB
//!         0x0008_7000 ├────────────────────────────────────────────┤ ← TRANSFER_PROBE_ADDR
//!                     │ Cross-VM transfer probe (benchmarks only)  │ 2 KB
//!         0x0008_7800 ├────────────────────────────────────────────┤ ← runtime_transfer::BASE
//!                     │ Runtime-resume probe (64 vCPUs × 32 B)     │ 2 KB
//!         0x0008_8000 ├────────────────────────────────────────────┤ ← METRICS_BASE
//!                     │ Metrics region (64 × 4 KB blocks)          │
//!                     │ Addresses below are const-computed from    │
//!                     │ VCPU_ARCHITECTURAL_CAP.                    │
//!         0x000C_7FFF ├────────────────────────────────────────────┤ ← end of metrics region
//!         0x000C_8000 ├────────────────────────────────────────────┤ ← GDT_ADDR
//!                     │ GDT (3 entries × 8 B = 24 B)               │
//!                     │                                            │
//!         0x000D_0000 ├────────────────────────────────────────────┤ ← RUNTIME_CAPACITY_BASE
//!                     │ Host-owned runtime-capacity block          │
//!                     │ (stable live-capacity snapshot for guest)  │ 64 B
//!         0x000D_0040 ├────────────────────────────────────────────┤ ← PACKET_TIMER_DEADLINE_BASE
//!                     │ Guest-owned Packet timer deadline          │
//!                     │ (first TCP timer, one per VM)              │ 64 B
//!         0x000D_0080 ├────────────────────────────────────────────┤ ← RUNTIME_PROGRESS_BASE
//!                     │ Host-owned runtime-progress block          │
//!                     │ (guest-visible runtime work sequences)     │ 64 B
//!         0x000D_00C0 ├────────────────────────────────────────────┤ ← RUNTIME_PROGRESS_LANE_BASE
//!                     │ Host-owned lane runtime-progress block     │
//!                     │ (64 vCPU lanes × Packet source sequences)  │ 1600 B
//!         0x000D_0700 ├────────────────────────────────────────────┤
//!                     │          (gap, mapped, unused)             │
//!         0x000D_1000 ├────────────────────────────────────────────┤ ← BOOT_CONFIG_BASE
//!                     │ Boot config region (args/env/blob)         │ 16 KB
//!         0x000D_5000 ├────────────────────────────────────────────┤ ← RUNTIME_YIELD_BASE
//!                     │ Runtime-yield block, guest and host write  │
//!                     │ (64 B header + 64 vCPU lanes × 64 B)       │ 4160 B
//!         0x000D_6040 ├────────────────────────────────────────────┤ ← VCPU_STATS_BASE
//!                     │ Guest-owned statistics (64 vCPUs × 64 B)   │ 4 KB
//!         0x000D_7040 ├────────────────────────────────────────────┤
//!                     │          (gap, mapped, unused)             │
//!         0x000D_8000 ├────────────────────────────────────────────┤ ← HOST_EVENTS_BASE
//!                     │ Events that the host raises and any vCPU   │
//!                     │ takes, one bit each                        │ 64 B
//!         0x000D_8040 ├────────────────────────────────────────────┤ ← FINISHED_CALLS_ADDR
//!                     │ List of file calls that the host finished  │ 64 B
//!         0x000D_8080 ├────────────────────────────────────────────┤ ← NEW_CALLS_ADDR
//!                     │ List of file calls for the host            │ 64 B
//!         0x000D_80C0 ├────────────────────────────────────────────┤
//!                     │          (gap, mapped, unused)             │
//!         0x000E_0000 ├────────────────────────────────────────────┤ ← ATTACHED_DIR_V1_CALL_ADDR
//!                     │ Unused; guests of attached_dir ABI 1 have  │
//!                     │ their request and response here            │ 4 KB
//!         0x000E_1000 ├────────────────────────────────────────────┤
//!                     │          (gap, mapped, unused)             │
//!         0x000F_0000 ├────────────────────────────────────────────┤ ← CONTROL_PLANE_BASE
//!                     │ Per-vCPU control blocks (N × 64 B)         │
//!                     │ (MMIO-based guest <-> host signaling)      │
//!                     ├ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─  ┤
//!                     │ vCPU boot stacks (N × 16 KB, grow ↓)       │
//!                     │ ┌── vCPU 3 ──┐ 0x1F0000 ─ 0x1F4000         │
//!                     │ ┌── vCPU 2 ──┐ 0x1F4000 ─ 0x1F8000         │
//!                     │ ┌── vCPU 1 ──┐ 0x1F8000 ─ 0x1FC000         │
//!                     │ ┌── vCPU 0 ──┐ 0x1FC000 ─ 0x20_0000        │ 16 KB each
//!         0x0020_0000 ├════════════════════════════════════════════╡ ← STACK_TOP = GUEST_CODE_START
//!                     │ FluxOS kernel + app binary (entrypoint)    │
//!                     │ Mapped with 2 MB huge pages (PD[1..B])     │
//!                     │                                            │
//!  binary_end_aligned ├────────────────────────────────────────────┤ ← BootInfo.stack_start
//!                     │ Scheduler stacks (N × 128 KB)              │
//!                     ├ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─  ┤
//!                     │ Thread stack pool (FluxOS runtime)         │
//!                     │  ┌─ 256 KB per thread by default ──────┐   │
//!                     │  │ guard page (4 KB, unmapped at boot) │   │
//!                     │  │ usable stack                        │   │
//!                     │  └─────────────────────────────────────┘   │
//!                     │ Mapped with 4 KB PTEs (PD[B+1..K])         │
//!   stack_pd_boundary ├────────────────────────────────────────────┤ ← heap_pool_start
//!                     │ Heap pool                                  │
//!                     │ (slab allocator: 64/128/256/512/1024 B)    │
//!                     │ Mapped with 2 MB huge pages (PD[K+1..N])   │
//!                     │                                            │
//!    M - net_region_size ├─────────────────────────────────────────┤ ← BootInfo.net_region_base
//!                     │ Dynamic net tail                           │
//!                     │ (2 MB for small normal-MTU Packet VMs;     │
//!                     │  larger when jumbo packet slots require it)│
//!                     │   NetRegionHeader                          │
//!                     │   Device config, status and profile blocks │
//!                     │   Packet lane table + per-lane TX/RX rings │
//!                     │   Packet arena (slot size is in header)    │
//!                     │ See `hyperflux-common/src/net.rs` for the  │
//!                     │ authoritative offsets (NET_*_OFFSET).      │
//!                  M  └────────────────────────────────────────────┘ ← end of guest memory
//! ```
//!
//! `M` = `VmConfig::memory_size`, set by the VMM at VM creation (default 64 MB).
//! The guest reads `BootInfo.net_region_base/size` at boot to discover its heap
//! boundary. Older tests without the explicit flag fall back to the conservative
//! 64-lane max-tail helper.
//! Valid range: `STACK_TOP` (2 MB) ≤ M ≤ `MAX_SUPPORTED_MEMORY` (1 GB).
//!
//! # Paging Scheme (hybrid 4 KB / 2 MB)
//!
//! ```text
//!  PD entry     Range                    Mapping      Why
//!  ────────     ─────────────────────    ─────────    ─────────────────────────────
//!  PD[0]        0x00_0000 – 0x1F_FFFF   4 KB (PT[0])  infra + boot stacks
//!  PD[1..B]     GUEST_CODE_START..       2 MB huge     FluxOS binary (B = binary PD count)
//!               binary_end_aligned
//!  PD[B+1..K]   binary_end_aligned..     4 KB          runtime thread stack pool
//!               stack_pd_boundary
//!  PD[K+1..N]   stack_pd_boundary..      2 MB huge     heap pool
//!               net_region_base
//!  high tail    net_region_base..M       4 KB/struct   net metadata + ring buffers
//! ```
//!
//! PT footprint reserves **1 + 128 pages** at compile time to cover the
//! infrastructure PT and the maximum runtime stack PT fanout.
//! A single PD supports up to 512 × 2 MB = **1 GB** (`MAX_SUPPORTED_MEMORY`).
//!
//! # Concrete Addresses by VM Size
//!
//! Everything below `STACK_TOP` (0x20_0000) is identical across all sizes (infrastructure zone).
//!
//! ```text
//!  M (VmConfig)   Packet lanes   heap_start     net_base       Heap size
//!  ─────────────  ────────────   ───────────    ───────────    ─────────
//!   64 MB          4 lanes       0x0120_0000    0x03E0_0000    44 MB
//!   64 MB         64 lanes       0x0120_0000    0x02E0_0000    28 MB
//!  256 MB          4 lanes       0x0420_0000    0x0FE0_0000   188 MB
//!    1 GB          4 lanes       0x1020_0000    0x3FE0_0000   764 MB
//! ```
//!
//! NOTE: The above are compile-time values assuming no binary loaded.
//! At runtime, `finalize_layout(load_size)` shifts `stack_pd_boundary`
//! to `binary_end_aligned(load_size) + stack_pd_count(M) × 2 MB`, and
//! `heap_pool_start` shifts accordingly. The binary region occupies
//! PD[1..B] and reduces the available heap.

pub const PAGE_SIZE: usize = 4096;
pub const PAGE_SHIFT: usize = 12;

pub const PML4_ADDR: u64 = 0x1_000;
pub const PDPT_ADDR: u64 = 0x2_000;
pub const PD_ADDR: u64 = 0x3_000;
pub const PT_ADDR: u64 = 0x4_000;

/// Boot info page written by the VMM before guest entry.
/// Located in the gap between PT_END (0x85000) and GDT_ADDR (0xC8000).
pub const BOOT_INFO_ADDR: u64 = 0x86_000;

pub const VCPU_ARCHITECTURAL_CAP: usize = 64;
pub const METRICS_BASE: u64 = 0x88_000;
pub const METRICS_BLOCK_SIZE: usize = 0x1000;
pub const METRICS_MAGIC: u64 = 0x4846_5F4D_4554_5249;
pub const METRICS_VERSION: u32 = 2;
pub const METRICS_FLAG_SEALED: u32 = 1;

const METRICS_REGION_END: u64 =
    METRICS_BASE + (VCPU_ARCHITECTURAL_CAP as u64 * METRICS_BLOCK_SIZE as u64);

pub const GDT_ADDR: u64 = METRICS_REGION_END;
pub const GDT_ENTRIES: usize = 3;
pub const GDT_SIZE: usize = GDT_ENTRIES * 8;
pub const BOOT_CONFIG_BASE: u64 = 0x0D_1000;
pub const BOOT_CONFIG_SIZE: usize = 16 * 1024;
pub const BOOT_CONFIG_MAGIC: u32 = 0x4846_4347; // "HFCG"
pub const BOOT_CONFIG_VERSION: u16 = 1;
pub const BOOT_INFO_FLAG_HAS_BOOT_CONFIG: u32 = 1;
pub const BOOT_INFO_FLAG_HAS_NET_LAYOUT: u32 = 1 << 1;
/// VMM one-time boot assertion that `[BootInfo.stack_start,
/// BootInfo.stack_pd_boundary)` is zero-filled before FluxOS stack allocation.
///
/// FluxOS may consume this during early boot only. Guest apps can mutate
/// guest-visible BootInfo memory after boot, so this flag must not be reread
/// for later scheduler reentry or reset decisions.
pub const BOOT_INFO_FLAG_STACK_POOL_CLEAN: u32 = 1 << 2;
/// VMM one-time boot assertion that the dynamic network region was initialized
/// according to the shared ABI before FluxOS networking starts.
///
/// FluxOS may consume this during early boot only. Guest apps can mutate both
/// BootInfo and guest-visible network metadata after boot, so this flag proves
/// only the pre-entry VMM initialization state.
pub const BOOT_INFO_FLAG_NET_REGION_HOST_INIT: u32 = 1 << 3;

pub const GUEST_PHYS_START: u64 = 0x0;
pub const GUEST_CODE_START: u64 = STACK_TOP;
/// Guest/host supported vCPU cap for the current FluxOS ABI.
pub const MAX_SUPPORTED_VCPUS: usize = {
    let layout_max = max_vcpus_for_default_layout();
    if VCPU_ARCHITECTURAL_CAP <= layout_max {
        VCPU_ARCHITECTURAL_CAP
    } else {
        layout_max
    }
};

pub const STACK_SIZE: u64 = crate::control::VCPU_BOOT_STACK_SIZE;
pub const STACK_TOP: u64 = 0x200_000;
pub const STACK_BASE: u64 = STACK_TOP - STACK_SIZE;
pub const MAX_GPA: u64 = 0x0000_000f_ffff_ffff;
/// Physical layout ceiling retained for geometry/headroom checks.
pub const MAX_VCPUS: usize = 256;

/// Default VM memory size for FluxOS guests (64MB).
///
/// Packet networking uses a topology-derived dynamic tail. The default remains
/// 64 MiB so small-lane Packet guests have a useful heap while 64-lane stress
/// guests still fit the conservative max tail.
pub const DEFAULT_VM_MEMORY_SIZE: u64 = 0x4_000_000;
/// Maximum supported VM memory size (1 GB).
/// Limited by single PD with 512 × 2MB huge page entries.
pub const MAX_SUPPORTED_MEMORY: u64 = 0x4000_0000;

pub const STACK_FRACTION: usize = 4;
pub const MAX_STACK_PT_PAGES: usize =
    MAX_SUPPORTED_MEMORY as usize / STACK_FRACTION / HUGE_PAGE_SIZE as usize;

pub const fn stack_pd_count(memory_size: u64) -> usize {
    let count = memory_size / (STACK_FRACTION as u64 * HUGE_PAGE_SIZE);
    let count = if count == 0 { 1 } else { count };
    let max = MAX_STACK_PT_PAGES as u64;
    if count > max {
        max as usize
    } else {
        count as usize
    }
}

pub const fn stack_pd_boundary(memory_size: u64) -> u64 {
    STACK_TOP + stack_pd_count(memory_size) as u64 * HUGE_PAGE_SIZE
}

pub const fn net_region_base(memory_size: u64) -> u64 {
    memory_size.saturating_sub(crate::net::NET_REGION_MAX_SIZE)
}

pub const fn net_region_base_for_size(memory_size: u64, net_region_size: u64) -> u64 {
    memory_size - net_region_size
}

/// Returns the runtime heap pool start address (= stack_pd_boundary).
/// This is where stacks end and heap begins.
#[inline]
pub const fn heap_pool_start(memory_size: u64) -> usize {
    stack_pd_boundary(memory_size) as usize
}

/// Compute the heap pool end address for a given VM memory size.
/// The heap ends at the net region base.
#[inline]
pub const fn heap_pool_end(memory_size: u64) -> usize {
    net_region_base(memory_size) as usize
}

#[inline]
pub const fn heap_pool_end_for_net(memory_size: u64, net_region_size: u64) -> usize {
    net_region_base_for_size(memory_size, net_region_size) as usize
}

/// Maximum number of heap pages that can exist for MAX_SUPPORTED_MEMORY.
/// Used to size the page allocator bitmap statically; this is an over-estimate
/// once the guest binary occupies PD[1..B].
pub const MAX_HEAP_PAGES: usize = {
    let max_boundary = STACK_TOP as usize + MAX_STACK_PT_PAGES * HUGE_PAGE_SIZE as usize;
    (heap_pool_end_for_net(MAX_SUPPORTED_MEMORY, crate::net::NET_REGION_MIN_SIZE) - max_boundary)
        / PAGE_SIZE
};

// Compile-time validation of memory layout invariants
const _: () = assert!(PT_PAGES == 129);
const _: () = assert!(MAX_STACK_PT_PAGES == 128);
const _: () = assert!(STACK_TOP == 0x20_0000);
const _: () = assert!(GUEST_CODE_START == STACK_TOP);
const _: () = assert!(heap_pool_start(DEFAULT_VM_MEMORY_SIZE) > STACK_TOP as usize);
const _: () =
    assert!(heap_pool_end(DEFAULT_VM_MEMORY_SIZE) > heap_pool_start(DEFAULT_VM_MEMORY_SIZE));
const _: () = assert!(
    net_region_base(DEFAULT_VM_MEMORY_SIZE) + crate::net::NET_REGION_MAX_SIZE
        == DEFAULT_VM_MEMORY_SIZE
);
// Boot info page fits in the gap between PT_END and GDT_ADDR
const _: () = assert!(BOOT_INFO_ADDR >= PT_END);
const _: () = assert!(BOOT_INFO_ADDR + PAGE_SIZE as u64 <= GDT_ADDR);
// The two transfer probes share the page between BootInfo and the metrics.
const _: () =
    assert!(crate::transfer_probe::TRANSFER_PROBE_ADDR >= BOOT_INFO_ADDR + PAGE_SIZE as u64);
const _: () = assert!(
    crate::transfer_probe::TRANSFER_PROBE_ADDR
        + size_of::<crate::transfer_probe::TransferProbe>() as u64
        <= crate::runtime_transfer::BASE
);
const _: () = assert!(crate::runtime_transfer::address(MAX_SUPPORTED_VCPUS) <= METRICS_BASE);
const _: () = assert!(METRICS_REGION_END == GDT_ADDR);
const _: () = assert!(GDT_ADDR + GDT_SIZE as u64 <= BOOT_CONFIG_BASE);
const _: () = assert!(crate::control::RUNTIME_CAPACITY_BASE >= GDT_ADDR + GDT_SIZE as u64);
const _: () = assert!(crate::control::RUNTIME_CAPACITY_BASE + PAGE_SIZE as u64 <= BOOT_CONFIG_BASE);
const _: () = assert!(
    crate::control::PACKET_TIMER_DEADLINE_BASE
        == crate::control::RUNTIME_CAPACITY_BASE
            + crate::control::RUNTIME_CAPACITY_BLOCK_SIZE as u64
);
const _: () = assert!(
    crate::control::PACKET_TIMER_DEADLINE_BASE
        + crate::control::PACKET_TIMER_DEADLINE_BLOCK_SIZE as u64
        == crate::control::RUNTIME_PROGRESS_BASE
);
const _: () = assert!(
    crate::control::RUNTIME_PROGRESS_BASE + crate::control::RUNTIME_PROGRESS_BLOCK_SIZE as u64
        == crate::control::RUNTIME_PROGRESS_LANE_BASE
);
const _: () = assert!(
    crate::control::RUNTIME_PROGRESS_LANE_BASE
        + crate::control::RUNTIME_PROGRESS_LANE_BLOCK_SIZE as u64
        <= BOOT_CONFIG_BASE
);
const _: () = assert!(MAX_SUPPORTED_VCPUS <= crate::control::RUNTIME_YIELD_LANE_COUNT);
// Update the memory map above when one of these addresses changes.
const _: () = assert!(crate::control::RUNTIME_YIELD_BASE == 0x000D_5000);
const _: () = assert!(crate::control::CONTROL_PLANE_BASE == 0x000F_0000);
const _: () = assert!(crate::control::RUNTIME_YIELD_BASE.is_multiple_of(64));
const _: () = assert!(
    crate::control::RUNTIME_YIELD_BASE + crate::control::RUNTIME_YIELD_BLOCK_SIZE as u64
        == crate::control::VCPU_STATS_BASE
);
const _: () = assert!(crate::control::VCPU_STATS_BASE == 0x000D_6040);
const _: () = assert!(
    crate::control::vcpu_stats_addr(crate::control::VCPU_STATS_COUNT)
        <= crate::host_events::HOST_EVENTS_BASE
);
const _: () = assert!(crate::host_events::HOST_EVENTS_BASE == 0x000D_8000);
const _: () = assert!(
    crate::host_events::HOST_EVENTS_BASE + size_of::<crate::host_events::HostEvents>() as u64
        <= crate::attached_dir::FINISHED_CALLS_ADDR
);
const _: () = assert!(MAX_SUPPORTED_VCPUS <= crate::control::VCPU_STATS_COUNT);
const _: () = assert!(
    crate::attached_dir::NEW_CALLS_ADDR + size_of::<crate::attached_dir::CallList>() as u64
        <= crate::attached_dir::ATTACHED_DIR_V1_CALL_ADDR
);
const _: () = assert!(
    crate::attached_dir::ATTACHED_DIR_V1_CALL_ADDR + PAGE_SIZE as u64
        <= crate::control::CONTROL_PLANE_BASE
);
const _: () = assert!(max_vcpus_for_default_layout() >= 64);
const _: () = assert!(max_vcpus_for_default_layout() >= VCPU_ARCHITECTURAL_CAP);
const _: () = assert!(
    (crate::control::CONTROL_PLANE_BASE + 64 * crate::control::CONTROL_BLOCK_SIZE as u64)
        < STACK_TOP - 64 * crate::control::VCPU_BOOT_STACK_SIZE
);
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
/// PD[0] covers the fixed 2MB infrastructure region.
pub const PT_4KB_COUNT: usize = 1;

/// Fixed number of PT pages reserved for infrastructure plus the worst-case
/// runtime stack fanout.
pub const PT_PAGES: u64 = 1 + MAX_STACK_PT_PAGES as u64;

/// Fixed end of the page table region.
/// pt_end = PT_ADDR + PT_PAGES * PAGE_SIZE = 0x4000 + 129 * 0x1000 = 0x85000.
pub const PT_END: u64 = PT_ADDR + PT_PAGES * PAGE_SIZE as u64;

pub const fn stack_pt_index(stack_pd_idx: usize) -> u64 {
    PT_ADDR + (1 + stack_pd_idx as u64) * PAGE_SIZE as u64
}

pub const fn max_vcpus_for_default_layout() -> usize {
    let guard_bytes = STACK_GUARD_PAGES * PAGE_SIZE as u64;
    let required_floor = PT_END + guard_bytes;
    let max_from_stacks_vs_pt = if STACK_TOP <= required_floor {
        0
    } else {
        (STACK_TOP - required_floor) / crate::control::VCPU_BOOT_STACK_SIZE
    };
    let max_from_cp = (STACK_TOP - crate::control::CONTROL_PLANE_BASE)
        / (crate::control::VCPU_BOOT_STACK_SIZE + crate::control::CONTROL_BLOCK_SIZE as u64);
    let max = if max_from_stacks_vs_pt < max_from_cp {
        max_from_stacks_vs_pt
    } else {
        max_from_cp
    };

    if max > MAX_VCPUS as u64 {
        MAX_VCPUS
    } else {
        max as usize
    }
}

/// 2MB huge page size (PD-level mapping granularity).
pub const HUGE_PAGE_SIZE: u64 = PT_ENTRIES_PER_TABLE as u64 * PAGE_SIZE as u64; // 0x200000

// Compile-time validation: page tables never overlap guest code or GDT
const _: () = assert!(PT_END <= GDT_ADDR);
const _: () = assert!(PT_END <= GUEST_CODE_START);

/// Compute the 2MB-aligned end address of the binary region.
///
/// The binary is loaded at `GUEST_CODE_START` (= `STACK_TOP` = 0x200000).
/// This returns the first 2MB-aligned address after the binary ends,
/// which is where the thread stack pool starts.
///
/// - `load_size == 0`: returns `GUEST_CODE_START` (no binary, 0 binary PDs)
/// - `load_size > 0`: rounds up to the next 2MB boundary
pub const fn binary_end_aligned(load_size: u64) -> u64 {
    let end = GUEST_CODE_START + load_size;
    (end + HUGE_PAGE_SIZE - 1) & !(HUGE_PAGE_SIZE - 1)
}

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
    /// Reserved bytes for future metrics-block expansion.
    /// Boot timing is no longer exported through the guest metrics header.
    pub reserved: [u8; 24],
}

impl MetricsBlockHeader {
    pub const BYTE_LEN: usize = core::mem::size_of::<Self>();
    pub const MAGIC_OFFSET: usize = core::mem::offset_of!(Self, magic);
    pub const MAGIC_END: usize = Self::MAGIC_OFFSET + core::mem::size_of::<u64>();
    pub const VERSION_OFFSET: usize = core::mem::offset_of!(Self, version);
    pub const VERSION_END: usize = Self::VERSION_OFFSET + core::mem::size_of::<u32>();
    pub const VCPU_ID_OFFSET: usize = core::mem::offset_of!(Self, vcpu_id);
    pub const VCPU_ID_END: usize = Self::VCPU_ID_OFFSET + core::mem::size_of::<u32>();
    pub const TSC_OFFSET_OFFSET: usize = core::mem::offset_of!(Self, tsc_offset);
    pub const TSC_OFFSET_END: usize = Self::TSC_OFFSET_OFFSET + core::mem::size_of::<i64>();
    pub const HOST_TSC_KHZ_OFFSET: usize = core::mem::offset_of!(Self, host_tsc_khz);
    pub const HOST_TSC_KHZ_END: usize = Self::HOST_TSC_KHZ_OFFSET + core::mem::size_of::<u64>();
    pub const PROBE_COUNT_OFFSET: usize = core::mem::offset_of!(Self, probe_count);
    pub const PROBE_COUNT_END: usize = Self::PROBE_COUNT_OFFSET + core::mem::size_of::<u32>();
    pub const FLAGS_OFFSET: usize = core::mem::offset_of!(Self, flags);
    pub const FLAGS_END: usize = Self::FLAGS_OFFSET + core::mem::size_of::<u32>();
    pub const RESERVED_OFFSET: usize = core::mem::offset_of!(Self, reserved);
    pub const RESERVED_END: usize = Self::RESERVED_OFFSET + core::mem::size_of::<[u8; 24]>();
    pub const PROBE_AREA_OFFSET: usize = Self::BYTE_LEN;

    #[inline]
    pub const fn probe_offset(index: usize) -> usize {
        Self::PROBE_AREA_OFFSET + index * MetricsProbe::BYTE_LEN
    }

    pub fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
        let mut bytes = [0u8; Self::BYTE_LEN];
        bytes[Self::MAGIC_OFFSET..Self::MAGIC_END].copy_from_slice(&self.magic.to_le_bytes());
        bytes[Self::VERSION_OFFSET..Self::VERSION_END].copy_from_slice(&self.version.to_le_bytes());
        bytes[Self::VCPU_ID_OFFSET..Self::VCPU_ID_END].copy_from_slice(&self.vcpu_id.to_le_bytes());
        bytes[Self::TSC_OFFSET_OFFSET..Self::TSC_OFFSET_END]
            .copy_from_slice(&self.tsc_offset.to_le_bytes());
        bytes[Self::HOST_TSC_KHZ_OFFSET..Self::HOST_TSC_KHZ_END]
            .copy_from_slice(&self.host_tsc_khz.to_le_bytes());
        bytes[Self::PROBE_COUNT_OFFSET..Self::PROBE_COUNT_END]
            .copy_from_slice(&self.probe_count.to_le_bytes());
        bytes[Self::FLAGS_OFFSET..Self::FLAGS_END].copy_from_slice(&self.flags.to_le_bytes());
        bytes[Self::RESERVED_OFFSET..Self::RESERVED_END].copy_from_slice(&self.reserved);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; Self::BYTE_LEN]) -> Self {
        let magic = u64::from_le_bytes(
            bytes[Self::MAGIC_OFFSET..Self::MAGIC_END]
                .try_into()
                .unwrap(),
        );
        let version = u32::from_le_bytes(
            bytes[Self::VERSION_OFFSET..Self::VERSION_END]
                .try_into()
                .unwrap(),
        );
        let vcpu_id = u32::from_le_bytes(
            bytes[Self::VCPU_ID_OFFSET..Self::VCPU_ID_END]
                .try_into()
                .unwrap(),
        );
        let tsc_offset = i64::from_le_bytes(
            bytes[Self::TSC_OFFSET_OFFSET..Self::TSC_OFFSET_END]
                .try_into()
                .unwrap(),
        );
        let host_tsc_khz = u64::from_le_bytes(
            bytes[Self::HOST_TSC_KHZ_OFFSET..Self::HOST_TSC_KHZ_END]
                .try_into()
                .unwrap(),
        );
        let probe_count = u32::from_le_bytes(
            bytes[Self::PROBE_COUNT_OFFSET..Self::PROBE_COUNT_END]
                .try_into()
                .unwrap(),
        );
        let flags = u32::from_le_bytes(
            bytes[Self::FLAGS_OFFSET..Self::FLAGS_END]
                .try_into()
                .unwrap(),
        );
        let mut reserved = [0u8; 24];
        reserved.copy_from_slice(&bytes[Self::RESERVED_OFFSET..Self::RESERVED_END]);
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

impl MetricsProbe {
    pub const BYTE_LEN: usize = core::mem::size_of::<Self>();
    pub const PROBE_ID_OFFSET: usize = core::mem::offset_of!(Self, probe_id);
    pub const PROBE_ID_END: usize = Self::PROBE_ID_OFFSET + core::mem::size_of::<u16>();
    pub const TSC_OFFSET: usize = core::mem::offset_of!(Self, tsc);
    pub const TSC_END: usize = Self::TSC_OFFSET + core::mem::size_of::<u64>();
}

pub const MAX_PROBES_PER_BLOCK: usize =
    (METRICS_BLOCK_SIZE - MetricsBlockHeader::BYTE_LEN) / MetricsProbe::BYTE_LEN;

const _: () = assert!(MetricsBlockHeader::BYTE_LEN == 64);
const _: () = assert!(MetricsBlockHeader::PROBE_COUNT_OFFSET == 32);
const _: () = assert!(MetricsBlockHeader::FLAGS_OFFSET == 36);
const _: () = assert!(MetricsBlockHeader::PROBE_AREA_OFFSET == 64);
const _: () = assert!(MetricsProbe::BYTE_LEN == 10);
const _: () = assert!(MetricsProbe::TSC_OFFSET == 2);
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
/// 0x200000         STACK_TOP (top of vCPU 0's stack)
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
    /// Requested more vCPUs than the current supported cap.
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
        if num_vcpus > MAX_SUPPORTED_VCPUS {
            return Err(MemoryLayoutError::TooManyVcpus {
                requested: num_vcpus,
                max: MAX_SUPPORTED_VCPUS,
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

        let control_plane_end = crate::control::CONTROL_PLANE_BASE
            + num_vcpus as u64 * crate::control::CONTROL_BLOCK_SIZE as u64;

        if stack_floor < control_plane_end {
            return Err(MemoryLayoutError::StackControlPlaneOverlap {
                control_plane_end,
                stack_floor,
                num_vcpus,
            });
        }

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
        let max_from_stacks_vs_pt = available / vcpu_stack_size;
        let max_from_cp = (STACK_TOP - crate::control::CONTROL_PLANE_BASE)
            / (vcpu_stack_size + crate::control::CONTROL_BLOCK_SIZE as u64);
        let max = max_from_stacks_vs_pt.min(max_from_cp);
        max.min(MAX_SUPPORTED_VCPUS as u64) as usize
    }

    /// Minimum memory size required for the given number of vCPUs.
    /// With fixed PT geometry, this is simply STACK_TOP (stacks must be mapped)
    /// as long as the stacks fit between pt_end and STACK_TOP.
    pub fn minimum_memory_for_vcpus(num_vcpus: usize, vcpu_stack_size: u64) -> u64 {
        if num_vcpus > MAX_SUPPORTED_VCPUS {
            return MAX_GPA;
        }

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

/// Boot config region written by the VMM at [`BOOT_CONFIG_BASE`] before guest entry.
///
/// The guest reads this immutable region at runtime to expose `args()`,
/// `env()`, and a raw config blob.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootConfigHeader {
    pub magic: u32,
    pub version: u16,
    pub flags: u16,
    pub argc: u32,
    pub envc: u32,
    pub argv_offset: u32,
    pub env_offset: u32,
    pub string_pool_offset: u32,
    pub blob_offset: u32,
    pub blob_len: u32,
    pub reserved: [u8; 28],
}

impl BootConfigHeader {
    pub const BYTE_LEN: usize = 64;

    pub const fn empty() -> Self {
        Self {
            magic: BOOT_CONFIG_MAGIC,
            version: BOOT_CONFIG_VERSION,
            flags: 0,
            argc: 0,
            envc: 0,
            argv_offset: Self::BYTE_LEN as u32,
            env_offset: Self::BYTE_LEN as u32,
            string_pool_offset: Self::BYTE_LEN as u32,
            blob_offset: Self::BYTE_LEN as u32,
            blob_len: 0,
            reserved: [0; 28],
        }
    }

    pub fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
        let mut bytes = [0u8; Self::BYTE_LEN];
        bytes[0..4].copy_from_slice(&self.magic.to_le_bytes());
        bytes[4..6].copy_from_slice(&self.version.to_le_bytes());
        bytes[6..8].copy_from_slice(&self.flags.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.argc.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.envc.to_le_bytes());
        bytes[16..20].copy_from_slice(&self.argv_offset.to_le_bytes());
        bytes[20..24].copy_from_slice(&self.env_offset.to_le_bytes());
        bytes[24..28].copy_from_slice(&self.string_pool_offset.to_le_bytes());
        bytes[28..32].copy_from_slice(&self.blob_offset.to_le_bytes());
        bytes[32..36].copy_from_slice(&self.blob_len.to_le_bytes());
        bytes[36..64].copy_from_slice(&self.reserved);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; Self::BYTE_LEN]) -> Self {
        let mut reserved = [0u8; 28];
        reserved.copy_from_slice(&bytes[36..64]);
        Self {
            magic: u32::from_le_bytes(bytes[0..4].try_into().unwrap()),
            version: u16::from_le_bytes(bytes[4..6].try_into().unwrap()),
            flags: u16::from_le_bytes(bytes[6..8].try_into().unwrap()),
            argc: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
            envc: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
            argv_offset: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
            env_offset: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
            string_pool_offset: u32::from_le_bytes(bytes[24..28].try_into().unwrap()),
            blob_offset: u32::from_le_bytes(bytes[28..32].try_into().unwrap()),
            blob_len: u32::from_le_bytes(bytes[32..36].try_into().unwrap()),
            reserved,
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootConfigArgEntry {
    pub offset: u32,
    pub len: u32,
}

impl BootConfigArgEntry {
    pub const BYTE_LEN: usize = 8;

    pub fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
        let mut bytes = [0u8; Self::BYTE_LEN];
        bytes[0..4].copy_from_slice(&self.offset.to_le_bytes());
        bytes[4..8].copy_from_slice(&self.len.to_le_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8; Self::BYTE_LEN]) -> Self {
        Self {
            offset: u32::from_le_bytes(bytes[0..4].try_into().unwrap()),
            len: u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootConfigEnvEntry {
    pub key_offset: u32,
    pub key_len: u32,
    pub value_offset: u32,
    pub value_len: u32,
}

impl BootConfigEnvEntry {
    pub const BYTE_LEN: usize = 16;

    pub fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
        let mut bytes = [0u8; Self::BYTE_LEN];
        bytes[0..4].copy_from_slice(&self.key_offset.to_le_bytes());
        bytes[4..8].copy_from_slice(&self.key_len.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.value_offset.to_le_bytes());
        bytes[12..16].copy_from_slice(&self.value_len.to_le_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8; Self::BYTE_LEN]) -> Self {
        Self {
            key_offset: u32::from_le_bytes(bytes[0..4].try_into().unwrap()),
            key_len: u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            value_offset: u32::from_le_bytes(bytes[8..12].try_into().unwrap()),
            value_len: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        }
    }
}

const _: () = assert!(core::mem::size_of::<BootConfigHeader>() == 64);
const _: () = assert!(core::mem::align_of::<BootConfigHeader>() == 64);

/// Boot info block written by the VMM at [`BOOT_INFO_ADDR`] before guest entry.
///
/// The guest reads this once at boot to discover the actual VM memory size,
/// which determines the heap pool boundary and net region placement.
///
/// Layout (64 bytes, cache-line aligned):
///   [0..8]   memory_size
///   [8..10]  num_vcpus
///   [10..16] pad
///   [16..24] stack_pd_boundary
///   [24..32] stack_start
///   [32..40] config_base
///   [40..44] config_len
///   [44..48] flags
///   [48..56] net_region_base
///   [56..64] net_region_size
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootInfo {
    /// Actual VM memory size in bytes (set by VMM from VmConfig::memory_size).
    pub memory_size: u64,
    pub num_vcpus: u16,
    pub _pad: [u8; 6],
    pub stack_pd_boundary: u64,
    pub stack_start: u64,
    pub config_base: u64,
    pub config_len: u32,
    pub flags: u32,
    pub net_region_base: u64,
    pub net_region_size: u64,
}

impl BootInfo {
    pub const fn new(
        memory_size: u64,
        num_vcpus: u16,
        stack_pd_boundary: u64,
        stack_start: u64,
        config_base: u64,
        config_len: u32,
        flags: u32,
    ) -> Self {
        Self {
            memory_size,
            num_vcpus,
            _pad: [0; 6],
            stack_pd_boundary,
            stack_start,
            config_base,
            config_len,
            flags,
            net_region_base: 0,
            net_region_size: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub const fn new_with_net_layout(
        memory_size: u64,
        num_vcpus: u16,
        stack_pd_boundary: u64,
        stack_start: u64,
        config_base: u64,
        config_len: u32,
        flags: u32,
        net_region_base: u64,
        net_region_size: u64,
    ) -> Self {
        Self {
            memory_size,
            num_vcpus,
            _pad: [0; 6],
            stack_pd_boundary,
            stack_start,
            config_base,
            config_len,
            flags: flags | BOOT_INFO_FLAG_HAS_NET_LAYOUT,
            net_region_base,
            net_region_size,
        }
    }

    pub fn to_bytes(&self) -> [u8; 64] {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&self.memory_size.to_le_bytes());
        bytes[8..10].copy_from_slice(&self.num_vcpus.to_le_bytes());
        bytes[10..16].copy_from_slice(&self._pad);
        bytes[16..24].copy_from_slice(&self.stack_pd_boundary.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.stack_start.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.config_base.to_le_bytes());
        bytes[40..44].copy_from_slice(&self.config_len.to_le_bytes());
        bytes[44..48].copy_from_slice(&self.flags.to_le_bytes());
        bytes[48..56].copy_from_slice(&self.net_region_base.to_le_bytes());
        bytes[56..64].copy_from_slice(&self.net_region_size.to_le_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8; 64]) -> Self {
        let memory_size = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let num_vcpus = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
        let mut pad = [0u8; 6];
        pad.copy_from_slice(&bytes[10..16]);
        let stack_pd_boundary = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let stack_start = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        let config_base = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
        let config_len = u32::from_le_bytes(bytes[40..44].try_into().unwrap());
        let flags = u32::from_le_bytes(bytes[44..48].try_into().unwrap());
        let net_region_base = u64::from_le_bytes(bytes[48..56].try_into().unwrap());
        let net_region_size = u64::from_le_bytes(bytes[56..64].try_into().unwrap());
        Self {
            memory_size,
            num_vcpus,
            _pad: pad,
            stack_pd_boundary,
            stack_start,
            config_base,
            config_len,
            flags,
            net_region_base,
            net_region_size,
        }
    }
}

// Ensure BootInfo is cache-line sized
const _: () = assert!(core::mem::size_of::<BootInfo>() == 64);
const _: () = assert!(core::mem::align_of::<BootInfo>() == 64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VCPU_BOOT_STACK_SIZE;

    #[test]
    fn test_pt_end_is_fixed() {
        let layout_8mb = MemoryLayout::validate(1, 0x800000, VCPU_BOOT_STACK_SIZE).unwrap();
        let layout_256mb = MemoryLayout::validate(1, 0x10000000, VCPU_BOOT_STACK_SIZE).unwrap();
        let layout_1gb = MemoryLayout::validate(1, 0x40000000, VCPU_BOOT_STACK_SIZE).unwrap();

        assert_eq!(layout_8mb.pt_end, PT_END);
        assert_eq!(layout_256mb.pt_end, PT_END);
        assert_eq!(layout_1gb.pt_end, PT_END);
        assert_eq!(PT_END, 0x85000);
    }

    #[test]
    fn test_single_vcpu_8mb() {
        let layout = MemoryLayout::validate(1, 0x800000, VCPU_BOOT_STACK_SIZE).unwrap();
        assert_eq!(layout.num_vcpus, 1);
        assert!(layout.stack_floor > layout.pt_end);
        assert!(layout.guard_gap >= PAGE_SIZE as u64);
    }

    #[test]
    fn test_four_vcpus_8mb() {
        let layout = MemoryLayout::validate(4, 0x800000, VCPU_BOOT_STACK_SIZE).unwrap();
        assert_eq!(layout.num_vcpus, 4);
        assert_eq!(layout.stack_floor, STACK_TOP - 4 * VCPU_BOOT_STACK_SIZE);
        assert!(layout.stack_floor > layout.pt_end);
    }

    #[test]
    fn test_256mb_memory_validates() {
        // With 4 KB pages only, 256 MB would need 128 PT pages and overflow
        // GUEST_CODE_START. 2 MB huge pages keep the page tables small.
        let layout = MemoryLayout::validate(4, 0x10000000, VCPU_BOOT_STACK_SIZE).unwrap();
        assert_eq!(layout.pt_end, PT_END);
        assert!(GUEST_CODE_START > layout.pt_end);
    }

    #[test]
    fn test_1gb_memory_validates() {
        let layout = MemoryLayout::validate(4, 0x40000000, VCPU_BOOT_STACK_SIZE).unwrap();
        assert_eq!(layout.pt_end, PT_END);
    }

    #[test]
    fn test_64_vcpus_now_validate() {
        let layout = MemoryLayout::validate(64, 0x800000, VCPU_BOOT_STACK_SIZE).unwrap();
        assert_eq!(layout.num_vcpus, 64);
    }

    #[test]
    fn test_zero_vcpus() {
        let result = MemoryLayout::validate(0, 0x800000, VCPU_BOOT_STACK_SIZE);
        assert!(matches!(result.unwrap_err(), MemoryLayoutError::ZeroVcpus));
    }

    #[test]
    fn test_too_many_vcpus() {
        let result =
            MemoryLayout::validate(MAX_SUPPORTED_VCPUS + 1, 0x800000, VCPU_BOOT_STACK_SIZE);
        assert!(matches!(
            result.unwrap_err(),
            MemoryLayoutError::TooManyVcpus {
                requested,
                max
            }
            if requested == MAX_SUPPORTED_VCPUS + 1 && max == MAX_SUPPORTED_VCPUS
        ));
    }

    #[test]
    fn test_memory_too_small() {
        let result = MemoryLayout::validate(1, 0x80000, VCPU_BOOT_STACK_SIZE);
        assert!(matches!(
            result.unwrap_err(),
            MemoryLayoutError::MemoryBelowStackTop { .. }
        ));
    }

    #[test]
    fn test_max_vcpus_for_8mb() {
        let max = MemoryLayout::max_vcpus_for_memory(0x800000, VCPU_BOOT_STACK_SIZE);
        assert_eq!(max, MAX_SUPPORTED_VCPUS);
    }

    #[test]
    fn test_64_vcpus_is_valid_boundary() {
        assert!(MemoryLayout::validate(64, DEFAULT_VM_MEMORY_SIZE, VCPU_BOOT_STACK_SIZE).is_ok());
    }

    #[test]
    fn test_max_vcpus_independent_of_memory_size() {
        // With fixed PT geometry, max vCPUs should be the same for any memory >= STACK_TOP
        let max_8mb = MemoryLayout::max_vcpus_for_memory(0x800000, VCPU_BOOT_STACK_SIZE);
        let max_256mb = MemoryLayout::max_vcpus_for_memory(0x10000000, VCPU_BOOT_STACK_SIZE);
        let max_1gb = MemoryLayout::max_vcpus_for_memory(0x40000000, VCPU_BOOT_STACK_SIZE);
        assert_eq!(max_8mb, max_256mb);
        assert_eq!(max_256mb, max_1gb);
    }

    #[test]
    fn test_stack_control_plane_overlap_detected() {
        assert!(matches!(
            MemoryLayout::validate(
                MAX_SUPPORTED_VCPUS + 1,
                DEFAULT_VM_MEMORY_SIZE,
                VCPU_BOOT_STACK_SIZE
            ),
            Err(MemoryLayoutError::TooManyVcpus { .. })
        ));
    }

    #[test]
    fn test_64_vcpus_passes_validation() {
        assert!(MemoryLayout::validate(64, DEFAULT_VM_MEMORY_SIZE, VCPU_BOOT_STACK_SIZE).is_ok());
    }

    #[test]
    fn test_max_vcpus_for_default_layout_is_gte_64() {
        assert!(max_vcpus_for_default_layout() >= 64);
    }

    #[test]
    fn test_max_vcpus_for_memory_accounts_for_control_plane() {
        assert_eq!(
            MemoryLayout::max_vcpus_for_memory(DEFAULT_VM_MEMORY_SIZE, VCPU_BOOT_STACK_SIZE,),
            MAX_SUPPORTED_VCPUS
        );
    }

    #[test]
    fn test_display_messages_are_actionable() {
        let requested = MAX_SUPPORTED_VCPUS + 1;
        let err = MemoryLayout::validate(requested, 0x800000, VCPU_BOOT_STACK_SIZE).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&requested.to_string()),
            "message should mention vCPU count: {msg}"
        );
        assert!(
            msg.contains(&MAX_SUPPORTED_VCPUS.to_string()),
            "message should mention the supported limit: {msg}"
        );
    }

    #[test]
    fn test_guest_code_starts_above_page_tables_for_default_vm_size() {
        let layout =
            MemoryLayout::validate(1, DEFAULT_VM_MEMORY_SIZE, VCPU_BOOT_STACK_SIZE).unwrap();
        assert!(
            GUEST_CODE_START >= layout.pt_end,
            "guest code start {:#x} must stay above pt_end {:#x}",
            GUEST_CODE_START,
            layout.pt_end
        );
    }

    #[test]
    fn test_heap_pool_end_scales_with_memory() {
        // Legacy helper remains the conservative 64-lane max-tail boundary.
        assert_eq!(heap_pool_end(DEFAULT_VM_MEMORY_SIZE), 0x01E0_0000);
        assert_eq!(heap_pool_end(0x10000000), 0x0DE0_0000);
        assert_eq!(heap_pool_end(0x4000_0000), 0x3DE0_0000);
        assert_eq!(
            heap_pool_end_for_net(DEFAULT_VM_MEMORY_SIZE, crate::net::NET_REGION_MIN_SIZE),
            0x03E0_0000
        );
    }

    #[test]
    fn test_heap_pool_start_scales_with_memory() {
        // Sentinel: `heap_pool_start(M) = STACK_TOP + stack_pd_count(M) × HUGE_PAGE_SIZE`.
        // Depends on STACK_TOP, HUGE_PAGE_SIZE, and STACK_FRACTION, not the
        // dynamic net-tail size. These values only move if the stack/heap
        // boundary geometry itself is retuned.
        assert_eq!(heap_pool_start(DEFAULT_VM_MEMORY_SIZE), 0x0120_0000);
        assert_eq!(heap_pool_start(0x10000000), 0x0420_0000);
        assert_eq!(heap_pool_start(0x4000_0000), 0x1020_0000);
    }

    #[test]
    fn test_boot_info_fits_between_pt_and_gdt() {
        let boot_info_addr = BOOT_INFO_ADDR;
        let pt_end = PT_END;
        let gdt_addr = GDT_ADDR;
        assert!(boot_info_addr >= pt_end);
        assert!(boot_info_addr + PAGE_SIZE as u64 <= gdt_addr);
    }

    #[test]
    fn test_boot_info_struct_layout() {
        let info = BootInfo::new(
            0x10000000,
            0,
            0x04200000,
            STACK_TOP,
            BOOT_CONFIG_BASE,
            96,
            BOOT_INFO_FLAG_HAS_BOOT_CONFIG,
        );
        assert_eq!(info.memory_size, 0x10000000);
        assert_eq!(info.num_vcpus, 0);
        assert_eq!(info._pad, [0; 6]);
        assert_eq!(info.stack_pd_boundary, 0x04200000);
        assert_eq!(info.stack_start, STACK_TOP);
        assert_eq!(info.config_base, BOOT_CONFIG_BASE);
        assert_eq!(info.config_len, 96);
        assert_eq!(info.flags, BOOT_INFO_FLAG_HAS_BOOT_CONFIG);
        assert_eq!(info.net_region_base, 0);
        assert_eq!(info.net_region_size, 0);
        let bytes = info.to_bytes();
        assert_eq!(
            u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            0x10000000
        );
        assert_eq!(u16::from_le_bytes(bytes[8..10].try_into().unwrap()), 0);
        assert!(bytes[10..16].iter().all(|b| *b == 0));
        assert_eq!(
            u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            0x04200000
        );
        assert_eq!(
            u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            STACK_TOP
        );
        assert_eq!(
            u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            BOOT_CONFIG_BASE
        );
        assert_eq!(u32::from_le_bytes(bytes[40..44].try_into().unwrap()), 96);
        assert_eq!(
            u32::from_le_bytes(bytes[44..48].try_into().unwrap()),
            BOOT_INFO_FLAG_HAS_BOOT_CONFIG
        );
        assert!(bytes[48..64].iter().all(|b| *b == 0));
    }

    #[test]
    fn test_boot_info_round_trip() {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&0x2000000u64.to_le_bytes());
        bytes[8..10].copy_from_slice(&4u16.to_le_bytes());
        bytes[10..16].fill(0xAB);
        bytes[16..24].copy_from_slice(&0x00A00000u64.to_le_bytes());
        bytes[24..32].copy_from_slice(&STACK_TOP.to_le_bytes());
        bytes[32..40].copy_from_slice(&BOOT_CONFIG_BASE.to_le_bytes());
        bytes[40..44].copy_from_slice(&160u32.to_le_bytes());
        bytes[44..48].copy_from_slice(&BOOT_INFO_FLAG_HAS_BOOT_CONFIG.to_le_bytes());
        bytes[48..56].copy_from_slice(&0x01E00000u64.to_le_bytes());
        bytes[56..64].copy_from_slice(&0x00200000u64.to_le_bytes());
        let info = BootInfo::from_bytes(&bytes);
        assert_eq!(info.memory_size, 0x2000000);
        assert_eq!(info.num_vcpus, 4);
        assert_eq!(info._pad, [0xAB; 6]);
        assert_eq!(info.stack_pd_boundary, 0x00A00000);
        assert_eq!(info.stack_start, STACK_TOP);
        assert_eq!(info.config_base, BOOT_CONFIG_BASE);
        assert_eq!(info.config_len, 160);
        assert_eq!(info.flags, BOOT_INFO_FLAG_HAS_BOOT_CONFIG);
        assert_eq!(info.net_region_base, 0x01E00000);
        assert_eq!(info.net_region_size, 0x00200000);
        let out = info.to_bytes();
        assert_eq!(u64::from_le_bytes(out[0..8].try_into().unwrap()), 0x2000000);
        assert_eq!(u16::from_le_bytes(out[8..10].try_into().unwrap()), 4);
        assert_eq!(&out[10..16], &[0xAB; 6]);
        assert_eq!(
            u64::from_le_bytes(out[16..24].try_into().unwrap()),
            0x00A00000
        );
        assert_eq!(
            u64::from_le_bytes(out[24..32].try_into().unwrap()),
            STACK_TOP
        );
        assert_eq!(
            u64::from_le_bytes(out[32..40].try_into().unwrap()),
            BOOT_CONFIG_BASE
        );
        assert_eq!(u32::from_le_bytes(out[40..44].try_into().unwrap()), 160);
        assert_eq!(
            u32::from_le_bytes(out[44..48].try_into().unwrap()),
            BOOT_INFO_FLAG_HAS_BOOT_CONFIG
        );
        assert_eq!(
            u64::from_le_bytes(out[48..56].try_into().unwrap()),
            0x01E00000
        );
        assert_eq!(
            u64::from_le_bytes(out[56..64].try_into().unwrap()),
            0x00200000
        );
    }

    #[test]
    fn test_boot_info_round_trip_with_num_vcpus() {
        let info = BootInfo::new(
            0x2000000,
            4,
            0x00A00000,
            STACK_TOP,
            BOOT_CONFIG_BASE,
            BootConfigHeader::BYTE_LEN as u32,
            BOOT_INFO_FLAG_HAS_BOOT_CONFIG,
        );
        let bytes = info.to_bytes();
        let decoded = BootInfo::from_bytes(&bytes);
        assert_eq!(decoded.memory_size, 0x2000000);
        assert_eq!(decoded.num_vcpus, 4);
        assert_eq!(decoded.stack_pd_boundary, 0x00A00000);
        assert_eq!(decoded.stack_start, STACK_TOP);
        assert_eq!(decoded.config_base, BOOT_CONFIG_BASE);
        assert_eq!(decoded.config_len, BootConfigHeader::BYTE_LEN as u32);
    }

    #[test]
    fn test_boot_info_stack_pool_clean_flag_round_trip() {
        let flags = BOOT_INFO_FLAG_HAS_BOOT_CONFIG | BOOT_INFO_FLAG_STACK_POOL_CLEAN;
        let info = BootInfo::new(
            0x2000000,
            4,
            0x00A00000,
            STACK_TOP,
            BOOT_CONFIG_BASE,
            BootConfigHeader::BYTE_LEN as u32,
            flags,
        );
        let decoded = BootInfo::from_bytes(&info.to_bytes());
        assert_eq!(
            decoded.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            BOOT_INFO_FLAG_STACK_POOL_CLEAN
        );
        assert_eq!(decoded.flags, flags);
    }

    #[test]
    fn test_boot_info_net_region_host_init_flag_round_trip() {
        let flags = BOOT_INFO_FLAG_HAS_BOOT_CONFIG | BOOT_INFO_FLAG_NET_REGION_HOST_INIT;
        let info = BootInfo::new_with_net_layout(
            0x2000000,
            4,
            0x00A00000,
            STACK_TOP,
            BOOT_CONFIG_BASE,
            BootConfigHeader::BYTE_LEN as u32,
            flags,
            0x01E00000,
            0x00200000,
        );
        let decoded = BootInfo::from_bytes(&info.to_bytes());
        assert_eq!(
            decoded.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT,
            BOOT_INFO_FLAG_NET_REGION_HOST_INIT
        );
        assert_eq!(
            decoded.flags & BOOT_INFO_FLAG_HAS_NET_LAYOUT,
            BOOT_INFO_FLAG_HAS_NET_LAYOUT
        );
    }

    #[test]
    fn test_boot_info_legacy_zero_num_vcpus() {
        let mut bytes = [0u8; 64];
        bytes[0..8].copy_from_slice(&0x2000000u64.to_le_bytes());
        let info = BootInfo::from_bytes(&bytes);
        assert_eq!(info.memory_size, 0x2000000);
        assert_eq!(info.num_vcpus, 0);
        assert_eq!(info.stack_pd_boundary, 0);
        assert_eq!(info.stack_start, 0);
        assert_eq!(info.config_base, 0);
        assert_eq!(info.config_len, 0);
    }

    #[test]
    fn test_boot_info_max_num_vcpus() {
        let info = BootInfo::new(
            0x2000000,
            256,
            0x00A00000,
            STACK_TOP,
            BOOT_CONFIG_BASE,
            BootConfigHeader::BYTE_LEN as u32,
            BOOT_INFO_FLAG_HAS_BOOT_CONFIG,
        );
        let bytes = info.to_bytes();
        let decoded = BootInfo::from_bytes(&bytes);
        assert_eq!(decoded.num_vcpus, 256);
    }

    #[test]
    fn test_boot_info_size_unchanged() {
        assert_eq!(core::mem::size_of::<BootInfo>(), 64);
        assert_eq!(core::mem::align_of::<BootInfo>(), 64);
    }

    #[test]
    fn test_boot_config_header_round_trip() {
        let header = BootConfigHeader {
            magic: BOOT_CONFIG_MAGIC,
            version: BOOT_CONFIG_VERSION,
            flags: 7,
            argc: 2,
            envc: 3,
            argv_offset: 64,
            env_offset: 80,
            string_pool_offset: 128,
            blob_offset: 192,
            blob_len: 24,
            reserved: [0xAB; 28],
        };

        let decoded = BootConfigHeader::from_bytes(&header.to_bytes());
        assert_eq!(decoded, header);
    }

    #[test]
    fn test_boot_config_entries_round_trip() {
        let arg = BootConfigArgEntry { offset: 96, len: 5 };
        assert_eq!(BootConfigArgEntry::from_bytes(&arg.to_bytes()), arg);

        let env = BootConfigEnvEntry {
            key_offset: 128,
            key_len: 3,
            value_offset: 136,
            value_len: 7,
        };
        assert_eq!(BootConfigEnvEntry::from_bytes(&env.to_bytes()), env);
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
        assert_eq!(
            metrics_block_addr(3),
            METRICS_BASE + 3 * METRICS_BLOCK_SIZE as u64
        );
    }

    #[test]
    fn test_metrics_block_layout_helpers_match_wire_image() {
        assert_eq!(MetricsBlockHeader::BYTE_LEN, 64);
        assert_eq!(MetricsBlockHeader::PROBE_COUNT_OFFSET, 32);
        assert_eq!(MetricsBlockHeader::FLAGS_OFFSET, 36);
        assert_eq!(MetricsBlockHeader::PROBE_AREA_OFFSET, 64);
        assert_eq!(MetricsBlockHeader::probe_offset(2), 84);

        assert_eq!(MetricsProbe::BYTE_LEN, 10);
        assert_eq!(MetricsProbe::PROBE_ID_OFFSET, 0);
        assert_eq!(MetricsProbe::TSC_OFFSET, 2);
    }

    #[test]
    fn test_max_heap_pages() {
        // Sentinel: MAX_HEAP_PAGES =
        //   (heap_pool_end_for_net(MAX_SUPPORTED_MEMORY, NET_REGION_MIN_SIZE)
        //    - (STACK_TOP + MAX_STACK_PT_PAGES × HUGE_PAGE_SIZE)) / PAGE_SIZE
        // Sized for the dynamic minimum tail; update this expectation if the
        // minimum Packet tail or stack geometry changes.
        assert_eq!(MAX_HEAP_PAGES, 195584);
    }

    #[test]
    fn test_minimum_memory_for_vcpus() {
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(64, VCPU_BOOT_STACK_SIZE),
            STACK_TOP
        );
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(1, VCPU_BOOT_STACK_SIZE),
            STACK_TOP
        );
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(4, VCPU_BOOT_STACK_SIZE),
            STACK_TOP
        );
        assert_eq!(
            MemoryLayout::minimum_memory_for_vcpus(62, VCPU_BOOT_STACK_SIZE),
            STACK_TOP
        );
    }

    #[test]
    fn test_stack_pd_count_scales_with_memory() {
        assert_eq!(stack_pd_count(0x2000000), 4);
        assert_eq!(stack_pd_count(0x10000000), 32);
        assert_eq!(stack_pd_count(0x40000000), 128);
    }

    #[test]
    fn test_stack_pd_boundary_aligns_to_huge_page() {
        assert_eq!(stack_pd_boundary(0x2000000), 0x00A0_0000);
        assert_eq!(stack_pd_boundary(0x10000000), 0x0420_0000);
        assert_eq!(stack_pd_boundary(0x40000000), 0x1020_0000);
        for memory_size in [0x2000000, 0x10000000, 0x40000000] {
            assert_eq!(stack_pd_boundary(memory_size) % HUGE_PAGE_SIZE, 0);
        }
    }

    #[test]
    fn test_boot_info_stack_pd_boundary_round_trip() {
        let info = BootInfo::new(0x2000000, 4, 0x00A00000, STACK_TOP, BOOT_CONFIG_BASE, 0, 0);
        let decoded = BootInfo::from_bytes(&info.to_bytes());
        assert_eq!(decoded.stack_pd_boundary, 0x00A00000);
    }

    #[test]
    fn test_boot_info_stack_start_round_trip() {
        let info = BootInfo::new(
            0x2000000,
            4,
            0x00A00000,
            0x0010_0000,
            BOOT_CONFIG_BASE,
            0,
            0,
        );
        let decoded = BootInfo::from_bytes(&info.to_bytes());
        assert_eq!(decoded.stack_start, 0x0010_0000);
    }

    #[test]
    fn test_binary_end_aligned() {
        assert_eq!(binary_end_aligned(0), STACK_TOP);
        assert_eq!(binary_end_aligned(1), 0x400000);
        assert_eq!(binary_end_aligned(0x200000), 0x400000);
        assert_eq!(binary_end_aligned(0x1FF_FFFF), 0x2200000);
    }
}
