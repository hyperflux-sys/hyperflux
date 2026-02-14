# hyperflux-common

Shared types and constants used by both VMM and guest.

## Purpose

Provides common definitions for memory layout, page table structures, and constants that must be consistent across the VMM host and guest binaries.

## Key Constants

### Memory Layout (layout.rs)
- `PAGE_SIZE`: 4096 bytes
- `PML4_ADDR`: 0x1000 - Page Map Level 4 table location
- `PDPT_ADDR`: 0x2000 - Page Directory Pointer Table location
- `PD_ADDR`: 0x3000 - Page Directory location
- `PT_ADDR`: 0x4000 - Page Table location (N pages, grows with memory_size)
- `GUEST_CODE_START`: 0x10000 - Where guest code is loaded
- `STACK_TOP`: 0x100000 - Top of vCPU 0's boot stack (1MB)
- `STACK_GUARD_PAGES`: 1 - Guard pages between page tables and stack region
- `MemoryLayout`: Validates that page tables, guard gap, and vCPU stacks fit without overlap
- `MemoryLayoutError`: Actionable error types for invalid configurations (zero vCPUs, too many vCPUs, stack/PT overlap, insufficient memory)

### Page Table Entries (vmem.rs)
- `PAGE_PRESENT`: Bit 0 - Page is present
- `PAGE_RW`: Bit 1 - Page is writable
- `PAGE_USER`: Bit 2 - User-mode accessible
- `PAGE_NX`: Bit 63 - No-execute

## Usage

```rust
use hyperflux_common::{PAGE_SIZE, PML4_ADDR, GUEST_CODE_START};
```

## no_std Support

This crate supports `no_std` environments via the `std` feature flag (enabled by default). Disable for guest builds:

```toml
hyperflux-common = { path = "../hyperflux-common", default-features = false }
```
