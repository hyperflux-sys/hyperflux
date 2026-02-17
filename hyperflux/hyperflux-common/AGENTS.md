# hyperflux-common

Shared types and constants used by both VMM and guest.

## Purpose

Provides common definitions for memory layout, page table structures, and constants that must be consistent across the VMM host and guest binaries.

## Key Constants

### Memory Layout (layout.rs)
- `PAGE_SIZE`: 4096 bytes
- `PAGE_SHIFT`: 12
- `PML4_ADDR`: 0x1000 - Page Map Level 4 table location
- `PDPT_ADDR`: 0x2000 - Page Directory Pointer Table location
- `PD_ADDR`: 0x3000 - Page Directory location
- `PT_ADDR`: 0x4000 - Page Table location (N pages, grows with memory_size)
- `GUEST_PHYS_START`: 0x0 - Guest physical memory start
- `GUEST_CODE_START`: 0x10000 - Where guest code is loaded
- `STACK_TOP`: 0x100000 - Top of vCPU 0's boot stack (1MB)
- `STACK_BASE`: `STACK_TOP - STACK_SIZE`
- `STACK_POOL_START`: 0x100000 - Start of stack pool region
- `STACK_POOL_END`: 0x400000 - End of stack pool region (3MB pool)
- `HEAP_POOL_START`: 0x400000 - Start of heap pool region
- `HEAP_POOL_END`: 0x2000000 - End of heap pool region (28MB pool)
- `DEFAULT_VM_MEMORY_SIZE`: 0x2000000 - Default VM memory size (32MB)
- `STACK_GUARD_PAGES`: 1 - Guard pages between page tables and stack region
- `MAX_GPA`: `0x0000_000f_ffff_ffff` - Maximum guest physical address
- `MAX_VCPUS`: 256 - Maximum supported vCPUs
- `MemoryLayout`: Computes and validates memory layout (page tables, stacks, guard gap) for a VM configuration with methods (`validate`, `max_vcpus_for_memory`, `minimum_memory_for_vcpus`)
- `MemoryLayoutError`: Actionable error types: `ZeroVcpus`, `TooManyVcpus`, `InsufficientMemory`, `StackPageTableOverlap`, `StackControlPlaneOverlap`, `MemoryBelowStackTop`

### Page Table Entries (vmem.rs)
- `PAGE_PRESENT`: Bit 0 - Page is present
- `PAGE_RW`: Bit 1 - Page is writable
- `PAGE_USER`: Bit 2 - User-mode accessible
- `PAGE_NX`: Bit 63 - No-execute
- `PTE_ADDR_MASK`: `0x000F_FFFF_FFFF_F000` - Mask for physical address in PTE
- `PAGE_TABLE_ENTRIES`: 512 - Number of entries per page table
- `PageTableEntry`: Struct for x86_64 page table entries with methods for address and flag manipulation (`new`, `with_addr`, `with_present`, `with_writable`, `with_user`, `with_nx`, `is_present`, `addr`, `raw`)

### Control Plane (control.rs)
- `CONTROL_PLANE_BASE`: 0x30000 - Base address for vCPU control blocks
- `CONTROL_BLOCK_SIZE`: 64 bytes (cache-line aligned)
- `VCPU_STACK_SIZE`: 0x4000 - Stack size per vCPU (16KB)
- `CONTROL_PORT`: 0x510 - I/O port for guest -> host signaling
- `ControlCommand`: Enum for host -> guest commands (`None`, `ParkRequest`, `Activate`)
- `ControlStatus`: Enum for guest -> host status (`Idle`, `Running`, `ParkAck`, `Yield`, `Parked`)
- `VcpuControlBlock`: Struct for MMIO-based communication (command, status, vcpu_id)
- `control_block_addr(vcpu_id)`: Calculates address of a vCPU's control block

## Usage

```rust
use hyperflux_common::{PAGE_SIZE, PML4_ADDR, GUEST_CODE_START, ControlCommand, ControlStatus, VcpuControlBlock};
```

## no_std Support

This crate supports `no_std` environments via the `std` feature flag (enabled by default). Disable for guest builds:

```toml
hyperflux-common = { path = "../hyperflux-common", default-features = false }
```
