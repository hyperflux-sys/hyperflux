# hyperflux-common

Shared types and constants used by both VMM and guest.

## Purpose

Provides common definitions for memory layout, page table structures, control plane protocol, and networking protocol that must be consistent across the VMM host and guest binaries.

## Modules

### Memory Layout (layout.rs)

**Constants:**
- `PAGE_SIZE`: 4096 bytes
- `PAGE_SHIFT`: 12
- `PML4_ADDR`: 0x1000 - Page Map Level 4 table location
- `PDPT_ADDR`: 0x2000 - Page Directory Pointer Table location
- `PD_ADDR`: 0x3000 - Page Directory location
- `PT_ADDR`: 0x4000 - Page Table location (1 + 128 pages = 0x85000 end)
- `PT_END`: 0x85000 - Fixed end of the page table region
- `BOOT_INFO_ADDR`: 0x86000 - Boot info page location
- `METRICS_BASE`: 0x88000 - Base address for vCPU metrics region
- `GUEST_PHYS_START`: 0x0 - Guest physical memory start
- `GDT_ADDR`: 0xC8000 - GDT base (const-computed ≈ 0xC8000)
- `RUNTIME_CAPACITY_BASE`: 0xD0000 - Host-owned runtime-capacity block
- `BOOT_CONFIG_BASE`: 0xD1000 - Guest boot config region
- `BOOT_CONFIG_SIZE`: 16 KB - Fixed argv/env/blob payload budget
- `GUEST_CODE_START`: 0x200000 - Where guest code is loaded (const-computed ≈ 0x200000)
- `STACK_TOP`: 0x200000 - Top of vCPU 0's boot stack (2MB)
- `CONTROL_PLANE_BASE`: 0xF0000 - Base address for vCPU control blocks
- `RUNTIME_CAPACITY_BASE`: 0xD0000 - Base address for the host-owned runtime-capacity block
- `RUNTIME_CAPACITY_BLOCK_SIZE`: 64 bytes (cache-line aligned)
- `RUNTIME_CAPACITY_ABI_VERSION`: 1 - Shared ABI version for the runtime-capacity block
- `RUNTIME_DEADLINE_BASE`: 0xD0040 - Base address for the guest-owned runtime-deadline block
- `RUNTIME_DEADLINE_BLOCK_SIZE`: 64 bytes (cache-line aligned)
- `RUNTIME_DEADLINE_ABI_VERSION`: 1 - Shared ABI version for runtime deadline publication
- `STACK_BASE`: `STACK_TOP - STACK_SIZE`
- `DEFAULT_VM_MEMORY_SIZE`: 0x4000000 - Default VM memory size (64MB)
- `STACK_FRACTION`: 4 - Fraction of memory reserved for stack PDs (25%)
- `MAX_STACK_PT_PAGES`: 128 - Max pages reserved for stack page tables
- `PT_PAGES`: 129 - Total fixed PT pages (1 infra + 128 stack)
- `STACK_GUARD_PAGES`: 1 - Guard pages between page tables and stack region
- `MAX_GPA`: `0x0000_000f_ffff_ffff` - Maximum guest physical address
- `MAX_VCPUS`: 256 - Physical layout ceiling retained for geometry/headroom calculations
- `VCPU_ARCHITECTURAL_CAP` / `MAX_SUPPORTED_VCPUS`: 64 - Current guest/host supported vCPU cap; admission should treat this as ground truth

**Structs:**
- `MemoryLayout`: Computes and validates memory layout (page tables, stacks, guard gap) for a VM configuration with methods (`validate`, `max_vcpus_for_memory`, `minimum_memory_for_vcpus`)
- `MemoryLayoutError`: Actionable error types: `ZeroVcpus`, `TooManyVcpus`, `InsufficientMemory`, `StackPageTableOverlap`, `StackControlPlaneOverlap`, `MemoryBelowStackTop`

### Boot Info (layout.rs)

**`BootInfo`** (64 bytes, cache-line aligned):

| Offset | Field                | Description                                         |
| ------ | -------------------- | --------------------------------------------------- |
| 0      | `memory_size`        | Actual VM memory size in bytes                      |
| 8      | `num_vcpus`          | Number of vCPUs configured                          |
| 10     | `_pad`               | Alignment padding (6 bytes)                         |
| 16     | `stack_pd_boundary`  | Address where the stack PD region ENDS and heap begins. = STACK_TOP + stack_pd_count(M) × HUGE_PAGE_SIZE (LOW-ish address) |
| 24     | `stack_start`        | Runtime binary end / thread-stack pool start        |
| 32     | `config_base`        | Boot config region base address                     |
| 40     | `config_len`         | Bytes of valid boot config payload                  |
| 44     | `flags`              | Boot-info / config flags                            |
| 48     | `net_region_base`    | Explicit dynamic net-tail base when `HAS_NET_LAYOUT` is set |
| 56     | `net_region_size`    | Explicit dynamic net-tail size when `HAS_NET_LAYOUT` is set |

**BootInfo flags**:
- `HAS_BOOT_CONFIG`: `config_base` / `config_len` point at a valid boot config payload.
- `HAS_NET_LAYOUT`: `net_region_base` / `net_region_size` carry the VMM-selected dynamic network tail.
- `STACK_POOL_CLEAN`: one-time VMM boot assertion that `[stack_start, stack_pd_boundary)` is zero-filled before FluxOS stack allocation. FluxOS consumes this only during early boot; guest apps can mutate the BootInfo page later, so it must not be reread for reentry or reset decisions.
- `NET_REGION_HOST_INIT`: one-time VMM boot assertion that the dynamic network region was initialized according to the shared ABI before FluxOS networking starts. FluxOS consumes this only during early boot; guest apps can mutate BootInfo and network metadata later.

**Boot config payload**:
- `BootConfigHeader` (64 bytes, cache-line aligned)
- argv table of `(offset,len)` entries
- env table of `(key_offset,key_len,value_offset,value_len)` entries
- UTF-8 string pool
- raw config blob bytes

**Functions:**
- `stack_pd_count(memory_size)` - Number of PD entries reserved for stacks (25% of memory)
- `stack_pd_boundary(memory_size)` - Address where the stack PD region ends (LOW-ish)
- `net_region_base(memory_size)` - Conservative 64-lane max-tail base
- `net_region_base_for_size(memory_size, net_region_size)` - Dynamic net-tail base from the VMM-provided layout
- `stack_pt_index(stack_pd_idx)` - Address of the 4KB page table for a given stack PD entry
- `heap_pool_start(memory_size)` - Address where the heap begins (= `stack_pd_boundary()`)
- `heap_pool_end(memory_size)` - Conservative max-tail heap end; runtime guests use `BootInfo.net_region_base`

### Addresses Table (64MB Memory)

| Region          | Start Address | End Address  | Size   |
| --------------- | ------------- | ------------ | ------ |
| Stacks          | 0x200000      | 0x1200000    | 16MB   |
| Heap (4 Packet lanes) | 0x1200000 | 0x3C00000 | 42MB   |
| Network (4 Packet lanes) | 0x3C00000 | 0x4000000 | 4MB |
| Network (64 Packet lanes) | 0x1E00000 | 0x4000000 | 34MB |

### Page Table Entries (vmem.rs)

- `PAGE_PRESENT`: Bit 0 - Page is present
- `PAGE_RW`: Bit 1 - Page is writable
- `PAGE_USER`: Bit 2 - User-mode accessible
- `PAGE_NX`: Bit 63 - No-execute
- `PTE_ADDR_MASK`: `0x000F_FFFF_FFFF_F000` - Mask for physical address in PTE
- `PAGE_TABLE_ENTRIES`: 512 - Number of entries per page table
- `PageTableEntry`: Struct for x86_64 page table entries with address/flag manipulation methods

### Control Plane Protocol (control.rs)

**Constants:**
- `CONTROL_PLANE_BASE`: 0xF0000 - Base address for vCPU control blocks
- `CONTROL_BLOCK_SIZE`: 64 bytes (cache-line aligned)
- `CONTROL_PLANE_ABI_VERSION`: 4 - Shared ABI version for the control-block layout
- `VCPU_STACK_SIZE`: 0x4000 - Stack size per vCPU (16KB)
- `CONTROL_PORT`: 0x510 - I/O port for guest → host signaling
- `SHUTDOWN_PORT`: 0x520 - I/O port for explicit VM shutdown (guest writes when main() returns)

**Enums:**
- `ControlCommand`: Host → guest commands (`None`, `ParkRequest`, `Activate`)
- `ControlStatus`: Guest → host status (`Idle`, `Running`, `ParkAck`, `Yield`)
- Semantic split:
  - `Yield` = guest voluntarily entered the explicit idle/wait boundary; host wake is still required, but donor transfer is not reclaim-safe yet
  - `ParkAck` = guest acknowledged host reclaim; this is the reclaim-safe transfer boundary

**`VcpuControlBlock`** (64 bytes, cache-line aligned):

| Offset | Field            | Direction     | Description                           |
| ------ | ---------------- | ------------- | ------------------------------------- |
| 0      | `command`        | Host → Guest  | `ControlCommand` enum as u8           |
| 1      | `status`         | Guest → Host  | `ControlStatus` enum as u8            |
| 2      | `vcpu_id`        | Both          | vCPU identifier                       |
| 3      | `_pad0`          | -             | Alignment padding                     |
| 4      | `runqueue_depth` | Guest → Host  | Number of runnable uThreads           |
| 8      | `queue_delay_ns` | Guest → Host  | Latest average uThread queueing delay |
| 16     | `yield_count`    | Guest → Host  | Cumulative voluntary yields           |
| 24     | `steal_count`    | Guest → Host  | Cumulative work steals                |
| 32     | `abi_version`    | Init-only     | Shared layout version for host/guest  |
| 36     | `extension_bytes`| Version-gated | 28-byte extension budget              |

**Functions:**
- `control_block_addr(vcpu_id)` - Calculates address of a vCPU's control block
- `metrics()` - Returns a named `VcpuControlMetrics` snapshot
- `runtime_capacity_block_addr()` - Returns the fixed address of the host-owned runtime-capacity block
- `runtime_deadline_block_addr()` - Returns the fixed address of the guest-owned runtime-deadline block
- `runtime_progress_block_addr()` - Returns the fixed address of the host-owned runtime-progress block
- Boot config helpers: `BootConfigHeader`, `BootConfigArgEntry`, `BootConfigEnvEntry`

**Ownership contract:**
- `command` is host-owned and guest-readable
- `status`, `runqueue_depth`, `queue_delay_ns`, `yield_count`, and `steal_count` are guest-owned and host-readable
- `vcpu_id` and `abi_version` are init-only metadata written during control-plane setup
- `queue_delay_ns` is explicitly defined in nanoseconds but remains zero until live publication is wired
- `extension_bytes` is a version-gated budget, not scratch space
- `RuntimeCapacityBlock` is host-owned. The guest reads stable snapshots via the raw generation seqlock word and must not write this block.
- `RuntimeDeadlineBlock` is guest-owned. The host reads bounded fallible snapshots via the raw generation seqlock word; `RUNTIME_DEADLINE_NONE` means no armed runtime timer, and source bit 0 is Packet TCP/smoltcp. Host dataplanes must treat an in-progress writer as a skipped sample, never an unbounded spin.
- `RuntimeProgressBlock` is host-owned. Fluxion publishes source-specific sequence counters for Packet RX, TX-space, and timer progress; FluxOS consumes them as scheduler-owned runtime work, not runnable app work.
- `RuntimeProgressLaneBlock` is host-owned. Fluxion publishes per-lane Packet RX, TX-space, and timer progress sequences; FluxOS uses these lane sequences to run Packet softirq work on the mapped scheduler lane instead of waking or contending on every vCPU. Fallible host reads also return `None` while the seqlock writer is active.

**Metrics timing markers:**
- Guest timing stays raw: `MetricsProbe.tsc` is guest-owned raw guest TSC captured at probe time
- Host normalization happens later via `tsc_offset`
- `MetricsBlockHeader` no longer carries named boot timing markers; startup timing is host-owned and derived from host-side state plus normalized guest probes

### Networking Protocol (net.rs)

Shared types for the queue-group networking ABI between FluxOS (guest) and the host reactor / packet service. `Packet` is the Ethernet-frame ABI where FluxOS owns IP, ARP, TCP state, retransmission, and socket buffers. New VMs default to disabled networking unless Packet is configured explicitly.

**Memory layout** (within the dynamic net tail):
- `NetRegionHeader` at offset `0x0000`
- `NetDeviceConfig` / `NetDeviceStatus` for mode, static IPv4/MAC/MTU, and packet counters
- `NetWakeInterest` and `NetDeviceProfile` for Packet wait interest and opt-in guest progress profiling
- command ring (`NetQueueHeader` + `NetCommand[64]`)
- completion ring (`NetQueueHeader` + `NetCompletion[64]`)
- Legacy TX/RX queues (`NetQueueHeader` + `NetDesc[256]`)
- `NetConnEntry[256]` host-owned connection table
- Packet lane table (`NetPacketLane[64]`) plus per-lane TX/RX descriptor rings (`NetPacketDesc[128]` each)
- packet arena with per-VM `packet_buf_size` slots. Normal MTU uses `NET_PACKET_BUF_SIZE = 2048`; jumbo MTUs derive an aligned slot size from `NetDeviceConfig.mtu`, capped by `NET_PACKET_MAX_MTU = 9216`. The arena is sized from active Packet lane count and slot size, then rounded to a 2MB boundary.

**Constants:**
- `NET_ABI_VERSION = 11`
- `NET_REGION_MAX_SIZE = 34MB` for the legacy/default 64-lane normal-MTU fallback
- `NET_REGION_MIN_SIZE = 2MB` for small lane counts
- `net_region_size_for_lanes(lanes)` computes the normal-MTU dynamic tail size
- `net_region_size_for_lanes_and_buf_size(lanes, packet_buf_size)` computes the jumbo-aware tail size
- `NET_PACKET_MAX_LANES = 64`
- `NET_PACKET_LANE_RING_LEN = 128`
- `NET_PACKET_MAX_MTU = 9216`
- `NET_DESC_RING_LEN = 256`
- `NET_CTRL_RING_LEN = 64`
- `NET_MAX_CONNS = 256`
- `NET_CTRL_PORT = 0x530` for command-ring kicks
- `NET_DOORBELL_PORT = 0x521` for TX doorbells

**Structs:**
- `NetRegionHeader` - ABI/version/offset metadata for the whole net region
- `NetPacketLane` - per-lane Packet queue metadata seeded by the VMM and validated by FluxOS
- `NetDeviceConfig` / `NetDeviceStatus` - packet-device config, ring counters, and Packet TX doorbell/suppression counters
- `NetWakeInterest` - guest-owned Packet RX/TX waiter interest used to gate active polling and wake suppression
- `NetDeviceProfile` - guest-owned, opt-in diagnostic counters for Packet poll cadence, active-poll budget hits, RX/TX token activity, per-lane ring high-water marks, direct RX consumption, and fallback guest RX dispatcher activity
- `NetQueueHeader` - generic ring header (`head`, `tail`, `size`, `flags`)
- `NetCommand` - guest→host cold-path commands (`Connect`, `Bind`, `Listen`, `Accept`, `Close`, `Shutdown`)
- `NetCompletion` - host→guest replies keyed by `seq`
- `NetDesc` - TX/RX descriptor (`conn_id`, `buf_idx`, `len`, `flags`, `seq`)
- `NetConnEntry` - host-owned connection/listener state shared for observability and future expansion

**Flags:**
- `PKT_FLAG_FIN`, `PKT_FLAG_RST`
- `NET_QUEUE_FLAG_NEEDS_NOTIFY`

### Telemetry (telemetry.rs)

- `HarvestEvent`: per-transfer donor-harm record; keep its C layout pinned by tests.
- `WorkloadMetric`: driver-owned LC/TPC-H request or query record.
- `AllocationSnapshot`: additive host-side residency sample emitted by Fluxion to explain how many active cores each VM actually held over time; observability only, not shared-memory ABI.

## no_std Support

Supports `no_std` via the `std` feature flag (enabled by default). Disable for guest builds: `default-features = false`.
