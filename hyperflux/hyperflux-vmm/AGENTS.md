# hyperflux-vmm

Multi-vCPU KVM-based VMM implementation.

## Purpose

Provides the host-side VMM that creates and manages multi-vCPU virtual machines using Linux KVM. Key differentiator from single-vCPU VMMs: supports creating VMs with N vCPUs sharing the same memory space.

## Key Abstractions

### Vm (vm.rs)
Main VM struct managing vCPUs and memory.
- `Vm::new(VmConfig)` - Create VM with specified vCPU count and memory (default 32MB / `0x2000000`). Validates memory layout via `MemoryLayout::validate()` to prevent stack/page-table overlap.
- `load_elf(&[u8]) -> Result<LoadedElf>` - Load guest ELF binary and set entry point
- `load_code(&[u8]) -> Result<()>` - Write raw bytes to `GUEST_CODE_START`
- `setup_vcpus()` - Initialize all vCPUs for long mode using entry point from loader. Re-validates per-vCPU stack bounds.
- **`Vm::run()`** - Run all vCPUs in parallel until VM exits. Returns `Result<VmOutput>` containing serial output and shutdown reason.
- `run_vcpu(id)` - Execute single vCPU until exit (pub(crate), for internal/unit testing only)
- `vcpu_state(id)` - Query vCPU state (`Dormant`, `Active`, `Parking`, `Parked`, `Yielded`)
- `activate(id)` / `request_park(id)` - State transitions
- `check_parked(id)` / `check_yielded(id)` - Poll vCPU control plane flags

### ControlPlane (control.rs)
Busy-poll shared-memory control plane for vCPU coordination.
- `check_status(id) -> ControlStatus` - Read raw `ControlStatus` from shared memory
- `vcpu_state(id) -> VcpuState` - Map status to high-level `VcpuState`
- `request_park(id)` / `request_activate(id)` - Set command flags for guest

### VCpu (vcpu.rs)
Individual vCPU wrapper.
- `setup_long_mode(pml4, rip, rsp)` - Configure x86_64 long mode
- `run()` - Execute until VM exit
- Each vCPU gets separate stack (offset by `VCPU_STACK_SIZE * vcpu_id` from `STACK_TOP`)

### Regs (regs.rs)
Low-level x86_64 register configuration.
- `setup_long_mode_sregs()` - Initialize CR0, CR3, CR4, EFER, and segment registers
- Constants: `CR0_PE`, `CR0_MP`, `CR0_ET`, `CR0_NE`, `CR0_WP`, `CR0_AM`, `CR0_PG`, `CR4_PAE`, `CR4_OSFXSR`, `CR4_OSXMMEXCPT`, `CR4_FSGSBASE`, `EFER_SCE`, `EFER_LME`, `EFER_LMA`, `EFER_NX`

### KvmContext (kvm.rs)
KVM initialization and VM creation.
- Validates KVM API version (12)
- Checks `KVM_CAP_USER_MEMORY` capability
- `create_vm()` - Create new VM file descriptor

### MemoryRegion (memory.rs)
Guest physical memory management.
- Page-aligned allocation
- Identity-mapped 4-level page tables
- Single memory slot covering all guest memory

### Loader (loader.rs)
ELF binary loader using the `goblin` crate.
- Parses ELF headers and program headers
- Loads loadable segments into guest memory
- Extracts entry point address for vCPU initialization

### VmExit
Exit reasons from `run_vcpu()`:
- `Halt` - Guest executed HLT
- `Shutdown` - Triple fault or shutdown
- `IoOut` - Port I/O write (serial output at `0x3f8`, control port at `CONTROL_PORT`)
- `MmioWrite` / `MmioRead` - Memory-mapped I/O (control plane at `CONTROL_PLANE_BASE`)

### VmOutput
Result from `Vm::run()` containing VM execution output:
- `serial_output: String` - All serial output captured from guest (UART 0x3f8)
- `shutdown_reason: ShutdownReason` - Why the VM stopped

### ShutdownReason
Enum indicating why the VM stopped:
- `Halted` - Guest executed HLT instruction
- `Shutdown` - Guest triggered shutdown (triple fault or explicit shutdown)
- `Error(String)` - VM execution error with description

## x86_64 Long Mode Setup

Register configuration follows hyperlight patterns:
- CR0: PE | MP | ET | NE | WP | AM | PG (protected mode + paging)
- CR4: PAE | OSFXSR | OSXMMEXCPT | FSGSBASE
- EFER: LME | LMA | SCE | NX (64-bit mode enabled)
- CR3: Points to PML4 at 0x1000

## Build System (build.rs)

The VMM's `build.rs` automatically builds both FluxOS and guest-apps before compiling the VMM crate. This ensures integration tests always have up-to-date guest binaries.

### What build.rs does:

1. **Builds FluxOS** (`hyperflux-fluxos/`)
   - `cargo build --release` targeting `x86_64-unknown-none`
   - Output: `hyperflux-fluxos/target/x86_64-unknown-none/release/hyperflux-fluxos`

2. **Builds guest-apps examples** (`hyperflux-guest-apps/`)
   - Builds each example listed in `GUEST_APPS_EXAMPLES`: `print_exit`, `counter`, `simple_boot`, `simple_halt`, `many_threads`, `stack_guard`, `work_stealing`, `percpu_test`, `closure_spawn`
   - `cargo build --release --example <name>` targeting `x86_64-unknown-none`
   - Output: `hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/<name>`

3. **Tracks source changes** via `cargo:rerun-if-changed` for all `.rs` files, `Cargo.toml`, and `link.ld` in both crates

### Adding a new guest-app example:

1. Create `hyperflux-guest-apps/examples/<name>.rs`
2. Add `"<name>"` to `GUEST_APPS_EXAMPLES` in `build.rs`
3. Add a corresponding integration test in `tests/fluxos_guest_apps.rs` (or `tests/fluxos_heap.rs` if applicable)

## Tests

```bash
cargo test -p hyperflux-vmm -- --test-threads=1
```

Runs 42 tests total: 15 unit tests + 27 integration tests. All integration tests use `Vm::run()` for parallel vCPU execution.

**Note**: `--test-threads=1` is required because KVM-based tests cannot run concurrently on the same machine.

### Unit Tests (15 tests in src/)

Tests for VM creation, vCPU setup, memory allocation, memory layout validation, KVM context, and control plane operations.

### Integration Tests (27 tests in tests/)

#### Boot Tests (fluxos_boot.rs - 3 tests)

| Test | Description |
|------|-------------|
| `test_fluxos_boot_halt` | FluxOS boots and halts without serial output |
| `test_fluxos_boot` | FluxOS boots on 1 vCPU, prints boot message or halts |
| `test_multi_vcpu_boot` | FluxOS boots on 2 vCPUs, both halt cleanly |

#### Control Plane Tests (fluxos_control_plane.rs - 6 tests)

| Test | Description |
|------|-------------|
| `test_control_plane_initialization` | Control plane initializes vCPUs as Dormant |
| `test_request_park_state_transition` | Activate → RequestPark state transitions |
| `test_mmio_write_simulation` | MMIO write to control plane address |
| `test_fluxos_voluntary_yield` | FluxOS signals YIELD via control port I/O |
| `test_vcpu_id_identification` | 4 vCPUs each correctly identify their ID |
| `test_vcpu_state_lifecycle` | Full state lifecycle across 4 vCPUs |

#### Guest App Tests (fluxos_guest_apps.rs - 7 tests)

| Test | Description |
|------|-------------|
| `test_guest_app_print_exit` | Guest app spawns thread, joins, exits |
| `test_guest_app_counter` | 4 threads increment AtomicU32 to 40 |
| `test_guest_app_many_threads` | 40 threads increment counter to 320 |
| `test_work_stealing` | Cross-vCPU work stealing demonstration |
| `test_stack_guard_page` | Abnormal VM exit after stack overflow |
| `test_percpu_identification` | Verify per-vCPU identification across 4 cores |
| `test_guest_app_closure_spawn` | Closure-based thread spawning with capture |

#### Heap Tests (fluxos_heap.rs - 11 tests)

Tests for the FluxOS 3-layer heap allocator, including magazine caches, slab allocators, and page-level management.

### Test Helpers

Integration test helpers are located in `tests/common/mod.rs`:
- `load_fluxos_elf()` - Loads FluxOS ELF from build output
- `load_guest_app_elf(name)` - Loads guest-app example ELF by name (handles subdirectories like `heap/`)

## Future Work

- vCPU hotplug at runtime (add/remove vCPUs dynamically)
- Core migration: move vCPU execution between host physical cores
- Per-vCPU APIC configuration for interrupt-driven multi-core guests
- Latency measurement instrumentation for vCPU operations
- Host-side scaling policy loop (kFlux prototype)
