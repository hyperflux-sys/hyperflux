# hyperflux-vmm

Multi-vCPU KVM-based VMM implementation.

## Purpose

Provides the host-side VMM that creates and manages multi-vCPU virtual machines using Linux KVM. Key differentiator from single-vCPU VMMs: supports creating VMs with N vCPUs sharing the same memory space.

## Key Abstractions

### Vm (vm.rs)
Main VM struct managing vCPUs and memory.
- `Vm::new(VmConfig)` - Create VM with specified vCPU count and memory (default 8MB / `0x800000`)
- `load_code(&[u8])` - Load guest binary at `GUEST_CODE_START`
- `setup_vcpus(entry_point)` - Initialize all vCPUs for long mode
- `run_vcpu(id)` - Execute single vCPU until exit, returns `VmExit`
- `vcpu_state(id)` - Query vCPU state (`Dormant`, `Active`, `Parking`, `Parked`)
- `activate(id)` / `request_park(id)` - State transitions
- `check_parked(id)` / `check_yielded(id)` - Poll vCPU control plane flags

### VCpu (vcpu.rs)
Individual vCPU wrapper.
- `setup_long_mode(pml4, rip, rsp)` - Configure x86_64 long mode
- `run()` - Execute until VM exit
- Each vCPU gets separate stack (offset by `VCPU_STACK_SIZE * vcpu_id` from `STACK_TOP`)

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

### VmExit
Exit reasons from `run_vcpu()`:
- `Halt` - Guest executed HLT
- `Shutdown` - Triple fault or shutdown
- `IoOut` - Port I/O write (serial output at `0x3f8`, control port at `CONTROL_PORT`)
- `MmioWrite` / `MmioRead` - Memory-mapped I/O (control plane at `CONTROL_PLANE_BASE`)

## x86_64 Long Mode Setup

Register configuration follows hyperlight patterns:
- CR0: PE | MP | ET | NE | WP | AM | PG (protected mode + paging)
- CR4: PAE | OSFXSR | OSXMMEXCPT
- EFER: LME | LMA | SCE | NX (64-bit mode enabled)
- CR3: Points to PML4 at 0x1000

## Build System (build.rs)

The VMM's `build.rs` automatically builds both FluxOS and guest-apps before compiling the VMM crate. This ensures integration tests always have up-to-date guest binaries.

### What build.rs does:

1. **Builds FluxOS** (`hyperflux-fluxos/`)
   - `cargo build --release` targeting `x86_64-unknown-none`
   - Converts ELF to flat binary via `objcopy -O binary`
   - Output: `hyperflux-fluxos/target/x86_64-unknown-none/release/hyperflux-fluxos.bin`

2. **Builds guest-apps examples** (`hyperflux-guest-apps/`)
   - Builds each example listed in `GUEST_APPS_EXAMPLES`: `print_exit`, `counter`
   - `cargo build --release --example <name>` targeting `x86_64-unknown-none`
   - Converts each ELF to flat binary via `objcopy`
   - Output: `hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/<name>.bin`

3. **Tracks source changes** via `cargo:rerun-if-changed` for all `.rs` files, `Cargo.toml`, and `link.ld` in both crates

### Adding a new guest-app example:

1. Create `hyperflux-guest-apps/examples/<name>.rs`
2. Add `"<name>"` to `GUEST_APPS_EXAMPLES` in `build.rs`
3. Add a corresponding integration test in `fluxos_integration.rs`

## Tests

```bash
cargo test -p hyperflux-vmm -- --test-threads=1
```

Runs 19 tests total: 9 unit tests + 10 integration tests.

**Note**: `--test-threads=1` is required because KVM-based tests cannot run concurrently on the same machine.

### Unit Tests (9 tests in src/)

Tests for VM creation, vCPU setup, memory allocation, KVM context, and control plane operations.

### Integration Tests (10 tests in tests/)

| Test | Description |
|------|-------------|
| `test_fluxos_boot` | FluxOS boots on 1 vCPU, prints boot message or halts |
| `test_multi_vcpu_boot` | FluxOS boots on 2 vCPUs, both halt cleanly |
| `test_control_plane_initialization` | Control plane initializes vCPUs as Dormant |
| `test_request_park_state_transition` | Activate → RequestPark state transitions |
| `test_mmio_write_simulation` | MMIO write to control plane address |
| `test_fluxos_voluntary_yield` | FluxOS signals YIELD via control port I/O |
| `test_vcpu_id_identification` | 4 vCPUs each correctly identify their ID |
| `test_vcpu_state_lifecycle` | Full state lifecycle across 4 vCPUs |
| `test_guest_app_print_exit` | Guest app spawns thread, joins, exits |
| `test_guest_app_counter` | 4 threads increment AtomicU32 to 40 |

### Test Helpers

- `load_fluxos_binary()` - Loads FluxOS `.bin` from build output
- `load_guest_app_binary(name)` - Loads guest-app example `.bin` by name
- `run_guest_app(binary, max_iterations)` - Runs a single-vCPU VM, collects serial output until halt
- `collect_serial_output(vm, vcpu_id, max_iterations)` - Collects serial output from a specific vCPU

## Future Work

- vCPU hotplug at runtime (add/remove vCPUs dynamically)
- Core migration: move vCPU execution between host physical cores
- Per-vCPU APIC configuration for interrupt-driven multi-core guests
- Latency measurement instrumentation for vCPU operations
- Host-side scaling policy loop (kFlux prototype)
