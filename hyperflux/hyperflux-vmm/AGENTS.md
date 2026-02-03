# hyperflux-vmm

Multi-vCPU KVM-based VMM implementation.

## Purpose

Provides the host-side VMM that creates and manages multi-vCPU virtual machines using Linux KVM. Key differentiator from single-vCPU VMMs: supports creating VMs with N vCPUs sharing the same memory space.

## Key Abstractions

### Vm (vm.rs)
Main VM struct managing vCPUs and memory.
- `Vm::new(VmConfig)` - Create VM with specified vCPU count and memory
- `load_code(&[u8])` - Load guest binary at GUEST_CODE_START
- `setup_vcpus(entry_point)` - Initialize all vCPUs for long mode
- `run_vcpu(id)` - Execute single vCPU until exit

### VCpu (vcpu.rs)
Individual vCPU wrapper.
- `setup_long_mode(pml4, rip, rsp)` - Configure x86_64 long mode
- `run()` - Execute until VM exit
- Each vCPU gets separate stack (offset by PAGE_SIZE * vcpu_id)

### KvmContext (kvm.rs)
KVM initialization and VM creation.
- Validates KVM API version (12)
- Checks KVM_CAP_USER_MEMORY capability
- `create_vm()` - Create new VM file descriptor

### MemoryRegion (memory.rs)
Guest physical memory management.
- Page-aligned allocation
- Identity-mapped 4-level page tables
- Single memory slot covering all guest memory

## x86_64 Long Mode Setup

Register configuration follows hyperlight patterns:
- CR0: PE | MP | ET | NE | WP | AM | PG (protected mode + paging)
- CR4: PAE | OSFXSR | OSXMMEXCPT
- EFER: LME | LMA | SCE | NX (64-bit mode enabled)
- CR3: Points to PML4 at 0x1000

## Tests

```bash
cargo test -p hyperflux-vmm
```

Integration test `test_run_multi_vcpu_halt` verifies 2-vCPU VM executes halt on both vCPUs.

## Future Work

- vCPU hotplug at runtime
- Per-vCPU APIC configuration for multi-core guests
- Memory-mapped I/O handling
