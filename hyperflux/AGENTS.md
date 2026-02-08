# HyperFlux

Multi-vCPU KVM-based VMM for microsecond-scale VM core provisioning research.

## Purpose

HyperFlux is a research VMM exploring vertical scaling of virtual machines through rapid vCPU provisioning. The goal is to add/remove vCPUs in tens of microseconds, enabling fine-grained CPU resource allocation.

## Architecture

```
hyperflux/
├── hyperflux-common/    # Shared types (page tables, layout constants)
├── hyperflux-vmm/       # VMM implementation (KVM integration, vCPU management)
└── hyperflux-guest/     # Minimal test guest (bare metal halt loop)
```

## Key Abstractions

### Vm (hyperflux-vmm)

Multi-vCPU virtual machine with shared memory. Created with `Vm::new(VmConfig)` where config specifies vCPU count and memory size.

### VCpu (hyperflux-vmm)

Individual virtual CPU. Each vCPU can be run independently via `vcpu.run()` which returns `VcpuRunResult` indicating halt, I/O, or other exit reasons.

### MemoryRegion (hyperflux-vmm)

Page-aligned guest memory with identity-mapped page tables for x86_64 long mode.

## Building

```bash
cd hyperflux
cargo build --release
```

## Testing

```bash
cargo test -p hyperflux-vmm
```

## Future Extensions

- **vCPU Hotplug**: Add/remove vCPUs at runtime without VM pause
- **Core Migration**: Move vCPU execution between host cores
- **Latency Measurement**: Instrument vCPU creation/destruction timing
- **Scaling Policies**: Automatic vCPU scaling based on load

## References

- Reference implementation: `deps/hyperlight/` (for VMM design and some guest OS implementation) and `deps/juncton` (for LibOS implementation)
