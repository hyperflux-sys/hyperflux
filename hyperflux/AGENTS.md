# HyperFlux

Multi-vCPU KVM-based VMM for microsecond-scale VM core provisioning research.

## Purpose

HyperFlux is a research VMM exploring vertical scaling of virtual machines through rapid vCPU provisioning. The goal is to add/remove vCPUs in tens of microseconds, enabling fine-grained CPU resource allocation.

## Architecture

```
hyperflux/
├── hyperflux-common/        # Shared types (page tables, layout constants)
├── hyperflux-vmm/           # VMM implementation (KVM integration, vCPU management)
├── hyperflux-fluxos/        # FluxOS LibOS (guest kernel, threading, scheduling)
├── hyperflux-guest-apps/    # Example guest applications using FluxOS APIs
└── hyperflux-guest/         # Minimal test guest (legacy halt loop)
```

### Workspace Layout

- `hyperflux-common` and `hyperflux-vmm` are workspace members
- `hyperflux-fluxos` and `hyperflux-guest-apps` are excluded (target `x86_64-unknown-none`)
- `hyperflux-guest` is excluded (legacy, superseded by guest-apps)

## Key Abstractions

### Vm (hyperflux-vmm)

Multi-vCPU virtual machine with shared memory. Created with `Vm::new(VmConfig)` where config specifies vCPU count and memory size (default 8MB).

### VCpu (hyperflux-vmm)

Individual virtual CPU. Each vCPU can be run independently via `vcpu.run()` which returns `VcpuRunResult` indicating halt, I/O, or other exit reasons.

### MemoryRegion (hyperflux-vmm)

Page-aligned guest memory with identity-mapped page tables for x86_64 long mode.

### FluxOS LibOS (hyperflux-fluxos)

Library crate providing cooperative multithreading for guest applications:
- Per-vCPU local schedulers (no work-stealing yet)
- `spawn(entry) -> Result<JoinHandle, ()>` to create threads
- `yield_now()` for cooperative scheduling
- `JoinHandle::join()` for thread completion
- Context switching via callee-saved register save/restore

### Guest Applications (hyperflux-guest-apps)

Example binaries that link against FluxOS LibOS:
- `print_exit`: Spawns one thread, joins it, exits
- `counter`: 4 threads incrementing an AtomicU32 to 40

## Building

```bash
cd hyperflux
cargo build --release
```

## Testing

```bash
cargo test -p hyperflux-vmm -- --test-threads=1
```

This runs 25 tests total:
- 14 unit tests (control plane, VM creation, memory layout validation, guest I/O)
- 11 integration tests (FluxOS boot, multi-vCPU, control plane, threading via guest-apps)

The VMM build.rs automatically builds FluxOS and guest-apps examples.

## Future Work

- **Work-stealing**: Cross-vCPU task migration for load balancing
- **Preemptive scheduling**: Timer-based preemption within FluxOS
- **vCPU hotplug**: Add/remove vCPUs at runtime
- **Core migration**: Move vCPU execution between host cores
- **pthread bridge**: Map FluxOS threading API to pthread interface for app compatibility
- **Latency measurement**: Instrument vCPU creation/destruction timing
- **Scaling policies**: Automatic vCPU scaling based on load

## References

- Reference implementation: `deps/hyperlight/` (for VMM design and some guest OS implementation) and `deps/junction/` (for LibOS implementation)
