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
- **Ergonomic `entry!` macro**: Automatic BSS clearing, scheduler init, panic handler
- `spawn(entry) -> Result<JoinHandle, ()>` for function pointer threads
- `spawn_closure(Box<dyn FnOnce()>)` for closure-based threads with environment capture
- `yield_now()` for cooperative scheduling
- `JoinHandle::join()` for thread completion
- Per-vCPU local schedulers with work-stealing support
- Context switching via callee-saved register save/restore

### Guest Applications (hyperflux-guest-apps)

Example binaries demonstrating FluxOS APIs:

**Using `entry!` macro (modern API):**
- `print_exit`: Spawns one thread, joins it, exits (19 lines)
- `counter`: 4 threads incrementing an AtomicU32 to 40 (40 lines)
- `many_threads`: 40 threads in batches of 8 (49 lines)
- `stack_guard`: Stack overflow protection test (31 lines)
- `closure_spawn`: Closure-based thread spawning with value capture
- `simple_boot`: FluxOS boot test (single vCPU)

**Using raw `_start` (for low-level tests):**
- `simple_halt`: VMM infrastructure test

**Using `entry!(main, vcpus = N)` (multi-vCPU apps):**
- `percpu_test`: Multi-vCPU identification test
- `work_stealing`: Cross-vCPU work stealing demonstration

## Building

```bash
cd hyperflux
cargo build --release
```

## Testing

```bash
cargo test -p hyperflux-vmm -- --test-threads=1
```

This runs 31 tests total:
- 15 unit tests (control plane, VM creation, memory layout validation, guest I/O)
- 16 integration tests (FluxOS boot, multi-vCPU, control plane, threading, closure spawn)

The VMM build.rs automatically builds FluxOS and guest-apps examples.

## Future Work

- **Preemptive scheduling**: Timer-based preemption within FluxOS
- **vCPU hotplug**: Add/remove vCPUs at runtime
- **Core migration**: Move vCPU execution between host cores
- **pthread bridge**: Map FluxOS threading API to pthread interface for app compatibility (partially addressed by `entry!` macro)
- **Latency measurement**: Instrument vCPU creation/destruction timing
- **Scaling policies**: Automatic vCPU scaling based on load
- **Work-stealing optimizations**: Improved load balancing across vCPUs

## References

- Reference implementation: `deps/hyperlight/` (for VMM design and some guest OS implementation) and `deps/junction/` (for LibOS implementation)
