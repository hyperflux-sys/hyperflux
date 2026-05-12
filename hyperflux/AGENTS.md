# HyperFlux

Multi-vCPU KVM-based VMM for microsecond-scale VM core provisioning research.

## Purpose

HyperFlux is a research VMM exploring vertical scaling of virtual machines through rapid vCPU provisioning. The goal is to add/remove vCPUs in tens of microseconds, enabling fine-grained CPU resource allocation across VMs.

## Workspace Layout

- **Workspace members** (Rust edition 2024, shared dependencies): `hyperflux-common`, `hyperflux-vmm`, `fluxion`, `hf-ctl`
- **Excluded** (target `x86_64-unknown-none`): `hyperflux-fluxos`, `hyperflux-guest-apps`
- **Non-Cargo** (C, separate build): `kflux/`

For repository tree, build commands, and testing instructions, see the root [AGENTS.md](../AGENTS.md).

## Key Abstractions

### Vm (hyperflux-vmm)

Multi-vCPU virtual machine with shared memory. Created with `Vm::new(VmConfig)` where config specifies vCPU count and memory size (default 64MB).

### VCpu (hyperflux-vmm)

Individual virtual CPU. Each vCPU can be run independently via `vcpu.run()` which returns `VcpuRunResult` indicating halt, I/O, or other exit reasons.

### ControlPlane (hyperflux-vmm)

Busy-poll shared-memory control plane for vCPU coordination. Manages vCPU state machine (`Dormant` → `Activating(core_id)` → `Active(core_id)` → `Parking` → `Parked` / `Yielded`). Reads per-vCPU metrics (runqueue depth, queue delay, yield count, steal count) via volatile reads from mmap'd shared memory.

### Orchestrator (hyperflux-vmm)

Multi-VM core reallocation policy engine. Reads metrics from all VMs, identifies donors/needers based on queue delay thresholds, and produces `ReallocationDecision`s with hysteresis tracking.

### KfluxHandle (hyperflux-vmm)

Rust userspace bindings to the kFlux kernel module. Provides generation-tagged `stage_activate()`, `grant_state()`, `cancel_pending_activate()`, compatibility `activate()`, `deactivate()`, `park()`, and `spin_wait_complete()` via shared memory and IOCTLs.

### NetBackend (hyperflux-vmm)

Shared-memory network backend. New VMs default to networking disabled; benchmarked networked workloads must opt into `Packet`, which exposes Ethernet-frame TX/RX rings so FluxOS owns TCP/IP state and Fluxion can route frames through the packet service / DPDK backends. The old host-owned socket proxy is deprecated and must not be used for experiments.

See each crate's own `AGENTS.md` for detailed module breakdowns and API documentation.
