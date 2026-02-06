# hyperflux-fluxos

FluxOS - Lightweight guest LibOS for HyperFlux.

## Purpose

A minimal library OS that runs inside HyperFlux VMs, providing:
- uThread scheduling with per-vCPU local queues
- Safe parking protocol for vCPU management
- Voluntary yield for idle core reclamation
- MMIO-based control plane communication with VMM

## Architecture

FluxOS is a bare-metal Rust binary targeting x86_64-unknown-none. It runs in 64-bit long mode and communicates with the Fluxion VMM via MMIO.

## Building

```bash
rustup target add x86_64-unknown-none
cd hyperflux-fluxos
cargo build --release
```

Binary output: `target/x86_64-unknown-none/release/hyperflux-fluxos`

## Memory Layout

- Code loaded at 0x10000 (GUEST_CODE_START)
- Control plane at 0x30000 (CONTROL_PLANE_BASE)
- Per-vCPU stacks at STACK_TOP - (vcpu_id * VCPU_STACK_SIZE)

## Modules

- `sync`: Spinlock primitive
- `serial`: Debug output via port 0x3F8
- `thread`: uThread and ThreadContext structures
- `context`: Context switch assembly
- `sched`: Per-vCPU scheduler

## Control Plane

FluxOS polls MMIO at CONTROL_PLANE_BASE for commands:
- PARK_REQUEST: Enter safe state and acknowledge
- ACTIVATE: Resume scheduling

FluxOS writes status:
- RUNNING: Actively scheduling
- PARK_ACK: Safe to deschedule
- YIELD: No work, idle
