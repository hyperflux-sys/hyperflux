# HyperFlux

HyperFlux runs serverless workloads in KVM virtual machines and moves physical
cores between them at microsecond timescales. Guest programs are written for
FluxOS, the guest runtime; there is no Linux in the guest. A vCPU is a host
thread running `KVM_RUN`; active capacity comes from assigning physical cores
through kFlux shared memory or the `sched_setaffinity` fallback.

## Find the relevant context

- For implementation, use the workspace and affected component guides below.
  API signatures, constants, dependencies, and test inventories live in source.
- To run benchmarks, use [docs/reproducing.md](docs/reproducing.md). Update it and
  the `bench/` or `eval/` index when you add, remove, or rename one.

| Guide | Scope |
| --- | --- |
| [Workspace](hyperflux/AGENTS.md) | Host/guest build boundaries |
| [Fluxion](hyperflux/fluxion/AGENTS.md) | Dataplane, VM lifecycle, core policy, Packet routing |
| [VMM](hyperflux/hyperflux-vmm/AGENTS.md) | KVM, memory, control plane, kFlux bindings |
| [FluxOS](hyperflux/hyperflux-fluxos/AGENTS.md) | Guest scheduling, preemption, allocation, TCP/IP |
| [Standard library](hyperflux/fluxos-std/AGENTS.md) | Rust `std` for guests |
| [kFlux](hyperflux/kflux/AGENTS.md) | Kernel arbitration, generations, cpuidle |
| [Common](hyperflux/hyperflux-common/AGENTS.md) | Host/guest ABI and ownership |
| [Guest apps](hyperflux/hyperflux-guest-apps/AGENTS.md) | Workloads and guest test fixtures |
| [Tools for agents](hyperflux/apps/agent-tools/AGENTS.md) | Programs that agents call over the network, on the Rust standard library |
| [hf-ctl](hyperflux/hf-ctl/AGENTS.md) | CLI and configuration semantics |
| [Tools](toolings/AGENTS.md) | `hf-cmon` and other tools built on the hf-ctl library |

## Project constraints

- Never modify code under any `deps/` directory. These are reference implementations.
- FluxOS, Fluxion, and kFlux are trusted provider components; guest applications
  are untrusted. Preserve KVM isolation and per-VM shared-memory ownership.
- Coordinate parking with the guest before reclaiming a core. Work on inactive
  vCPUs must remain movable or have an explicit progress path. Preserve bounded
  state transitions and timeout handling when acknowledgement fails.
- Avoid global locks in the host control loop. Validate latency-sensitive changes
  against the relevant benchmark, keeping measurement conditions and raw evidence.
- Networking is off by default. A VM that needs it sets `Packet` mode explicitly.

Targets are roughly 10–50 μs for activation, parking, and cross-VM reallocation,
5 μs for the control loop, and under 5 μs for a kFlux shared-memory command.
These are targets, not measured guarantees.

## Build and validation

The [Justfile](Justfile) names the groups of commands: `just` lists them, and
`just --list build` the commands in one. Each group is a file next to what it runs.
Keep them small: add a command only if people run it often and it has few options,
and document other scripts where they are. `just build host` builds host Rust crates;
`just build kflux` builds the kernel module; `just build` does both. `just setup`
checks prerequisites. `just setup install` changes the host and is only needed when
preparing a machine. [rust-toolchain.toml](rust-toolchain.toml)
pins the compiler, rustfmt, clippy, and guest target; a `RUSTUP_TOOLCHAIN`
variable or `rustup override` silently replaces the pin, so unset them here.

Choose the affected suite: `just test common`, `just test fluxion`, `just test vmm`,
`just test fluxos`, or `just test hf-ctl`. They take options for `cargo test`, such as
a test name. `just test` includes the workspace's full automated coverage and the
Fluxion testing feature. KVM tests must run serially; direct Cargo invocations belong
in `hyperflux/` and use `-- --test-threads=1`.

`scripts/lint.sh` checks formatting and lints for Rust, shell and Python with the
versions CI uses. CI also builds everything and runs the tests that need neither
kFlux nor special hardware; see [.github/workflows](.github/workflows). It leaves
out a few VM tests that need more CPUs; `scripts/vm-tests.sh` lists them. A change
runs only the jobs it can affect, and Markdown runs none; `scripts/ci-changes.sh`
has the rules. Update them when a job starts to read files that they leave out.

Continue through relevant validation and fixes within the requested scope.
Documentation-only edits need link, instruction, and diff checks, not VM builds
or benchmarks. Live kFlux and NIC tests are opt-in and can change kernel/network
state; use the component's setup and cleanup instructions when that testing is
part of the authorized task. Report unavailable validation as a limitation.

## Maintain instructions

Keep project-wide constraints here and component-specific contracts in the nearest
`AGENTS.md`. Put lengthy conditional procedures behind links that say when to read
them. Update instructions when a change invalidates them; avoid copying source
inventories or volatile project status into guides.

