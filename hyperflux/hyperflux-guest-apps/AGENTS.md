# Guest applications

Bare-metal examples and test fixtures linked against FluxOS. This crate is
excluded from the host workspace and targets `x86_64-unknown-none`.

Use public `thread`, `sync`, `time`, `net`, and `hint` APIs for workloads.
Use `fluxos::experimental` for probes and allocator/runtime-sensitive tests.
Advisory task class and parallelism hints are metadata-only.

A server with a thread per connection uses `TcpListener::serve`. In a loop of your
own, close the connection and go on when there is no memory for its thread: a server
that leaves the loop accepts nobody until the VM is restarted.

## Add or change an example

Follow an existing `examples/` fixture with the needed entry style.
`entry!(main)` provides `_start` and the panic handler; do not define duplicates.
Use the raw `_start` pattern in `simple_halt.rs` only for tests needing manual boot.

Register a new binary in this crate's `Cargo.toml` and in `GUEST_APPS_EXAMPLES`
in [`hyperflux-vmm/build.rs`](../hyperflux-vmm/build.rs). That script builds guest
fixtures during host builds. Add behavior coverage to the appropriate VMM integration
suite when the fixture introduces a new tested contract. Existing API fixtures
live under `examples/api/`; workload/probe names and paths are in the manifest.
Tests find guests through
[`tests/common/guests.rs`](../hyperflux-vmm/tests/common/guests.rs), which fails when
a program is missing. Do not skip a test for that: a skipped test counts as passed.

Guests link with FluxOS's [`fluxos.ld`](../hyperflux-fluxos/fluxos.ld), which places
guest code at `GUEST_CODE_START` and exports BSS bounds; a guest keeps no linker script
of its own. Name it exactly once, as `-Tfluxos.ld` in `.cargo/config.toml` or in the
guest's `build.rs`; a second copy breaks the BSS bounds. Build a guest from its workspace
directory: Cargo reads `.cargo/config.toml` from where it runs, so `--manifest-path` from
the repository root drops the code-generation flags there. Keep entry/linker changes consistent with [common memory geometry](../hyperflux-common/AGENTS.md)
and [FluxOS boot](../hyperflux-fluxos/AGENTS.md).

For Packet benchmarks, `net_bench_client` and `net_bench_server` keep RTT payloads
at most 16 KiB on stack. Throughput buffers are heap-backed and configurable up to
128 KiB; keep large chunks off the guest stack. Follow Packet configuration and
measurement requirements in the root guide.
