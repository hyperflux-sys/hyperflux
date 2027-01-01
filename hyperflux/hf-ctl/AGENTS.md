# hf-ctl

Standalone CLI for Fluxion's newline-delimited JSON Unix-socket protocol.
`src/main.rs` owns CLI parsing and dispatch; `src/config.rs` owns TOML parsing and
overrides. The library, which [the tools](../../toolings/AGENTS.md) use too, owns
socket I/O (`src/client.rs`) and the `core_stats` answer (`src/core_stats.rs`). Use
command `--help` for current flags and repo-root `configs/hyperflux/` for runnable
configuration patterns.

## Identity and configuration

Lifecycle commands require exactly one of `--id`, `--uuid`, or `--name`.
`vm_id` is local to one daemon execution; `uuid` is durable across persistence
and migration; `name` is a unique human alias; labels are non-unique group metadata.
Preserve the hidden legacy `--vm` compatibility path when touching selectors.

`run --config` accepts a bare single-VM table or a `[[vm]]` array. CLI overrides
apply to single-VM configs. Resolve TOML ELF and attachment paths relative to the
config directory; resolve CLI paths relative to the caller's working directory.
Canonicalize host paths before sending them to Fluxion.

`max_cores` is configured vCPU width, `guaranteed_cores` is the reservation floor,
and `allowed_cores` constrains physical placement without changing width.
`spinning_vcpus` affects voluntary guest idle yield only; forced parking still wins.
`time_slice_us` is how long a thread may run while others of its VM wait for the vCPU; the
class sets the default, and 0 turns the interrupts off.
Boot returns `BootPending`; the scheduler subsequently admits the first vCPU.
Use `schedule`/`deschedule` for benchmark operations that wait for host completion.

Networked workloads must request Packet and supply IP/MAC identity. MTU is the
workload request; `jumbo_frame` is infrastructure policy. Network CLI overrides
merge individual fields and preserve config identity. `disabled` clamps effective
MTU to 1500; other modes remain subject to backend admission.

## Wire and output contract

The default socket is `/var/run/fluxion.sock`, overridable with `--socket`. It
admits root, the user who started Fluxion (also under sudo), and the group given
to Fluxion with `--socket-group`.
Send one JSON line and read one JSON response under the socket timeout. A connection
can carry any number of such exchanges, one at a time. Responses contain `success`,
`message`, and optional `data`. Preserve machine-readable output; `tsc-freq` prints
only calibrated Hz.

The CLI intentionally has no VMM/common dependency. Keep protocol changes in sync
with [`fluxion/src/control.rs`](../fluxion/src/control.rs); a test in
`fluxion/src/monitor.rs` checks the `core_stats` types. Use `just test hf-ctl`
for parsing, request construction, and config override coverage.
