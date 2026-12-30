# Rust workspace

Host workspace members are `hyperflux-common`, `hyperflux-vmm`, `fluxion`, and
`hf-ctl`. FluxOS and guest apps are excluded Cargo projects targeting
`x86_64-unknown-none`; kFlux is a separate C kernel module. Guests that use the Rust
standard library target `x86_64-unknown-fluxos` instead; see [fluxos-std](fluxos-std/AGENTS.md).

`hyperflux-vmm/build.rs` builds FluxOS, registered guest examples and the TPC-H guests as
part of host builds, and with the feature `std-guests` also the standard library and the
guests that test it. Changes to guest fixtures can therefore affect VMM builds and tests.
Use the root [build guidance](../AGENTS.md#build-and-validation) and
[Justfile](../Justfile) for commands, and the affected crate's `AGENTS.md` for
contracts. Cargo manifests and build scripts own dependency and target details.

A guest ELF compiles FluxOS together with its application, and Cargo reads
`[profile]` only from the workspace root. Every guest workspace root therefore
declares the release profile in `hyperflux-fluxos/Cargo.toml`;
`hyperflux-vmm/tests/guest_build_profile.rs` checks the guests in this repository,
and FluxOS's build script warns when it is compiled size-optimized. Measurements
taken with differently built guests do not compare.
