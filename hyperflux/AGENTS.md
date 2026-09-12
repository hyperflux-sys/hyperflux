# Rust workspace

Host workspace members are `hyperflux-common`, `hyperflux-vmm`, `fluxion`, and
`hf-ctl`. FluxOS and guest apps are excluded Cargo projects targeting
`x86_64-unknown-none`; kFlux is a separate C kernel module.

`hyperflux-vmm/build.rs` builds FluxOS and registered guest examples as part of
host builds. Changes to guest fixtures can therefore affect VMM builds and tests.
Use the root [build guidance](../AGENTS.md#build-and-validation) and
[Justfile](../Justfile) for commands, and the affected crate's `AGENTS.md` for
contracts. Cargo manifests and build scripts own dependency and target details.
