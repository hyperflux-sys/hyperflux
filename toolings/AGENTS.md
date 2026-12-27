# Tools

A Cargo workspace of its own, so that user-interface dependencies stay out of
Fluxion's lock file. A new tool is a member here and a row in
[README.md](README.md). Tools use the `hf_ctl` library for the socket and the wire
types, and depend on neither Fluxion nor the VMM.

## hf-cmon

One thread, no async runtime. It keeps one connection open and draws only after a
new sample, a key or a resize. `src/ui.rs` only reads the model;
`src/model.rs` turns totals into rates.

A monitor must not disturb what it shows: keep it off the VM cores and the
dataplane core (`src/placement.rs`), and keep its requests to ones that Fluxion
answers without the dataplane.

A VM keeps its colour while it lives. There are eight VM colours, whose order keeps
neighbours apart for colour-blind readers; do not add or reorder any without
checking that. Further VMs are grey and told apart by letter.

Run `cargo test` and `cargo clippy --all-targets` in `toolings/`. The tests need no
terminal, daemon or KVM.
