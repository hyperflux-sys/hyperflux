//! Fluxion library crate.
//!
//! Exposes the dataplane, control, managed_vm, and topology modules for
//! integration testing. The `main.rs` binary depends on this lib target.

pub mod control;
pub mod dataplane;
pub mod managed_vm;
pub mod topology;
#[cfg(feature = "lazy-mem")]
pub mod warm_pool;
