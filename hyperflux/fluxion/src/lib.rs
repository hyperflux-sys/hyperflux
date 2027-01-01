//! Fluxion library crate.
//!
//! Exposes the dataplane, control, managed_vm, and topology modules for
//! integration testing. The `main.rs` binary depends on this lib target.

pub mod client;
pub mod control;
pub mod dataplane;
#[cfg(feature = "dpdk-net")]
pub mod dpdk;
pub mod managed_vm;
pub mod monitor;
pub mod packet_service;
pub mod stopped_vm;
pub mod topology;
pub mod vcpu_spawner;
pub mod warm_pool;

/// Hash map for scheduler state the dataplane thread reads on every pass. Its
/// keys are trusted process-local identities, so a fast non-cryptographic
/// hasher is safe.
pub type FastHashMap<K, V> = std::collections::HashMap<K, V, foldhash::fast::RandomState>;

// Test-support surface. Gated on the `testing` feature so production
// builds never pull the tempfile dep or expose the in-process daemon
// handle. Consumers: `tests/daemon_e2e.rs` and `eval/scenarios/`.
#[cfg(feature = "testing")]
pub mod testing;
