#![cfg_attr(not(feature = "std"), no_std)]

pub const FORCED_PREEMPT_VECTOR: u8 = 0x20;

pub mod attached_dir;
pub mod bench_stats;
pub mod cache;
pub mod control;
pub mod host_events;
pub mod layout;
pub mod metrics;
pub mod net;
pub mod runtime_transfer;
pub mod tcache;
pub mod telemetry;
pub mod transfer_probe;
pub mod vmem;

pub use attached_dir::*;
pub use control::*;
pub use layout::*;
pub use metrics::*;
pub use net::*;
pub use telemetry::*;
pub use vmem::*;

pub use control::VCPU_BOOT_STACK_SIZE;
pub use layout::{
    MAX_PROBES_PER_BLOCK, MAX_SUPPORTED_VCPUS, METRICS_BASE, METRICS_BLOCK_SIZE,
    METRICS_FLAG_SEALED, METRICS_MAGIC, METRICS_VERSION, MetricsBlockHeader, MetricsProbe,
    VCPU_ARCHITECTURAL_CAP, metrics_block_addr,
};
