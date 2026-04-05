#![cfg_attr(not(feature = "std"), no_std)]

pub const FORCED_PREEMPT_VECTOR: u8 = 0x20;

pub mod control;
pub mod layout;
pub mod metrics;
pub mod net;
pub mod vmem;

pub use control::*;
pub use layout::*;
pub use metrics::*;
pub use net::*;
pub use vmem::*;

pub use layout::{
    MAX_PROBES_PER_BLOCK, METRICS_BASE, METRICS_BLOCK_SIZE, METRICS_FLAG_SEALED, METRICS_MAGIC,
    METRICS_VERSION, MetricsBlockHeader, MetricsProbe, VCPU_ARCHITECTURAL_CAP,
    MAX_SUPPORTED_VCPUS, metrics_block_addr,
};
pub use control::VCPU_BOOT_STACK_SIZE;
