//! FluxOS TPC-H Q1 adapter.
//!
//! The shared Q1 kernel and protocol live under `eval/tpch/tpch-q1-common`.
//! FluxOS-specific dataset loading and movable-uThread execution live under
//! `eval/tpch/src/fluxos/`; this crate remains the build/package hook used by
//! the existing HyperFlux guest-app workspace.

#![cfg_attr(not(test), no_std)]

#[cfg(not(test))]
extern crate alloc;

pub use tpch_q1_common::{
    AggAccum, Dataset, GROUP_KEYS, N_GROUPS, Q1_PORT, Q1_REPLY_LEN, Q1_REQUEST_LEN,
    Q1_SHIPDATE_CUTOFF, SHUTDOWN_SENTINEL, YIELD_EVERY, build_q1_reply, build_q1_request,
    group_index, merge_into, merge_partials, parse_q1_request, partition_bounds,
    scan_chunk as scan_chunk_without_yield, worker_count_from_max_vcpus,
};

#[cfg(not(test))]
#[path = "../../../../eval/tpch/src/fluxos/q1_runtime.rs"]
mod q1_runtime;

#[cfg(not(test))]
pub use q1_runtime::{Arc, execute_q1, execute_q1_for_request, load_dataset, scan_chunk};

#[cfg(test)]
pub use tpch_q1_common::scan_chunk;
