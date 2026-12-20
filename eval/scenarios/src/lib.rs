//! Scenario runner for colocation experiments.
//!
//! This crate is the orchestration spine that drives a canonical
//! colocation scenario end-to-end: it parses a scenario JSON, spawns a
//! Fluxion daemon in-process (via `fluxion::testing::FluxionDaemonHandle`),
//! creates + boots the VMs listed in the scenario, runs each VM's
//! workload driver in a dedicated thread, drains telemetry into a
//! standard snapshot directory (via `eval-snapshots`), and tears down
//! the daemon cleanly at the end.
//!
//! # Layout
//!
//! * [`config`] — serde deserialization for `docs/reference/scenarios-schema.md`
//!   v1 JSON, plus validation rules.
//! * [`workloads`] — the [`workloads::Workload`] trait that the
//!   LC, TPC-H and adversarial adapters implement. Also contains the
//!   no-op stub used by `--workload-noop`.
//! * [`orchestrator`] — daemon + 3-VM lifecycle glue.
//! * [`snapshot`] — snapshot directory creation + manifest finalization
//!   (thin wrapper around `eval-snapshots`).
//! * [`client_clock`] — the runner's use of the shared two-host TSC map
//!   (`eval/common/tsc-sync`).
//! * [`derive`] — offline analysis files derived from a finished snapshot.
//!
//! The `colocation-runner` binary lives under `src/bin/` and is the
//! CLI entry point for all scenario executions.

pub mod client_clock;
pub mod config;
pub mod derive;
pub mod orchestrator;
pub mod snapshot;
pub mod workloads;

// Top-level re-exports keep adapter imports short.
pub use config::{
    ActuationMode, AdversarialVariant, LcPattern, LoadShape, Scenario, ScenarioError,
    TelemetryConfig, VmConfig, VmRole, WorkloadKind,
};
pub use orchestrator::{Orchestrator, OrchestratorError, RunMode, RunReport};
pub use workloads::{Workload, WorkloadContext, WorkloadError, WorkloadFactory};
