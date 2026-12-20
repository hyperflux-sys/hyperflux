//! Offline analysis files derived from a finished snapshot.
//!
//! * [`harvest`] — fills the donor-throughput and recovery fields that
//!   Fluxion leaves at defaults in `harvest_event` records and writes
//!   `derived/harvest-enriched.jsonl`.
//! * [`phase_summary`] — per-phase latency, throughput and policy counters,
//!   written as `derived/phase-summary.json` and `.md`.

pub mod harvest;
pub mod phase_summary;
