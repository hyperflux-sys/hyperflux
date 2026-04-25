//! Shared workload-driver helpers for LC-microservice integration tests.
//!
//! ## Extraction
//!
//! The arrival-process RNG + latency-analysis + `RequestSample`
//! helpers have been extracted to the standalone `eval-lc-common`
//! crate so that the scenario runner
//! (`eval/scenarios/src/workloads/lc.rs`) and these legacy smoke
//! drivers share a single source-of-truth for load generation. Cadence
//! drift between the two consumers would be a silent colocation analysis
//! hazard.
//!
//! Re-exports below keep the existing `lc_pattern_{a,b}_driver.rs`
//! import paths (`common::lc_workload::{poisson_intervals, ...}`)
//! working byte-for-byte.
//!
//! ## What lives here (test-side only, not extracted)
//!
//! - Artifact I/O: `write_artifact`, `results_dir` — the hardcoded
//!   `/results/lc-pattern-a/*` output layout is meaningful only for the
//!   `hyperflux-vmm` dev-test tree, so these stay local.
//!
//! ## What does NOT live here (pattern-specific)
//!
//! Wire-protocol helpers (`send_one_request`, `send_shutdown_sentinel`,
//! `run_pattern_a_workload`) depend on Pattern A's specific framing
//! (8-byte request header, 40-byte reply). Pattern B uses a different
//! connection model (persistent worker-pool connections), so those
//! helpers live in their respective test files. If the wire protocol
//! converges across patterns in the future, move the shared send
//! helpers here.
//!
//! Test scaffolding (`spawn_task`, `recv_task`, `connect_any_with_timeout`,
//! `normalize_host_affinity`) is also pattern-specific and stays in the
//! individual test files.

#![allow(dead_code)]
// `tests/common/` is included by each test binary via `mod common;`. Any
// individual binary (e.g. lc_pattern_a_driver) may legitimately use only
// a subset of the re-exports below; silence the per-binary unused-import
// noise so the shared module stays a single, self-consistent surface.
#![allow(unused_imports)]

use std::fs;
use std::io::Write;
use std::path::PathBuf;

// -----------------------------------------------------------------------
// Re-exports from eval-lc-common (single source-of-truth).
// The legacy imports `common::lc_workload::{poisson_intervals, ...}` in
// lc_pattern_a_driver.rs / lc_pattern_b_driver.rs continue to work
// unchanged because every name below is still addressable through this
// module.
// -----------------------------------------------------------------------
pub use eval_lc_common::{
    RequestSample, assert_slo, next_unit, percentiles, poisson_intervals, step_function_intervals,
    unix_ts_seconds, xorshift64,
};

// -----------------------------------------------------------------------
// Artifact writer — hand-rolled JSON (no new deps). Test-side only:
// writes under `/results/lc-pattern-a/*` paths that are meaningful only
// within the hyperflux-vmm dev-test tree.
// -----------------------------------------------------------------------

pub fn results_dir(subdir: &str, tag: &str) -> PathBuf {
    // Working dir for cargo test is the package dir
    // (hyperflux-vmm). Walk up to the repo root (where /results/ lives).
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // hyperflux-vmm -> hyperflux -> repo root
    p.pop();
    p.pop();
    p.push("results");
    p.push("lc-pattern-a");
    p.push(subdir);
    p.push(tag);
    p
}

pub fn write_artifact(
    subdir: &str,
    tag: &str,
    pattern: &str,
    samples: &[RequestSample],
    e2e_cycles: &[u64],
    percentile_labels: &[&str],
    percentile_values: &[u64],
) -> PathBuf {
    let dir = results_dir(subdir, tag);
    fs::create_dir_all(&dir).expect("create results dir");
    let path = dir.join("latency_samples.json");

    let mut s = String::new();
    s.push_str("{\n");
    s.push_str(&format!("  \"schema_version\": 1,\n"));
    s.push_str(&format!("  \"subdir\": \"{}\",\n", subdir));
    s.push_str(&format!("  \"tag\": \"{}\",\n", tag));
    s.push_str(&format!("  \"pattern\": \"{}\",\n", pattern));
    s.push_str(&format!("  \"sample_count\": {},\n", samples.len()));

    s.push_str("  \"percentiles\": {\n");
    for (i, (label, value)) in percentile_labels
        .iter()
        .zip(percentile_values.iter())
        .enumerate()
    {
        s.push_str(&format!("    \"{}\": {}", label, value));
        if i + 1 < percentile_labels.len() {
            s.push(',');
        }
        s.push('\n');
    }
    s.push_str("  },\n");

    s.push_str("  \"e2e_cycles\": [");
    for (i, c) in e2e_cycles.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&c.to_string());
    }
    s.push_str("],\n");

    s.push_str("  \"samples\": [\n");
    for (i, sm) in samples.iter().enumerate() {
        s.push_str(&format!(
            "    {{\"request_id\": {}, \"accept_tsc\": {}, \"compute_start_tsc\": {}, \"compute_end_tsc\": {}, \"reply_done_tsc\": {}, \"host_submit_ns\": {}, \"host_reply_recv_ns\": {}, \"host_submit_tsc\": {}, \"rtt_ns\": {}}}",
            sm.request_id,
            sm.accept_tsc,
            sm.compute_start_tsc,
            sm.compute_end_tsc,
            sm.reply_done_tsc,
            sm.host_submit_ns,
            sm.host_reply_recv_ns,
            sm.host_submit_tsc,
            sm.rtt_ns
        ));
        if i + 1 < samples.len() {
            s.push(',');
        }
        s.push('\n');
    }
    s.push_str("  ]\n");
    s.push_str("}\n");

    let mut f = fs::File::create(&path).expect("create artifact file");
    f.write_all(s.as_bytes()).expect("write artifact");
    path
}
