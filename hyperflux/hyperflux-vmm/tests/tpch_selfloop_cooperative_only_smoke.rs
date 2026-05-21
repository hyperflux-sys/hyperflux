#![cfg(feature = "legacy-host-socket-tests")]

//! TPC-H self-loop (Mode B) cooperative-only smoke regression.
//!
//! Boots `tpch_q1_selfloop` under the `fluxion/cooperative-only` feature
//! (no forced preemption) and verifies that the guest loop completes within a
//! wall-clock budget, proving that `YIELD_EVERY=4096` is still honoured in
//! Mode B — i.e., the shared `scan_chunk` cooperative-yield discipline works
//! end-to-end through the self-loop path.
//!
//! ## Why this test matters
//!
//! Under cooperative-only scheduling the FluxOS park-ack mechanism can only
//! drain harvest windows at explicit `yield_now()` call sites.  Mode B calls
//! the SAME `scan_chunk` as Mode A, so the yield cadence is identical.  This
//! test is the explicit gate for that invariant.
//!
//! - Small N (3 queries, 5 s cap) keeps wall-clock flakiness low on slow CI.
//! - If the guest fails to yield, the test exceeds `QUERY_BUDGET_MS` — which
//!   is a real bug, NOT a test configuration problem.
//!
//! ## Failure policy
//!
//! If the wall-clock budget fires: **DO NOT increase the timeout**.  File a
//! report with the elapsed time; the root cause is a missing
//! `yield_now()` in `scan_chunk` (shared by Mode A and Mode B).
//!
//! ## Features
//!
//! Run with:
//!   `cargo test --release --test tpch_selfloop_cooperative_only_smoke \
//!    --features fluxion/testing,fluxion/cooperative-only`

mod common;
use common::tpch_fixture::{
    Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1, connect_with_timeout, load_tpch_binary, make_config_dir,
    make_smoke_fixture, read_drain_packet, recv_task, spawn_task,
};

use hyperflux_vmm::{AttachedDirSpec, Vm, VmConfig};

use std::time::{Duration, Instant};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Number of Mode B queries — small to stay well under the wall-clock budget.
const N_QUERIES: u32 = 3;

/// Duration cap written to run.cfg — generous so the count limit fires first.
const DURATION_MS: u64 = 5_000;

/// Synthetic dataset row count.
const FIXTURE_ROWS: usize = 100_000;

/// Total wall-clock budget for N_QUERIES self-loop queries under cooperative-only.
///
/// Under cooperative-only + 100k rows × 3 queries this must complete comfortably.
/// If it doesn't, `scan_chunk` is missing `yield_now()` calls.
/// DO NOT increase this to paper over a yield invariant violation.
const QUERY_BUDGET_MS: u64 = 2_000;

// ── Test ─────────────────────────────────────────────────────────────────────

#[test]
fn tpch_selfloop_cooperative_only_smoke() {
    // ── 1. Fixture ────────────────────────────────────────────────────────────
    let fixture = make_smoke_fixture(FIXTURE_ROWS);
    let fixture_path = fixture.path().to_path_buf();

    // ── 2. Config dir ─────────────────────────────────────────────────────────
    let config_guard = make_config_dir(N_QUERIES, DURATION_MS);
    let config_path = config_guard.path().to_path_buf();

    // ── 3. Load binary ────────────────────────────────────────────────────────
    let binary = match load_tpch_binary("tpch_q1_selfloop") {
        Some(b) => b,
        None => {
            eprintln!(
                "tpch_selfloop_cooperative_only_smoke: tpch_q1_selfloop binary not found — \
                 skipping.\n\
                 Build with: cargo build -p tpch_q1 --bin tpch_q1_selfloop \
                 --target x86_64-unknown-none --release"
            );
            return;
        }
    };

    // ── 4. Host drain-collector task ──────────────────────────────────────────
    let query_start = Instant::now();

    let collector = spawn_task(move || {
        let mut stream = connect_with_timeout(Q1_SELFLOOP_DRAIN_PORT, Duration::from_secs(15));
        stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
        read_drain_packet(&mut stream)
    });

    // ── 5. VM task ────────────────────────────────────────────────────────────
    let vm_task = spawn_task(move || {
        let config = VmConfig {
            num_vcpus: 1,
            attached_dirs: vec![
                AttachedDirSpec {
                    label: "data".into(),
                    host_path: fixture_path,
                },
                AttachedDirSpec {
                    label: "config".into(),
                    host_path: config_path,
                },
            ],
            ..VmConfig::default()
        };
        let mut vm = Vm::new(config).expect("Vm::new");
        let loaded = vm.load_elf(&binary).expect("load_elf");
        vm.setup_vcpus(loaded.entry_point).expect("setup_vcpus");
        vm.activate_on_core(0, 0);
        vm.run().expect("vm.run")
    });

    // ── 6. Collect results ────────────────────────────────────────────────────
    let packet = recv_task("collector", collector, Duration::from_secs(30));
    let _vm_output = recv_task("vm", vm_task, Duration::from_secs(10));

    let query_elapsed = query_start.elapsed();

    // ── 7. Cooperative-yield wall-clock gate ──────────────────────────────────
    //
    // This is the ENFORCEMENT MECHANISM for the cooperative-yield invariant in Mode B.
    // Under cooperative-only, `scan_chunk` MUST call `yield_now()` every
    // YIELD_EVERY=4096 rows.  If it does, 100k × 3 completes in well under
    // QUERY_BUDGET_MS.  If it doesn't, this test times out — which is correct.
    // DO NOT increase QUERY_BUDGET_MS.
    assert!(
        query_elapsed <= Duration::from_millis(QUERY_BUDGET_MS),
        "tpch_selfloop_cooperative_only_smoke FAILED: {N_QUERIES} Q1 self-loop queries took \
         {:?} (budget {QUERY_BUDGET_MS} ms under cooperative-only).\n\
         scan_chunk MUST call yield_now() every YIELD_EVERY=4096 rows (cooperative-yield invariant).\n\
         DO NOT increase the timeout — fix the yield in eval/tpch/src/fluxos/q1_runtime.rs scan_chunk().",
        query_elapsed
    );

    // ── 8. Header and structural invariants ───────────────────────────────────
    assert_eq!(
        packet.query_kind, QUERY_KIND_Q1,
        "cooperative_only_smoke: drain query_kind={} ≠ QUERY_KIND_Q1={}",
        packet.query_kind, QUERY_KIND_Q1
    );
    assert_eq!(
        packet.records.len(),
        N_QUERIES as usize,
        "cooperative_only_smoke: expected {N_QUERIES} drain records, got {}",
        packet.records.len()
    );
    assert!(
        packet.total_wall_tsc > 0,
        "cooperative_only_smoke: total_wall_tsc must be > 0"
    );

    // ── 9. Per-record timing sanity ───────────────────────────────────────────
    assert_eq!(
        packet.records.len(),
        N_QUERIES as usize,
        "expected {N_QUERIES} records"
    );
    for (i, rec) in packet.records.iter().enumerate() {
        assert_eq!(
            rec.seq, i as u32,
            "cooperative_only_smoke: record {i}: seq={} ≠ {i}",
            rec.seq
        );
        assert!(
            rec.exec_start_tsc >= rec.submit_tsc,
            "cooperative_only_smoke: record {i}: exec_start_tsc ({}) < submit_tsc ({})",
            rec.exec_start_tsc,
            rec.submit_tsc
        );
        assert!(
            rec.exec_end_tsc > rec.exec_start_tsc,
            "cooperative_only_smoke: record {i}: exec_end_tsc ({}) ≤ exec_start_tsc ({})",
            rec.exec_end_tsc,
            rec.exec_start_tsc
        );
    }

    // fixture + config_guard dropped here → temp directories deleted
    eprintln!(
        "tpch_selfloop_cooperative_only_smoke: PASS — {N_QUERIES} queries, \
         elapsed={:?} (budget {QUERY_BUDGET_MS} ms)",
        query_elapsed
    );
}
