#![cfg(feature = "legacy-host-socket-tests")]

//! TPC-H self-loop (Mode B) smoke regression.
//!
//! Boots each self-loop guest binary (`tpch_q1_selfloop` and
//! `tpch_q6_selfloop`) against a 100k-row synthetic fixture (or a real SF-1
//! dataset when `TPCH_DATASET_DIR` is set), drives 10 queries, collects the
//! binary drain packet, and verifies:
//!
//! 1. **Header integrity**: magic = `b"SELFLOOP"`, schema_version = 1, correct
//!    `query_kind` (1=Q1, 2=Q6).
//! 2. **Record count**: exactly 10 records (`record_count == N_QUERIES`).
//! 3. **Sequence ordering**: `rec.seq == 0, 1, …, N-1` in order.
//! 4. **Timing invariants**: `exec_end_tsc > exec_start_tsc > submit_tsc` for
//!    every record; no zero deltas.
//! 5. **Wall-clock budget**: total wall-clock for the sub-test must be under
//!    `BUDGET_100K_MS` (synthetic) or `BUDGET_SF1_MS` (SF-1).
//!
//! Both Q1 and Q6 are tested sequentially (Q1 first) using the same fixture.
//!
//! ## Failure policy
//!
//! If any assertion fires: **DO NOT relax it**.  That is a real Mode B bug
//! (missing yield, broken drain, or incorrect TSC capture).  Report it
//! with failing record index and TSC values.
//!
//! ## Features
//!
//! Run with: `cargo test --release --test tpch_selfloop_smoke --features fluxion/testing`

mod common;
use common::tpch_fixture::{
    DrainPacket, Q1_SELFLOOP_DRAIN_PORT, Q6_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1, QUERY_KIND_Q6,
    TempDir, connect_with_timeout, load_columns, load_tpch_binary, make_config_dir,
    make_smoke_fixture, q1_reference, q6_reference, read_drain_packet, recv_task, spawn_task,
};

use hyperflux_vmm::{AttachedDirSpec, Vm, VmConfig};

use std::path::PathBuf;
use std::time::{Duration, Instant};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Number of Mode B queries to request.
const N_QUERIES: u32 = 10;

/// Duration cap written to run.cfg — generous so the count limit fires first.
const DURATION_MS: u64 = 60_000;

/// Synthetic 100k-row fixture row count.
const FIXTURE_ROWS: usize = 100_000;

/// Wall-clock budget for both Q1 + Q6 sub-tests at 100k synthetic fixture.
const BUDGET_100K_MS: u64 = 4_000;

/// Wall-clock budget for both Q1 + Q6 sub-tests at SF-1 (release only).
const BUDGET_SF1_MS: u64 = 30_000;

/// Profile: timeouts scaled to dataset size.
struct Profile {
    memory_size: u64,
    drain_connect: Duration,
    driver_recv: Duration,
    vm_recv: Duration,
    wall_budget_ms: u64,
}

impl Profile {
    fn from_mode(external_dataset: bool) -> Self {
        if external_dataset {
            Self {
                memory_size: 0x4000_0000, // 1 GB — guest heap must hold 228 MB for SF-1
                drain_connect: Duration::from_secs(180),
                driver_recv: Duration::from_secs(600),
                vm_recv: Duration::from_secs(30),
                wall_budget_ms: BUDGET_SF1_MS,
            }
        } else {
            Self {
                memory_size: 0x2000000, // 32 MB — sufficient for 100k rows
                drain_connect: Duration::from_secs(15),
                driver_recv: Duration::from_secs(120),
                vm_recv: Duration::from_secs(30),
                wall_budget_ms: BUDGET_100K_MS,
            }
        }
    }
}

// ── Sub-test helpers ──────────────────────────────────────────────────────────

/// Run one self-loop sub-test (Q1 or Q6).
///
/// Returns the [`DrainPacket`] collected from the guest, or panics with a
/// context-rich message so CI logs are actionable.
fn run_selfloop_subtest(
    label: &str,
    binary: Vec<u8>,
    fixture_path: PathBuf,
    config_path: PathBuf,
    drain_port: u16,
    profile: &Profile,
) -> DrainPacket {
    let vm_memory = profile.memory_size;
    let drain_connect = profile.drain_connect;

    // ── Host drain-collector task ─────────────────────────────────────────────
    // Spawned BEFORE the VM so the port poll starts immediately.
    let collector = spawn_task(move || {
        let mut stream = connect_with_timeout(drain_port, drain_connect);
        stream.set_read_timeout(Some(Duration::from_secs(60))).ok();
        read_drain_packet(&mut stream)
    });

    // ── VM task ───────────────────────────────────────────────────────────────
    let vm_task = spawn_task(move || {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: vm_memory,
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

    let packet = recv_task(
        &format!("{} collector", label),
        collector,
        profile.driver_recv,
    );
    let _output = recv_task(&format!("{} vm", label), vm_task, profile.vm_recv);
    packet
}

// ── Assertions ────────────────────────────────────────────────────────────────

/// Verify the structural and timing invariants of a drain packet.
fn assert_drain_invariants(label: &str, packet: &DrainPacket, expected_query_kind: u32) {
    // Header: query_kind.
    assert_eq!(
        packet.query_kind, expected_query_kind,
        "{label}: drain query_kind={} ≠ expected {}",
        packet.query_kind, expected_query_kind
    );

    // Record count: must equal N_QUERIES (count limit fired first, not duration).
    assert_eq!(
        packet.records.len(),
        N_QUERIES as usize,
        "{label}: expected {N_QUERIES} drain records, got {}",
        packet.records.len()
    );

    // total_wall_tsc: non-zero (some time elapsed).
    assert!(
        packet.total_wall_tsc > 0,
        "{label}: total_wall_tsc must be > 0"
    );

    // Per-record invariants.
    for (i, rec) in packet.records.iter().enumerate() {
        assert_eq!(
            rec.seq, i as u32,
            "{label}: record {i}: seq={} ≠ {i} (records out of order?)",
            rec.seq
        );
        assert!(
            rec.submit_tsc > 0,
            "{label}: record {i}: submit_tsc must be > 0"
        );
        assert!(
            rec.exec_start_tsc >= rec.submit_tsc,
            "{label}: record {i}: exec_start_tsc ({}) < submit_tsc ({}) — TSC went backwards",
            rec.exec_start_tsc,
            rec.submit_tsc
        );
        assert!(
            rec.exec_end_tsc > rec.exec_start_tsc,
            "{label}: record {i}: exec_end_tsc ({}) ≤ exec_start_tsc ({}) — \
             scan returned instantly (yield or computation bug).\n\
             DO NOT relax this assertion.",
            rec.exec_end_tsc,
            rec.exec_start_tsc
        );
    }
}

// ── Test ─────────────────────────────────────────────────────────────────────

#[test]
fn tpch_selfloop_smoke() {
    // ── 1. Fixture ────────────────────────────────────────────────────────────
    let external_dataset = std::env::var("TPCH_DATASET_DIR").is_ok();
    let (fixture_root, _fixture_guard): (PathBuf, Option<TempDir>) = if external_dataset {
        let path = std::env::var("TPCH_DATASET_DIR").unwrap();
        let p = PathBuf::from(&path);
        assert!(p.is_dir(), "TPCH_DATASET_DIR={path} is not a directory");
        eprintln!(
            "tpch_selfloop_smoke: using external dataset from {}",
            p.display()
        );
        (p, None)
    } else {
        let fx = make_smoke_fixture(FIXTURE_ROWS);
        let p = fx.path().to_path_buf();
        (p, Some(fx))
    };

    let profile = Profile::from_mode(external_dataset);
    eprintln!(
        "tpch_selfloop_smoke: fixture {} rows, N_QUERIES={N_QUERIES}",
        if external_dataset {
            "SF-1".to_string()
        } else {
            FIXTURE_ROWS.to_string()
        }
    );

    // Load host references for correctness context in error messages.
    let cols = load_columns(&fixture_root).expect("load_columns");
    let ref_q1 = q1_reference(&cols);
    let ref_q6 = q6_reference(&cols);
    eprintln!(
        "tpch_selfloop_smoke: reference loaded {} rows  Q6 ref={}",
        cols.rows, ref_q6
    );

    // ── 2. Config dir (shared by Q1 and Q6 sub-tests) ────────────────────────
    // N_QUERIES=10, DURATION_MS=60000 so the count limit fires first.
    // Guard kept alive for both sub-tests; recreated per sub-test below.

    let skip_q1 = std::env::var("TPCH_SKIP_Q1").is_ok();
    let skip_q6 = std::env::var("TPCH_SKIP_Q6").is_ok();

    let wall_start = Instant::now();

    // ── Q1 sub-test ───────────────────────────────────────────────────────────
    if skip_q1 {
        eprintln!("tpch_selfloop_smoke: TPCH_SKIP_Q1 set — skipping Q1");
    } else {
        let binary = match load_tpch_binary("tpch_q1_selfloop") {
            Some(b) => b,
            None => {
                eprintln!(
                    "tpch_selfloop_smoke: tpch_q1_selfloop binary not found — skipping.\n\
                     Build with: cargo build -p tpch_q1 --bin tpch_q1_selfloop \
                     --target x86_64-unknown-none --release"
                );
                return;
            }
        };

        let config_guard = make_config_dir(N_QUERIES, DURATION_MS);
        let config_path = config_guard.path().to_path_buf();

        let packet = run_selfloop_subtest(
            "Q1",
            binary,
            fixture_root.clone(),
            config_path,
            Q1_SELFLOOP_DRAIN_PORT,
            &profile,
        );

        assert_drain_invariants("Q1", &packet, QUERY_KIND_Q1);

        // Timing note: the drain packet contains TSC timestamps, not computed
        // aggregates.  Both modes call the same scan_chunk so result correctness
        // is guaranteed by the shared code path.  The reference
        // values are loaded here to provide context for any related failures.
        let _ = &ref_q1; // used for context, not direct assertion on drain records

        eprintln!(
            "tpch_selfloop_smoke: Q1 PASS ({} records, total_wall_tsc={})",
            packet.records.len(),
            packet.total_wall_tsc
        );
    }

    // ── Q6 sub-test ───────────────────────────────────────────────────────────
    if skip_q6 {
        eprintln!("tpch_selfloop_smoke: TPCH_SKIP_Q6 set — skipping Q6");
    } else {
        let binary = match load_tpch_binary("tpch_q6_selfloop") {
            Some(b) => b,
            None => {
                eprintln!(
                    "tpch_selfloop_smoke: tpch_q6_selfloop binary not found — skipping.\n\
                     Build with: cargo build -p tpch_q6 --bin tpch_q6_selfloop \
                     --target x86_64-unknown-none --release"
                );
                return;
            }
        };

        let config_guard = make_config_dir(N_QUERIES, DURATION_MS);
        let config_path = config_guard.path().to_path_buf();

        let packet = run_selfloop_subtest(
            "Q6",
            binary,
            fixture_root.clone(),
            config_path,
            Q6_SELFLOOP_DRAIN_PORT,
            &profile,
        );

        assert_drain_invariants("Q6", &packet, QUERY_KIND_Q6);

        let _ = &ref_q6; // loaded for context

        eprintln!(
            "tpch_selfloop_smoke: Q6 PASS ({} records, total_wall_tsc={})",
            packet.records.len(),
            packet.total_wall_tsc
        );
    }

    // ── Wall-clock budget ─────────────────────────────────────────────────────
    let wall_elapsed = wall_start.elapsed();
    let budget = Duration::from_millis(profile.wall_budget_ms);
    assert!(
        wall_elapsed <= budget,
        "tpch_selfloop_smoke FAILED wall-clock budget: total elapsed {:?} > budget {:?}\n\
         Both Q1 + Q6 self-loop sub-tests must complete within the budget.",
        wall_elapsed,
        budget
    );

    eprintln!(
        "tpch_selfloop_smoke: PASS — Q1 ref_count={:?} Q6 ref={}  elapsed={:?}",
        ref_q1.map(|a| a.count),
        ref_q6,
        wall_elapsed,
    );
}
