//! TPC-H default-mode smoke regression.
//!
//! Boots `tpch_q1` then `tpch_q6` under default FluxOS scheduling (forced
//! preempt enabled) and verifies result correctness against a host-side
//! reference computation that scans the same 100k-row synthetic dataset.
//!
//! ## Correctness gate
//!
//! - Q1: all 4 `(returnflag, linestatus)` aggregate groups must be byte-exact
//!   matches against the host reference (`q1_reference(&cols)`).
//! - Q6: the SUM(extendedprice × discount) result must be byte-exact against
//!   the host reference (`q6_reference(&cols)`).
//!
//! Byte-exact means no floating-point tolerance is needed — all fields are
//! integer-scaled (×100) u64/u128, and the guest and reference use the same
//! wrapping arithmetic.
//!
//! ## Failure policy
//!
//! If a correctness assertion fires: **DO NOT relax the assertion**.  That is
//! a real Q1 or Q6 computation bug.  Report it with the failing
//! group index, guest value, and reference value.
//!
//! ## Features
//!
//! Run with: `cargo test --features fluxion/testing`

mod common;
use common::tpch_fixture::{
    AggAccum, GROUP_KEYS, TempDir,
    connect_with_timeout, load_columns, load_tpch_binary, make_smoke_fixture,
    parse_q1_reply, parse_q6_reply, q1_reference, q6_reference,
    recv_exact, recv_task, send_q1_request,
    send_q6_request, spawn_task,
};

use hyperflux_vmm::{AttachedDirSpec, Vm, VmConfig};

use std::path::PathBuf;
use std::time::Duration;

// ── Constants ─────────────────────────────────────────────────────────────────

const Q1_PORT: u16 = 9091;
const Q6_PORT: u16 = 9092;
const N_QUERIES: usize = 10;
const FIXTURE_ROWS: usize = 100_000;

/// Per-VM + timeout configuration. Scales with dataset size.
/// The 100k-row synthetic fixture fits in the 32 MB default guest memory and
/// boots in a blink. SF-1 (228 MB lineitem columns in guest heap) needs 1 GB
/// of VM memory to leave room for the heap, and the debug test build takes
/// several seconds to pump the data through the attached_dir hypercall before
/// the TCP listener opens.
struct Profile {
    memory_size:     u64,
    driver_warmup:   Duration,
    connect:         Duration,
    driver_recv:     Duration,
    vm_recv:         Duration,
}

impl Profile {
    fn from_mode(external_dataset: bool) -> Self {
        if external_dataset {
            // SF-1 / large external dataset.
            Self {
                memory_size:     0x4000_0000, // 1 GB — guest heap must hold 228 MB
                driver_warmup:   Duration::from_secs(5),
                connect:         Duration::from_secs(120),
                driver_recv:     Duration::from_secs(600),
                vm_recv:         Duration::from_secs(30),
            }
        } else {
            // 100k-row synthetic — default memory is plenty.
            Self {
                memory_size:     0x2000000,   // 32 MB (VmConfig::default)
                driver_warmup:   Duration::from_millis(500),
                connect:         Duration::from_secs(8),
                driver_recv:     Duration::from_secs(120),
                vm_recv:         Duration::from_secs(10),
            }
        }
    }
}

// ── Test ─────────────────────────────────────────────────────────────────────

/// Default-mode smoke: correctness check for both Q1 and Q6.
///
/// Runs Q1 first (guest boots, drives N queries, shuts down), then Q6.
/// Both use the same fixture dataset; results are compared to the host
/// reference on every query (not just the last).
#[test]
fn tpch_default_smoke() {
    // ── 1. Fixture + host reference ───────────────────────────────────────────
    //
    // Default: 100k-row synthetic dummy fixture in a tempdir (self-cleaning).
    // Override: set TPCH_DATASET_DIR to point at a pre-generated dataset
    // (e.g. `eval/tpch/dataset/sf-1`) to exercise the full SF-1 pipeline.
    let external_dataset = std::env::var("TPCH_DATASET_DIR").is_ok();
    let (fixture_root, _fixture_guard): (PathBuf, Option<TempDir>) =
        if external_dataset {
            let path = std::env::var("TPCH_DATASET_DIR").unwrap();
            let p    = PathBuf::from(&path);
            assert!(p.is_dir(), "TPCH_DATASET_DIR={} is not a directory", path);
            eprintln!("tpch_default_smoke: using external dataset from {}", p.display());
            (p, None)
        } else {
            let fx = make_smoke_fixture(FIXTURE_ROWS);
            let p  = fx.path().to_path_buf();
            (p, Some(fx))
        };
    let profile = Profile::from_mode(external_dataset);
    let cols = load_columns(&fixture_root).expect("load_columns");
    eprintln!(
        "tpch_default_smoke: host reference loaded {} rows",
        cols.rows
    );

    let ref_q1: [AggAccum; 4] = q1_reference(&cols);
    let ref_q6: u128           = q6_reference(&cols);

    // ── Q1 correctness sub-test ───────────────────────────────────────────────
    let skip_q1 = std::env::var("TPCH_SKIP_Q1").is_ok();
    let skip_q6 = std::env::var("TPCH_SKIP_Q6").is_ok();
    if skip_q1 {
        eprintln!("tpch_default_smoke: TPCH_SKIP_Q1 set — skipping Q1 subtest");
    } else {
        let binary = match load_tpch_binary("tpch_q1") {
            Some(b) => b,
            None => {
                eprintln!(
                    "tpch_default_smoke: tpch_q1 binary not found — skipping Q1.\n\
                     Build with: cargo build -p tpch_q1 \
                     --target x86_64-unknown-none --release"
                );
                return;
            }
        };
        let fixture_path   = fixture_root.clone();
        let driver_warmup  = profile.driver_warmup;
        let connect_to     = profile.connect;
        let vm_memory      = profile.memory_size;

        // Host driver: N queries over one persistent connection.
        let driver = spawn_task(move || {
            std::thread::sleep(driver_warmup);
            let mut all_groups: Vec<[AggAccum; 4]> = Vec::with_capacity(N_QUERIES);

            let mut stream = connect_with_timeout(Q1_PORT, connect_to);
            stream.set_read_timeout(Some(Duration::from_secs(30))).ok();

            for seq in 0..N_QUERIES {
                send_q1_request(&mut stream, seq as u32 + 1, 0);

                let mut buf = [0u8; 264];
                recv_exact(&mut stream, &mut buf);
                let reply = parse_q1_reply(&buf);
                all_groups.push(reply.groups);
            }

            // Send shutdown sentinel on the persistent stream.
            send_q1_request(&mut stream, 0xFFFF, 0);
            drop(stream);
            all_groups
        });

        let vm_task = spawn_task(move || {
            let config = VmConfig {
                num_vcpus: 1,
                memory_size: vm_memory,
                attached_dirs: vec![AttachedDirSpec {
                    label:     "data".into(),
                    host_path: fixture_path,
                }],
                ..VmConfig::default()
            };
            let mut vm = Vm::new(config).expect("Vm::new");
            let loaded = vm.load_elf(&binary).expect("load_elf");
            vm.setup_vcpus(loaded.entry_point).expect("setup_vcpus");
            vm.activate_on_core(0, 0);
            vm.run().expect("vm.run")
        });

        let all_groups = recv_task("tpch_q1 driver", driver, profile.driver_recv);
        let _output    = recv_task("tpch_q1 vm",    vm_task, profile.vm_recv);

        // Correctness: every reply must match the host reference, byte-exact.
        assert_eq!(
            all_groups.len(), N_QUERIES,
            "Q1: expected {N_QUERIES} replies, got {}", all_groups.len()
        );
        for (qi, groups) in all_groups.iter().enumerate() {
            for g in 0..4 {
                assert_eq!(
                    groups[g], ref_q1[g],
                    "Q1 query {} group {} ({:?}): guest result differs from host reference.\n\
                     guest: {:?}\n  ref: {:?}\n\
                     DO NOT relax this assertion — fix the Q1 computation bug.",
                    qi, g, GROUP_KEYS[g], groups[g], ref_q1[g],
                );
            }
        }
        eprintln!("tpch_default_smoke: Q1 PASS ({N_QUERIES} queries, all groups byte-exact)");
    }

    // ── Q6 correctness sub-test ───────────────────────────────────────────────
    if skip_q6 {
        eprintln!("tpch_default_smoke: TPCH_SKIP_Q6 set — skipping Q6 subtest");
    } else {
        let binary = match load_tpch_binary("tpch_q6") {
            Some(b) => b,
            None => {
                eprintln!(
                    "tpch_default_smoke: tpch_q6 binary not found — skipping Q6.\n\
                     Build with: cargo build -p tpch_q6 \
                     --target x86_64-unknown-none --release"
                );
                return;
            }
        };
        let fixture_path   = fixture_root.clone();
        let driver_warmup  = profile.driver_warmup;
        let connect_to     = profile.connect;
        let vm_memory      = profile.memory_size;

        // Host driver: N queries over one persistent connection.
        let driver = spawn_task(move || {
            std::thread::sleep(driver_warmup);
            let mut results: Vec<u128> = Vec::with_capacity(N_QUERIES);

            let mut stream = connect_with_timeout(Q6_PORT, connect_to);
            stream.set_read_timeout(Some(Duration::from_secs(30))).ok();

            for seq in 0..N_QUERIES {
                send_q6_request(&mut stream, seq as u32 + 1);

                let mut buf = [0u8; 48];
                recv_exact(&mut stream, &mut buf);
                let reply = parse_q6_reply(&buf);

                // exec_end_tsc > exec_start_tsc sanity check.
                assert!(
                    reply.exec_end_tsc > reply.exec_start_tsc,
                    "Q6 query {seq}: exec_end_tsc={} <= exec_start_tsc={}",
                    reply.exec_end_tsc, reply.exec_start_tsc,
                );

                results.push(reply.result);
            }

            // Send shutdown sentinel on the persistent stream.
            send_q6_request(&mut stream, 0xFFFF);
            drop(stream);
            results
        });

        let vm_task = spawn_task(move || {
            let config = VmConfig {
                num_vcpus: 1,
                memory_size: vm_memory,
                attached_dirs: vec![AttachedDirSpec {
                    label:     "data".into(),
                    host_path: fixture_path,
                }],
                ..VmConfig::default()
            };
            let mut vm = Vm::new(config).expect("Vm::new");
            let loaded = vm.load_elf(&binary).expect("load_elf");
            vm.setup_vcpus(loaded.entry_point).expect("setup_vcpus");
            vm.activate_on_core(0, 0);
            vm.run().expect("vm.run")
        });

        let results = recv_task("tpch_q6 driver", driver, profile.driver_recv);
        let _output = recv_task("tpch_q6 vm",    vm_task, profile.vm_recv);

        // Correctness: every reply must match the host reference, byte-exact.
        assert_eq!(
            results.len(), N_QUERIES,
            "Q6: expected {N_QUERIES} replies, got {}", results.len()
        );
        for (qi, &result) in results.iter().enumerate() {
            assert_eq!(
                result, ref_q6,
                "Q6 query {qi}: guest result ({result}) differs from host reference ({ref_q6}).\n\
                 DO NOT relax this assertion — fix the Q6 computation bug.",
            );
        }
        eprintln!("tpch_default_smoke: Q6 PASS ({N_QUERIES} queries, result byte-exact)");
    }

    // fixture dropped here → temp directory deleted
    eprintln!(
        "tpch_default_smoke: PASS — Q1 ref={:?} Q6 ref={ref_q6}",
        ref_q1.map(|a| a.count),
    );
}
