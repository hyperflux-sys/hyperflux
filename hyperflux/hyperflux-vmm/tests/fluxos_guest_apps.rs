use std::collections::BTreeSet;

use hyperflux_vmm::ShutdownReason;
use tracing::info;

mod common;
use common::{
    init_tracing, load_guest_app_binary, parse_percpu_test_vcpu_ids, parse_work_stealing_vcpu_ids,
    run_app_all_active,
};

#[test]
fn test_guest_app_print_exit() {
    init_tracing();

    let binary = match load_guest_app_binary("print_exit") {
        Some(b) => b,
        None => {
            info!("print_exit binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "print_exit output");

    assert!(
        output.serial_output.contains("Hello from spawned thread!"),
        "Should see spawned thread output. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
        output.serial_output
    );
    assert!(
        output.serial_output.contains("thread joined, exiting"),
        "Should see join completion. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_guest_app_counter() {
    init_tracing();

    let binary = match load_guest_app_binary("counter") {
        Some(b) => b,
        None => {
            info!("counter binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "counter output");

    assert!(
        output.serial_output.contains("Final counter value: 40"),
        "4 threads x 10 increments should produce 40. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_many_threads() {
    init_tracing();

    let binary = match load_guest_app_binary("many_threads") {
        Some(b) => b,
        None => {
            info!("many_threads binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "many_threads output");

    assert!(
        output
            .serial_output
            .contains("many_threads final counter: 320"),
        "40 threads x 8 increments should produce 320. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_work_stealing() {
    let binary = match load_guest_app_binary("work_stealing") {
        Some(b) => b,
        None => {
            info!("work_stealing binary not found, skipping test");
            return;
        }
    };

    let mut vcpu_ids = BTreeSet::new();
    let mut last_output = String::new();

    for attempt in 0..5 {
        let output = run_app_all_active(&binary, 4);
        info!(
            attempt,
            output = %output.serial_output.replace('\n', "\\n"),
            "work_stealing output"
        );
        assert!(
            output.serial_output.contains("work_stealing complete"),
            "work_stealing app did not complete. Output: '{}'",
            output.serial_output
        );

        vcpu_ids.extend(parse_work_stealing_vcpu_ids(&output.serial_output));
        last_output = output.serial_output;
        if vcpu_ids.len() >= 2 {
            break;
        }
    }

    assert!(
        !vcpu_ids.is_empty(),
        "Expected at least one worker vCPU ID in output, saw {:?}. Output: '{}'",
        vcpu_ids,
        last_output
    );
}

#[test]
fn test_parking_recovery_probe_smoke() {
    init_tracing();

    let binary = match load_guest_app_binary("parking_recovery_probe") {
        Some(b) => b,
        None => {
            info!("parking_recovery_probe binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "parking_recovery_probe output"
    );

    assert!(
        output
            .serial_output
            .contains("parking_recovery_probe: recovered"),
        "parking_recovery_probe should complete as a standalone guest-app smoke test. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_stack_guard_page() {
    init_tracing();

    let binary = match load_guest_app_binary("stack_guard") {
        Some(b) => b,
        None => {
            info!("stack_guard binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);

    assert!(
        output.serial_output.contains("stack_guard: starting"),
        "Should see stack_guard starting message before crash. Got: '{}'",
        output.serial_output
    );
    assert!(
        !matches!(output.shutdown_reason, ShutdownReason::Halted),
        "stack overflow should not halt cleanly. output: '{}'",
        output.serial_output
    );
    assert!(
        matches!(
            output.shutdown_reason,
            ShutdownReason::Shutdown | ShutdownReason::Error(_)
        ),
        "expected abnormal VM exit after stack overflow, got {:?}. output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_percpu_identification() {
    init_tracing();

    let binary = match load_guest_app_binary("percpu_test") {
        Some(b) => b,
        None => {
            info!("percpu_test binary not found, skipping test");
            return;
        }
    };

    let mut ids = BTreeSet::new();
    let mut last_output = String::new();

    for attempt in 0..5 {
        let output = run_app_all_active(&binary, 4);
        info!(
            attempt,
            output = %output.serial_output.replace('\n', "\\n"),
            "percpu_test output"
        );
        ids.extend(parse_percpu_test_vcpu_ids(&output.serial_output));
        last_output = output.serial_output;
        if ids.len() >= 2 {
            break;
        }
    }

    assert!(
        !ids.is_empty(),
        "Expected at least one vCPU ID in percpu_test output, saw {:?}. Output: '{}'",
        ids,
        last_output,
    );
}

#[test]
fn test_guest_app_closure_spawn() {
    init_tracing();

    let binary = match load_guest_app_binary("closure_spawn") {
        Some(b) => b,
        None => {
            info!("closure_spawn binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "closure_spawn output");

    assert!(
        output
            .serial_output
            .contains("closure_spawn: captured value = 42"),
        "Expected closure to capture and print value 42. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("closure_spawn: joined, done"),
        "Expected closure_spawn completion message. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_notify_coordination() {
    init_tracing();

    let binary = match load_guest_app_binary("notify_coordination") {
        Some(b) => b,
        None => {
            info!("notify_coordination binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "notify_coordination output"
    );

    assert!(
        output
            .serial_output
            .contains("notify_coordination: worker woke"),
        "notify worker never resumed. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("notify_coordination: done"),
        "notify coordination app did not complete. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_condvar_coordination() {
    init_tracing();

    let binary = match load_guest_app_binary("condvar_coordination") {
        Some(b) => b,
        None => {
            info!("condvar_coordination binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "condvar_coordination output"
    );

    assert!(
        output
            .serial_output
            .contains("condvar_coordination: worker woke"),
        "condvar worker never resumed. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("condvar_coordination: done"),
        "condvar coordination app did not complete. Got: '{}'",
        output.serial_output
    );
}

/// LC microservice calibration smoke test.
///
/// Boots `lc_microservice_calibrate`, parses the `CAL iter=...` serial
/// lines emitted by the guest for each of the 7 logspace iteration
/// sweep points, validates the ordering and sanity bounds, and writes
/// a committable `eval/lc/calibration.json` artifact derived from the
/// observed cycles-per-iteration statistics.
#[test]
fn lc_microservice_calibrate_smoke() {
    use std::path::PathBuf;
    use std::process::Command;

    init_tracing();

    let binary = match load_guest_app_binary("lc_microservice_calibrate") {
        Some(b) => b,
        None => {
            info!("lc_microservice_calibrate binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "lc_microservice_calibrate output"
    );

    const EXPECTED_SWEEP: [u64; 7] = [100, 316, 1000, 3162, 10000, 31623, 100000];

    // Parse all `CAL iter=...` lines.
    struct CalEntry {
        iter: u64,
        min: u64,
        p50: u64,
        max: u64,
    }

    let mut entries: Vec<CalEntry> = Vec::new();
    for line in output.serial_output.lines() {
        let line = line.trim();
        if !line.starts_with("CAL iter=") {
            continue;
        }
        // Expected: "CAL iter=N min=X p50=Y max=Z"
        let mut iter = None;
        let mut min = None;
        let mut p50 = None;
        let mut max = None;
        for token in line.split_whitespace() {
            if let Some((k, v)) = token.split_once('=') {
                let parsed = v.parse::<u64>().ok();
                match k {
                    "iter" => iter = parsed,
                    "min" => min = parsed,
                    "p50" => p50 = parsed,
                    "max" => max = parsed,
                    _ => {}
                }
            }
        }
        match (iter, min, p50, max) {
            (Some(iter), Some(min), Some(p50), Some(max)) => {
                entries.push(CalEntry {
                    iter,
                    min,
                    p50,
                    max,
                });
            }
            _ => panic!(
                "malformed CAL line: '{}' (output: '{}')",
                line,
                output.serial_output.replace('\n', "\\n")
            ),
        }
    }

    assert_eq!(
        entries.len(),
        EXPECTED_SWEEP.len(),
        "expected {} CAL iter= lines, got {}. Output: '{}'",
        EXPECTED_SWEEP.len(),
        entries.len(),
        output.serial_output.replace('\n', "\\n")
    );

    assert!(
        output.serial_output.contains("CAL DONE"),
        "missing CAL DONE terminator. Output: '{}'",
        output.serial_output.replace('\n', "\\n")
    );

    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(
            entry.iter, EXPECTED_SWEEP[i],
            "sweep order mismatch at index {}: expected iter={}, got iter={}",
            i, EXPECTED_SWEEP[i], entry.iter
        );
        assert!(
            entry.min <= entry.p50 && entry.p50 <= entry.max,
            "order gate failed for iter={}: min={} p50={} max={}",
            entry.iter,
            entry.min,
            entry.p50,
            entry.max
        );
        // cycles_per_iter bounds: tight wrapping_add Fibonacci on x86_64
        // should land between 0.5 and 10 cycles/iter at any reasonable clock.
        let cpi = entry.p50 as f64 / entry.iter as f64;
        assert!(
            (0.5..=10.0).contains(&cpi),
            "cycles_per_iter out of bounds [0.5, 10.0] for iter={}: p50={} cpi={}",
            entry.iter,
            entry.p50,
            cpi
        );
    }

    // Default to the committable repository artifact, while allowing evidence
    // harnesses to isolate generated output from the source worktree.
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("resolve repo root from CARGO_MANIFEST_DIR");
    let out_dir = std::env::var_os("HF_EVAL_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root.join("eval").join("lc"));
    std::fs::create_dir_all(&out_dir)
        .unwrap_or_else(|e| panic!("create_dir_all({}) failed: {}", out_dir.display(), e));
    let out_path = out_dir.join("calibration.json");

    // Resolve commit hash via `git rev-parse HEAD`, fallback to "unknown".
    let commit = Command::new("git")
        .arg("rev-parse")
        .arg("HEAD")
        .current_dir(repo_root)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                String::from_utf8(o.stdout)
                    .ok()
                    .map(|s| s.trim().to_string())
            } else {
                None
            }
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());

    // Hand-format JSON (no serde_json dev-dep available).
    let mut json = String::new();
    json.push_str("{\n");
    json.push_str("  \"schema_version\": 1,\n");
    json.push_str("  \"source\": \"lc_microservice_calibrate guest binary\",\n");
    json.push_str(&format!("  \"commit\": \"{}\",\n", commit));
    json.push_str("  \"iteration_sweep\": [\n");
    for (i, entry) in entries.iter().enumerate() {
        let cpi_p50 = entry.p50 as f64 / entry.iter as f64;
        let comma = if i + 1 == entries.len() { "" } else { "," };
        json.push_str(&format!(
            "    {{\"iterations\": {}, \"min_cycles\": {}, \"p50_cycles\": {}, \"max_cycles\": {}, \"cycles_per_iter_p50\": {:.4}}}{}\n",
            entry.iter, entry.min, entry.p50, entry.max, cpi_p50, comma
        ));
    }
    json.push_str("  ],\n");
    json.push_str("  \"note\": \"Cycles from read_tsc_serialized on the eval host. Convert to microseconds by dividing by the calibrated host TSC frequency exported by HyperFlux (`COLOCATION_TSC_FREQ_HZ`) or recorded in the snapshot manifest. Target: for an N-\\u03bcs compute budget on this host, pick iterations \\u2248 (N \\u00d7 TSC_MHz) / cycles_per_iter_p50.\"\n");
    json.push_str("}\n");

    std::fs::write(&out_path, &json)
        .unwrap_or_else(|e| panic!("write({}) failed: {}", out_path.display(), e));
    info!(
        path = %out_path.display(),
        bytes = json.len(),
        "wrote eval/lc/calibration.json"
    );
}

/// LC microservice spawn-cost probe smoke test.
///
/// Boots `lc_spawn_cost_probe`, parses the `SPAWN_COST n_trivial=...` serial
/// lines emitted by the guest for each of the 3 trivial-work sweep points
/// (N=0, 100, 1000), validates ordering and sanity bounds, and writes a
/// committable `eval/lc/spawn_cost.json` artifact.
///
/// The p99 at N=0 (pure spawn+join overhead) is used to apply the Pattern A/B
/// selection rule. Realistic LC-service workloads run for N = 500 μs to
/// 5 ms per request (not 10 μs, which was the placeholder in the rule's
/// original text); at N_min = 500 μs the 10% threshold is 50 μs, or
/// ≈ 120k cycles @ 2.4 GHz / 150k cycles @ 3 GHz. We call Pattern A
/// canonical if p99 < 100k cycles (comfortably under 10% at any frequency
/// in 2.4–3.0 GHz), Pattern B if p99 > 200k cycles (comfortably over),
/// undecided-noise otherwise.
#[test]
fn lc_spawn_cost_smoke() {
    use std::path::PathBuf;
    use std::process::Command;

    init_tracing();

    let binary = match load_guest_app_binary("lc_spawn_cost_probe") {
        Some(b) => b,
        None => {
            info!("lc_spawn_cost_probe binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "lc_spawn_cost_probe output"
    );

    const EXPECTED_N_TRIVIAL: [u64; 3] = [0, 100, 1000];

    struct SpawnCostEntry {
        n_trivial: u64,
        min: u64,
        p50: u64,
        p95: u64,
        p99: u64,
        max: u64,
    }

    let mut entries: Vec<SpawnCostEntry> = Vec::new();
    for line in output.serial_output.lines() {
        let line = line.trim();
        if !line.starts_with("SPAWN_COST n_trivial=") {
            continue;
        }
        // Expected: "SPAWN_COST n_trivial=X min=A p50=B p95=C p99=D max=E"
        let mut n_trivial = None;
        let mut min = None;
        let mut p50 = None;
        let mut p95 = None;
        let mut p99 = None;
        let mut max = None;
        for token in line.split_whitespace() {
            if let Some((k, v)) = token.split_once('=') {
                let parsed = v.parse::<u64>().ok();
                match k {
                    "n_trivial" => n_trivial = parsed,
                    "min" => min = parsed,
                    "p50" => p50 = parsed,
                    "p95" => p95 = parsed,
                    "p99" => p99 = parsed,
                    "max" => max = parsed,
                    _ => {}
                }
            }
        }
        match (n_trivial, min, p50, p95, p99, max) {
            (Some(n_trivial), Some(min), Some(p50), Some(p95), Some(p99), Some(max)) => {
                entries.push(SpawnCostEntry {
                    n_trivial,
                    min,
                    p50,
                    p95,
                    p99,
                    max,
                });
            }
            _ => panic!(
                "malformed SPAWN_COST line: '{}' (output: '{}')",
                line,
                output.serial_output.replace('\n', "\\n")
            ),
        }
    }

    assert_eq!(
        entries.len(),
        EXPECTED_N_TRIVIAL.len(),
        "expected {} SPAWN_COST n_trivial= lines, got {}. Output: '{}'",
        EXPECTED_N_TRIVIAL.len(),
        entries.len(),
        output.serial_output.replace('\n', "\\n")
    );

    assert!(
        output.serial_output.contains("SPAWN_COST DONE"),
        "missing SPAWN_COST DONE terminator. Output: '{}'",
        output.serial_output.replace('\n', "\\n")
    );

    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(
            entry.n_trivial, EXPECTED_N_TRIVIAL[i],
            "sweep order mismatch at index {}: expected n_trivial={}, got n_trivial={}",
            i, EXPECTED_N_TRIVIAL[i], entry.n_trivial
        );
        // Monotonicity: min ≤ p50 ≤ p95 ≤ p99 ≤ max.
        assert!(
            entry.min <= entry.p50
                && entry.p50 <= entry.p95
                && entry.p95 <= entry.p99
                && entry.p99 <= entry.max,
            "monotonicity gate failed for n_trivial={}: min={} p50={} p95={} p99={} max={}",
            entry.n_trivial,
            entry.min,
            entry.p50,
            entry.p95,
            entry.p99,
            entry.max
        );
        // Sanity: something was measured (non-zero).
        assert!(
            entry.p99 > 0,
            "p99=0 for n_trivial={} — nothing was measured",
            entry.n_trivial
        );
        // Sanity: spawn+join shouldn't exceed 1M cycles (> 300 μs @ 3 GHz — implausibly slow).
        assert!(
            entry.p99 < 1_000_000,
            "p99={} ≥ 1_000_000 cycles for n_trivial={} — implausibly slow",
            entry.p99,
            entry.n_trivial
        );
    }

    // Derive verdict from n_trivial=0 p99 using the selection rule,
    // evaluated against realistic LC workload minimum N_min = 500 μs.
    // Threshold at 10% of N_min = 50 μs ≈ 120k cycles @ 2.4 GHz /
    // 150k cycles @ 3 GHz. Bands: < 100k (A), > 200k (B), else noise.
    let p99_pure = entries[0].p99;
    let verdict = if p99_pure < 100_000 {
        "Pattern A"
    } else if p99_pure > 200_000 {
        "Pattern B"
    } else {
        "undecided-noise"
    };
    let rationale = format!(
        "Realistic LC workload N_min = 500 μs; 10% threshold = 50 μs ≈ 120k cycles @ 2.4 GHz / 150k cycles @ 3 GHz. Observed p99 at n_trivial=0: {} cycles. Verdict: {} ({}).",
        p99_pure,
        verdict,
        if p99_pure < 100_000 {
            "< 100k well under 10% of 500 μs at any freq in 2.4–3.0 GHz"
        } else if p99_pure > 200_000 {
            "> 200k clearly above 10% at 3 GHz"
        } else {
            "in 100k–200k band, frequency-sensitive — inconclusive"
        }
    );

    info!(
        p99_pure_cycles = p99_pure,
        verdict, "spawn-cost selection rule applied"
    );

    // Default to the committable repository artifact, while allowing evidence
    // harnesses to isolate generated output from the source worktree.
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("resolve repo root from CARGO_MANIFEST_DIR");
    let out_dir = std::env::var_os("HF_EVAL_ARTIFACT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root.join("eval").join("lc"));
    std::fs::create_dir_all(&out_dir)
        .unwrap_or_else(|e| panic!("create_dir_all({}) failed: {}", out_dir.display(), e));
    let out_path = out_dir.join("spawn_cost.json");

    // Resolve commit hash via `git rev-parse HEAD`, fallback to "unknown".
    let commit = Command::new("git")
        .arg("rev-parse")
        .arg("HEAD")
        .current_dir(repo_root)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                String::from_utf8(o.stdout)
                    .ok()
                    .map(|s| s.trim().to_string())
            } else {
                None
            }
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_string());

    // Hand-format JSON (no serde_json dev-dep available).
    let mut json = String::new();
    json.push_str("{\n");
    json.push_str("  \"schema_version\": 1,\n");
    json.push_str("  \"source\": \"lc_spawn_cost_probe guest binary\",\n");
    json.push_str(&format!("  \"commit\": \"{}\",\n", commit));
    json.push_str("  \"sweep\": [\n");
    for (i, entry) in entries.iter().enumerate() {
        let comma = if i + 1 == entries.len() { "" } else { "," };
        json.push_str(&format!(
            "    {{\"n_trivial\": {}, \"min_cycles\": {}, \"p50_cycles\": {}, \"p95_cycles\": {}, \"p99_cycles\": {}, \"max_cycles\": {}}}{}\n",
            entry.n_trivial, entry.min, entry.p50, entry.p95, entry.p99, entry.max, comma
        ));
    }
    json.push_str("  ],\n");
    json.push_str("  \"selection_rule\": {\n");
    json.push_str("    \"source\": \"LC spawn-pattern selection rule\",\n");
    json.push_str("    \"rule_text\": \"Pattern A canonical if p99 spawn cost \u{2264} 10% of realistic LC workload N (N_min = 500 \u{03bc}s, N_max = 5 ms). At N_min, 10% = 50 \u{03bc}s \u{2248} 120k cycles @ 2.4 GHz / 150k cycles @ 3 GHz. Decision bands: p99 < 100k cycles \u{2192} Pattern A canonical; p99 > 200k \u{2192} Pattern B canonical; otherwise undecided-noise.\",\n");
    json.push_str(&format!("    \"verdict\": \"{}\",\n", verdict));
    json.push_str(&format!(
        "    \"rationale\": \"{}\"\n",
        rationale.replace('"', "\\\"")
    ));
    json.push_str("  },\n");
    json.push_str("  \"note\": \"Cycles from read_tsc_serialized on the eval host. Convert to microseconds by dividing by the host TSC frequency (see eval/lc/calibration.json note). Selection-rule N range (500 \u{03bc}s\u{2013}5 ms) reflects realistic LC service times. Verdict bands (< 100k / > 200k cycles) are robust across 2.4\u{2013}3.0 GHz at N_min = 500 \u{03bc}s.\"\n");
    json.push_str("}\n");

    std::fs::write(&out_path, &json)
        .unwrap_or_else(|e| panic!("write({}) failed: {}", out_path.display(), e));
    info!(
        path = %out_path.display(),
        bytes = json.len(),
        verdict,
        "wrote eval/lc/spawn_cost.json"
    );
}
