use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const FLUXOS_DIR: &str = "hyperflux-fluxos";
const GUEST_APPS_DIR: &str = "hyperflux-guest-apps";
const GUEST_APPS_EXAMPLES: &[&str] = &[
    "print_exit",
    "counter",
    "simple_boot",
    "blocked_idle_probe",
    "simple_halt",
    "control_metrics_probe",
    "park_timing_probe",
    "core_transfer_probe",
    "parking_recovery_probe",
    "parking_steal_pressure_probe",
    "parking_hostile_progress_probe",
    "queue_drain_probe",
    "yield_gate_probe",
    "forced_preempt_probe",
    "transfer_donor",
    "transfer_recipient",
    "lc_microservice_calibrate",
    "lc_spawn_cost_probe",
    "lc_microservice_pattern_a",
    "lc_microservice_pattern_b",
    "lc_microservice_pattern_c",
    "adversarial_donor_compute",
    "adversarial_donor_lock_holding",
    "park_ignoring_guest",
    "many_threads",
    "custom_section_static",
    "panic_probe",
    "stack_guard",
    "work_stealing",
    "work_stealing_batch_probe",
    "barrier_waiter_takeover_probe",
    "runtime_capacity_change_probe",
    "pinned_task_probe",
    "pinned_run_probe",
    "time_slice_probe",
    "sleep_probe",
    "pinned_wake_probe",
    "host_call_probe",
    "percpu_test",
    "closure_spawn",
    "notify_coordination",
    "condvar_coordination",
    "api_thread_advisory",
    "api_blocking_time",
    "api_sync",
    "api_channels",
    "api_runtime_capacity",
    "api_runtime_config",
    "api_cancellation",
    "api_time_plus_interval",
    "api_net_client",
    "api_net_listener",
    "api_net_disabled",
    "packet_host_client",
    "packet_listener",
    "packet_guest_client",
    "packet_stress_server",
    "packet_stress_client",
    "packet_teardown_server",
    "packet_teardown_client",
    "packet_reset_server",
    "packet_compute_server",
    "packet_compute_client",
    "packet_connect_to_nobody",
    "packet_sleep_server",
    "packet_reset_client",
    "packet_wait_pressure_server",
    "packet_wait_pressure_client",
    "packet_serve_server",
    "packet_serve_client",
    "packet_shared_stream_server",
    "packet_shared_stream_client",
    "tpch_packet_drain_client",
    "net_bench_server",
    "net_bench_client",
    "net_bench_zero_core_server",
    "stack_reuse_test",
    "cross_vcpu_reuse_test",
    "oom_test",
    "stack_slowpath_test",
    "concurrent_alloc_test",
    "stack_churn_stress_test",
    "closure_stack_churn_preempt_test",
    "heap_size_class_boundaries",
    "heap_allocation_reuse_stability",
    "heap_alignment_requirements",
    "heap_small_allocation_oom_signal",
    "heap_large_page_allocation_oom_signal",
    "heap_multivcpu_allocation_stress",
    "remote_wake_sleep_probe",
    "join_completion_probe",
    "unpark_probe",
    "thread_reuse_stress",
    "yield_fairness_probe",
    "stack_reclaim_probe",
    "late_vcpu_start_probe",
    "contention_probe",
    "heap_cross_vcpu_mixed_pressure",
    "heap_slab_live_reuse_integrity",
    "heap_fragmentation_resilience",
    "heap_bootstrap_allocator_path",
    "heap_dealloc_edge_defenses",
];
const FLUXOS_STD_DIR: &str = "fluxos-std";
const TPCH_PACKAGES: &[&str] = &["tpch_q1", "tpch_q6"];

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace_dir = manifest_dir.parent().unwrap();
    let fluxos_dir = workspace_dir.join(FLUXOS_DIR);
    let guest_apps_dir = workspace_dir.join(GUEST_APPS_DIR);

    // Every guest is compiled against these.
    let common_dir = workspace_dir.join("hyperflux-common");
    rerun_if_changed(common_dir.join("Cargo.toml"));
    rerun_if_changed(common_dir.join("src"));

    // The build script of FluxOS reads it, in the builds below.
    println!("cargo:rerun-if-env-changed=FLUXOS_THREAD_STACK_KB");

    build_fluxos(&fluxos_dir);
    build_guest_apps(&guest_apps_dir);
    if env::var_os("CARGO_FEATURE_STD_GUESTS").is_some() {
        build_std_guests(&workspace_dir.join(FLUXOS_STD_DIR));
    }
}

fn rerun_if_changed(path: PathBuf) {
    println!("cargo:rerun-if-changed={}", path.display());
}

fn cargo_build(dir: &Path, args: &[&str], label: &str) -> bool {
    let status = Command::new("cargo")
        .current_dir(dir)
        .args(args)
        .env_remove("CARGO")
        .env_remove("CARGO_MANIFEST_DIR")
        .env_remove("CARGO_PKG_NAME")
        .env_remove("CARGO_PKG_VERSION")
        .env_remove("CARGO_CFG_TARGET_ARCH")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("RUSTC")
        .env_remove("RUSTFLAGS")
        // Tests and scripts boot guests from `<dir>/target`, wherever the host
        // crates are built.
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET")
        // `cargo clippy` lints through this wrapper. Guests are linted in
        // their own workspace; here they are only built.
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        // It would replace the wrapper that gives a guest its standard library.
        .env_remove("RUSTC_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
        .status()
        .unwrap_or_else(|_| panic!("Failed to run cargo build for {}", label));

    if !status.success() {
        panic!("Failed to build {}", label);
    }
    true
}

fn build_fluxos(fluxos_dir: &Path) {
    if !fluxos_dir.exists() {
        println!(
            "cargo:warning={} directory not found, skipping build",
            FLUXOS_DIR
        );
        return;
    }

    // Set up rerun-if-changed for FluxOS source files
    let fluxos_src = fluxos_dir.join("src");
    if fluxos_src.exists() {
        println!("cargo:rerun-if-changed={}", fluxos_src.display());
        for entry in walkdir(&fluxos_src) {
            println!("cargo:rerun-if-changed={}", entry.display());
        }
    }
    println!(
        "cargo:rerun-if-changed={}",
        fluxos_dir.join("Cargo.toml").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        fluxos_dir.join("fluxos.ld").display()
    );
    println!(
        "cargo:rerun-if-changed={}",
        fluxos_dir.join("build.rs").display()
    );

    println!("cargo:warning=Building hyperflux-fluxos...");
    // Propagate the `cooperative-only` ablation feature from
    // the outer hyperflux-vmm build into the fluxos sub-build. Cargo sets
    // `CARGO_FEATURE_COOPERATIVE_ONLY=1` on the build.rs env when the outer
    // crate is built with `--features cooperative-only`. The fluxos manifest
    // declares a matching `cooperative-only` feature (see
    // `interrupts.rs`) so passing `--features cooperative-only` to the sub-invocation is
    // sufficient; `exclude = ["hyperflux-fluxos"]` in the workspace root
    // means feature unification does not cover this automatically. See
    // `docs/reference/cooperative-only-ablation.md` §4.
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_COOPERATIVE_ONLY");
    let cooperative_only = env::var_os("CARGO_FEATURE_COOPERATIVE_ONLY").is_some();
    let mut args: Vec<&str> = vec!["build", "--release"];
    if cooperative_only {
        args.extend_from_slice(&["--features", "cooperative-only"]);
    }
    cargo_build(fluxos_dir, &args, "hyperflux-fluxos");
}

fn build_guest_apps(guest_apps_dir: &Path) {
    if !guest_apps_dir.exists() {
        println!(
            "cargo:warning={} directory not found, skipping build",
            GUEST_APPS_DIR
        );
        return;
    }

    let examples_dir = guest_apps_dir.join("examples");
    if examples_dir.exists() {
        println!("cargo:rerun-if-changed={}", examples_dir.display());
        for entry in walkdir(&examples_dir) {
            println!("cargo:rerun-if-changed={}", entry.display());
        }
    }
    let src_dir = guest_apps_dir.join("src");
    if src_dir.exists() {
        println!("cargo:rerun-if-changed={}", src_dir.display());
        for entry in walkdir(&src_dir) {
            println!("cargo:rerun-if-changed={}", entry.display());
        }
    }
    println!(
        "cargo:rerun-if-changed={}",
        guest_apps_dir.join("Cargo.toml").display()
    );

    verify_guest_app_manifest_examples(guest_apps_dir);

    // One cargo for all of them, because optimizing a guest keeps only one CPU busy.
    println!("cargo:warning=Building guest-apps examples...");
    let needs_feature = "core_transfer_probe";
    let mut args = vec!["build", "--release"];
    for example in GUEST_APPS_EXAMPLES {
        if *example != needs_feature {
            args.extend(["--example", example]);
        }
    }
    cargo_build(guest_apps_dir, &args, "guest-apps examples");
    let mut args = vec!["build", "--release", "--example", needs_feature];
    args.extend(["--features", "core-transfer-probe"]);
    cargo_build(guest_apps_dir, &args, needs_feature);

    build_tpch_guests(guest_apps_dir);
}

fn build_tpch_guests(guest_apps_dir: &Path) {
    let eval_dir = guest_apps_dir.parent().unwrap().join("../eval/tpch");
    for package_dir in TPCH_PACKAGES
        .iter()
        .map(|package| guest_apps_dir.join(package))
        .chain([
            guest_apps_dir.join("tpch_common"),
            eval_dir.join("tpch-q1-common"),
        ])
    {
        rerun_if_changed(package_dir.join("Cargo.toml"));
        rerun_if_changed(package_dir.join("src"));
    }
    // Included by path from tpch_q1.
    rerun_if_changed(eval_dir.join("src/fluxos"));

    println!("cargo:warning=Building TPC-H guests...");
    let mut args = vec!["build", "--release"];
    args.extend(TPCH_PACKAGES.iter().flat_map(|package| ["-p", package]));
    cargo_build(guest_apps_dir, &args, "TPC-H guests");
}

/// Guests that use the Rust standard library, and the library.
fn build_std_guests(std_dir: &Path) {
    // Changes of these rebuild the library; `build.sh` has the same list. Not
    // `rustc-wrapper.sh`, which `build.sh` touches.
    for input in [
        "build.sh",
        "c-library/Cargo.toml",
        "c-library/cc.sh",
        "c-library/include",
        "c-library/src",
        "library",
        "library.patch",
        "x86_64-unknown-fluxos.json",
        "guests/.cargo/config.toml",
        "guests/Cargo.toml",
        "guests/build.rs",
        "guests/src",
        "guests/tokio/Cargo.toml",
        "guests/tokio/src",
    ] {
        rerun_if_changed(std_dir.join(input));
    }

    println!("cargo:warning=Building guests that use the standard library...");
    let status = Command::new(std_dir.join("build.sh"))
        .status()
        .expect("Failed to run fluxos-std/build.sh");
    assert!(status.success(), "Failed to build the standard library");
    cargo_build(
        &std_dir.join("guests"),
        &["build", "--release", "--workspace"],
        "fluxos-std/guests",
    );
    // A program with the feature, next to the same one without it.
    cargo_build(
        &std_dir.join("guests"),
        &[
            "build",
            "--release",
            "--bin",
            "avx2",
            "--features",
            "avx2",
            "--target-dir",
            "target/avx2",
        ],
        "fluxos-std/guests with AVX2",
    );
}

fn verify_guest_app_manifest_examples(guest_apps_dir: &Path) {
    let manifest_path = guest_apps_dir.join("Cargo.toml");
    let manifest = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|e| panic!("Failed to read {}: {e}", manifest_path.display()));
    let manifest: toml::Value = toml::from_str(&manifest)
        .unwrap_or_else(|e| panic!("Failed to parse {}: {e}", manifest_path.display()));
    let manifest_examples: Vec<String> = manifest
        .get("example")
        .and_then(toml::Value::as_array)
        .map(|examples| {
            examples
                .iter()
                .filter_map(|entry| entry.get("name").and_then(toml::Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let manifest_example_set: BTreeSet<_> = manifest_examples.iter().cloned().collect();
    let expected_examples: Vec<String> = GUEST_APPS_EXAMPLES
        .iter()
        .map(|example| example.to_string())
        .collect();
    let expected_example_set: BTreeSet<_> = expected_examples.iter().cloned().collect();
    if manifest_examples.len() != manifest_example_set.len()
        || expected_examples.len() != expected_example_set.len()
        || manifest_example_set != expected_example_set
    {
        panic!(
            "guest-app example list drifted between build.rs and Cargo.toml. build.rs={:?}; Cargo.toml={:?}",
            expected_examples, manifest_examples
        );
    }
}

/// Simple recursive directory walker
fn walkdir(dir: &PathBuf) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                files.extend(walkdir(&path));
            } else {
                files.push(path);
            }
        }
    }
    files
}
