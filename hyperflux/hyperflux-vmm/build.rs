use std::env;
use std::path::PathBuf;
use std::process::Command;

const FLUXOS_DIR: &str = "hyperflux-fluxos";
const GUEST_APPS_DIR: &str = "hyperflux-guest-apps";
const GUEST_APPS_EXAMPLES: &[&str] = &[
    "print_exit",
    "counter",
    "simple_boot",
    "simple_halt",
    "net_echo",
    "control_metrics_probe",
    "park_timing_probe",
    "parking_recovery_probe",
    "parking_steal_pressure_probe",
    "queue_drain_probe",
    "yield_gate_probe",
    "transfer_donor",
    "transfer_recipient",
    "many_threads",
    "stack_guard",
    "work_stealing",
    "percpu_test",
    "closure_spawn",
    "heap_size_class_boundaries",
    "heap_allocation_reuse_stability",
    "heap_alignment_requirements",
    "heap_small_allocation_oom_signal",
    "heap_large_page_allocation_oom_signal",
    "heap_multivcpu_allocation_stress",
    "heap_cross_vcpu_mixed_pressure",
    "heap_fragmentation_resilience",
    "heap_bootstrap_allocator_path",
    "heap_dealloc_edge_defenses",
];

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace_dir = manifest_dir.parent().unwrap();
    let fluxos_dir = workspace_dir.join(FLUXOS_DIR);
    let guest_apps_dir = workspace_dir.join(GUEST_APPS_DIR);

    build_fluxos(&fluxos_dir);
    build_guest_apps(&guest_apps_dir);
}

fn cargo_build(dir: &PathBuf, args: &[&str], label: &str) -> bool {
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
        .status()
        .expect(&format!("Failed to run cargo build for {}", label));

    if !status.success() {
        panic!("Failed to build {}", label);
    }
    true
}

fn build_fluxos(fluxos_dir: &PathBuf) {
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
        fluxos_dir.join("link.ld").display()
    );

    println!("cargo:warning=Building hyperflux-fluxos...");
    cargo_build(fluxos_dir, &["build", "--release"], "hyperflux-fluxos");
}

fn build_guest_apps(guest_apps_dir: &PathBuf) {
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
    println!(
        "cargo:rerun-if-changed={}",
        guest_apps_dir.join("link.ld").display()
    );

    for example in GUEST_APPS_EXAMPLES {
        println!("cargo:warning=Building guest-apps example: {}...", example);
        cargo_build(
            guest_apps_dir,
            &["build", "--release", "--example", example],
            &format!("guest-apps/{}", example),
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
