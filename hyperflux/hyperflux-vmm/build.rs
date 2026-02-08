use std::env;
use std::path::PathBuf;
use std::process::Command;

const FLUXOS_DIR: &str = "hyperflux-fluxos";
const GUEST_APPS_DIR: &str = "hyperflux-guest-apps";
const GUEST_APPS_EXAMPLES: &[&str] = &["print_exit", "counter"];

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

fn elf_to_bin(elf_path: &PathBuf, bin_path: &PathBuf, label: &str) {
    if elf_path.exists() {
        let status = Command::new("objcopy")
            .args(["-O", "binary"])
            .arg(elf_path)
            .arg(bin_path)
            .status()
            .expect("Failed to run objcopy");

        if !status.success() {
            panic!("Failed to create binary with objcopy for {}", label);
        }

        println!("cargo:warning={} binary created at {}", label, bin_path.display());
    } else {
        println!("cargo:warning={} ELF not found at {}", label, elf_path.display());
    }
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

    let elf_path = fluxos_dir.join("target/x86_64-unknown-none/release/hyperflux-fluxos");
    let bin_path = fluxos_dir.join("target/x86_64-unknown-none/release/hyperflux-fluxos.bin");
    elf_to_bin(&elf_path, &bin_path, "FluxOS");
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

        let elf_path = guest_apps_dir
            .join("target/x86_64-unknown-none/release/examples")
            .join(example);
        let bin_path = guest_apps_dir
            .join("target/x86_64-unknown-none/release/examples")
            .join(format!("{}.bin", example));
        elf_to_bin(&elf_path, &bin_path, &format!("guest-apps/{}", example));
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
