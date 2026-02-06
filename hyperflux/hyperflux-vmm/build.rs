use std::env;
use std::path::PathBuf;
use std::process::Command;

const FLUXOS_DIR: &str = "hyperflux-fluxos";

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let fluxos_dir = manifest_dir.parent().unwrap().join(FLUXOS_DIR);

    // Skip if fluxos directory doesn't exist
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
        // Also watch individual files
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

    // Build FluxOS
    println!("cargo:warning=Building hyperflux-fluxos...");

    // Clear CARGO_* env vars that might interfere with the nested cargo build
    let status = Command::new("cargo")
        .current_dir(&fluxos_dir)
        .args(["build", "--release"])
        .env_remove("CARGO")
        .env_remove("CARGO_MANIFEST_DIR")
        .env_remove("CARGO_PKG_NAME")
        .env_remove("CARGO_PKG_VERSION")
        .env_remove("CARGO_CFG_TARGET_ARCH")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("RUSTC")
        .env_remove("RUSTFLAGS")
        .status()
        .expect("Failed to run cargo build for hyperflux-fluxos");

    if !status.success() {
        panic!("Failed to build hyperflux-fluxos");
    }

    // Create binary using objcopy
    let elf_path = fluxos_dir.join("target/x86_64-unknown-none/release/hyperflux-fluxos");
    let bin_path = fluxos_dir.join("target/x86_64-unknown-none/release/hyperflux-fluxos.bin");

    if elf_path.exists() {
        let status = Command::new("objcopy")
            .args(["-O", "binary"])
            .arg(&elf_path)
            .arg(&bin_path)
            .status()
            .expect("Failed to run objcopy");

        if !status.success() {
            panic!("Failed to create binary with objcopy");
        }

        println!(
            "cargo:warning=FluxOS binary created at {}",
            bin_path.display()
        );
    } else {
        println!(
            "cargo:warning=FluxOS ELF not found at {}",
            elf_path.display()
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
