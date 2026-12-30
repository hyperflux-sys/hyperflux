//! Build-time checks and settings, and the guest linker script.
//!
//! FluxOS takes the optimization level of the application it is linked into,
//! because Cargo reads `[profile]` only from the workspace root. A guest built
//! with `opt-level = "s"` or `"z"` runs FluxOS and the application much slower,
//! so say so in the application's build.
//!
//! Every guest links with `fluxos.ld`. This script writes it to `OUT_DIR` and
//! adds `OUT_DIR` to the search path of every binary that depends on FluxOS,
//! which is where the linker looks for `-Tfluxos.ld`.

use std::env;
use std::fs;
use std::path::PathBuf;

/// Environment variables that move a section's contents by that many bytes.
const LAYOUT_PADS: [&str; 3] = [
    "FLUXOS_LAYOUT_TEXT_PAD",
    "FLUXOS_LAYOUT_DATA_PAD",
    "FLUXOS_LAYOUT_BSS_PAD",
];

/// Larger offsets would only repeat cache-set and page placements.
const MAX_LAYOUT_PAD: u64 = 4096;

/// Environment variable with the size of every thread's stack in KB.
const THREAD_STACK_KB: &str = "FLUXOS_THREAD_STACK_KB";
const DEFAULT_THREAD_STACK_KB: u32 = 256;
/// A forced preemption also saves the thread's registers on its stack.
const MIN_THREAD_STACK_KB: u32 = 64;
const PAGE_KB: u32 = 4;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let level = env::var("OPT_LEVEL").unwrap_or_default();
    if level == "s" || level == "z" {
        println!(
            "cargo:warning=FluxOS is compiled with opt-level = \"{level}\". Guests should use \
             the release profile in hyperflux-fluxos/Cargo.toml (opt-level = 3) in their \
             workspace root."
        );
    }

    write_thread_stack_size();
    write_linker_script();
}

/// Writes the size in bytes, which `src/thread.rs` includes.
fn write_thread_stack_size() {
    println!("cargo:rerun-if-env-changed={THREAD_STACK_KB}");
    let kb = match env::var(THREAD_STACK_KB) {
        Err(env::VarError::NotPresent) => DEFAULT_THREAD_STACK_KB,
        value => thread_stack_kb(&value.unwrap_or_default()),
    };
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let bytes = u64::from(kb) * 1024;
    fs::write(out_dir.join("thread_stack_size"), bytes.to_string())
        .expect("write thread_stack_size");
}

fn thread_stack_kb(value: &str) -> u32 {
    match value.parse() {
        Ok(kb) if kb >= MIN_THREAD_STACK_KB && kb % PAGE_KB == 0 => kb,
        _ => {
            // Cargo prints this below the name of this script.
            eprintln!(
                "{THREAD_STACK_KB}={value:?} must be a number of KB, such as 1024 for 1 MB: \
                 a multiple of {PAGE_KB}, and at least {MIN_THREAD_STACK_KB}"
            );
            std::process::exit(1);
        }
    }
}

fn write_linker_script() {
    println!("cargo:rerun-if-changed=fluxos.ld");
    let mut script = fs::read_to_string("fluxos.ld").expect("read fluxos.ld");
    for name in LAYOUT_PADS {
        println!("cargo:rerun-if-env-changed={name}");
        let pad = layout_pad(name);
        if pad != 0 {
            println!("cargo:warning={name}={pad}: guest layout is shifted for a layout test");
        }
        let placeholder = format!("@{name}@");
        assert!(
            script.contains(&placeholder),
            "fluxos.ld has no {placeholder}"
        );
        script = script.replace(&placeholder, &pad.to_string());
    }
    if env::var_os("CARGO_FEATURE_STD").is_none() {
        script = without_std_parts(&script);
    }

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    fs::write(out_dir.join("fluxos.ld"), script).expect("write fluxos.ld");
    println!("cargo:rustc-link-search=native={}", out_dir.display());
}

/// Leaves out the lines from each `@STD_BEGIN@` to the next `@STD_END@`.
fn without_std_parts(script: &str) -> String {
    let mut kept = String::new();
    let mut skipping = false;
    for line in script.lines() {
        let is_start = line.trim_start().starts_with("/* @STD_BEGIN@");
        skipping |= is_start;
        if !skipping {
            kept.push_str(line);
            kept.push('\n');
        }
        if line.trim_start().starts_with("/* @STD_END@") {
            skipping = false;
        }
    }
    kept
}

fn layout_pad(name: &str) -> u64 {
    let Ok(value) = env::var(name) else {
        return 0;
    };
    match value.parse::<u64>() {
        Ok(pad) if pad < MAX_LAYOUT_PAD => pad,
        _ => panic!("{name}={value:?} must be a byte count below {MAX_LAYOUT_PAD}"),
    }
}
