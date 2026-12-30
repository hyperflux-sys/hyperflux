//! Every guest binary is built with the same release profile.
//!
//! A guest is one static ELF: the application and FluxOS, compiled together.
//! Cargo reads `[profile]` only from the manifest at the workspace root, so the
//! application's root manifest decides how FluxOS is optimized too. This test
//! keeps all guest manifests on one profile, so a measurement never depends on
//! which guest happened to be size-optimized.

use std::fs;
use std::path::{Path, PathBuf};

/// The release profile every guest manifest declares.
const GUEST_RELEASE_PROFILE: &[(&str, &str)] = &[
    ("panic", "\"abort\""),
    ("opt-level", "3"),
    ("codegen-units", "1"),
    ("lto", "true"),
];

/// Directories that hold guest crates, relative to the repository root.
const GUEST_DIRS: &[&str] = &[
    "hyperflux/hyperflux-fluxos",
    "hyperflux/hyperflux-guest-apps",
    "hyperflux/fluxos-std/guests",
    "hyperflux/apps",
    "eval/tpch/tpch-q1-common",
    "eval/common/guests",
    "eval/resource-efficiency/guest",
];

/// Guest workspace roots, which must declare the profile themselves.
const GUEST_ROOTS: &[&str] = &[
    "hyperflux/hyperflux-fluxos",
    "hyperflux/hyperflux-guest-apps",
    "hyperflux/hyperflux-guest-apps/rdtsc_trap_probe",
    "hyperflux/hyperflux-guest-apps/startup_latency_probe",
    "hyperflux/hyperflux-guest-apps/uthread_spawn_probe",
    "hyperflux/fluxos-std/guests",
    "hyperflux/apps/agent-tools",
    "hyperflux/apps/memcached_hyperflux",
    "hyperflux/apps/webserver",
    "hyperflux/apps/x264",
    "eval/common/guests/hyperflux-hello",
    "eval/resource-efficiency/guest",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}

fn manifests(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            let name = path.file_name().unwrap();
            if name != "target" && name != "deps" && name != ".git" {
                manifests(&path, out);
            }
        } else if path.file_name().unwrap() == "Cargo.toml" {
            out.push(path);
        }
    }
}

fn release_profile(manifest: &Path) -> Option<toml::Table> {
    let text = fs::read_to_string(manifest).unwrap();
    let doc: toml::Table = toml::from_str(&text)
        .unwrap_or_else(|e| panic!("{} does not parse: {e}", manifest.display()));
    doc.get("profile")?.get("release")?.as_table().cloned()
}

fn check(manifest: &Path, profile: &toml::Table) -> Vec<String> {
    let mut problems = Vec::new();
    for (key, want) in GUEST_RELEASE_PROFILE {
        let got = profile.get(*key).map(|v| v.to_string());
        if got.as_deref() != Some(*want) {
            problems.push(format!(
                "{}: [profile.release] {key} is {}, want {want}",
                manifest.display(),
                got.as_deref().unwrap_or("unset"),
            ));
        }
    }
    problems
}

#[test]
fn every_guest_manifest_uses_the_guest_release_profile() {
    let root = repo_root();
    let mut found = Vec::new();
    for dir in GUEST_DIRS {
        manifests(&root.join(dir), &mut found);
    }

    let mut problems = Vec::new();
    for manifest in &found {
        if let Some(profile) = release_profile(manifest) {
            problems.extend(check(manifest, &profile));
        }
    }
    for dir in GUEST_ROOTS {
        let manifest = root.join(dir).join("Cargo.toml");
        if release_profile(&manifest).is_none() {
            problems.push(format!("{}: no [profile.release]", manifest.display()));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// Directories a guest is built from. Each must link with FluxOS's `fluxos.ld`
/// exactly once. `eval/common/guests/hyperflux-hello` keeps its own script. Guests
/// with the standard library are not here: their target names the script.
const GUEST_BUILD_DIRS: &[&str] = &[
    "hyperflux/hyperflux-fluxos",
    "hyperflux/hyperflux-guest-apps",
    "hyperflux/hyperflux-guest-apps/rdtsc_trap_probe",
    "hyperflux/hyperflux-guest-apps/startup_latency_probe",
    "hyperflux/hyperflux-guest-apps/tpch_q1",
    "hyperflux/hyperflux-guest-apps/tpch_q6",
    "hyperflux/hyperflux-guest-apps/uthread_spawn_probe",
    "hyperflux/apps/memcached_hyperflux",
    "hyperflux/apps/webserver",
    "hyperflux/apps/x264",
    "eval/resource-efficiency/guest",
];

/// Where a guest built from `dir` names its linker script: the `rustflags`
/// of every `.cargo/config.toml` from `dir` up to the repository root, which
/// Cargo merges, and the build scripts of its packages. Scripts build some
/// guests with `--manifest-path` from the repository root, where Cargo reads
/// none of those configs, so those guests name the script in `build.rs`.
fn linker_scripts(root: &Path, dir: &Path) -> Vec<String> {
    let mut scripts = Vec::new();
    let mut at = Some(dir);
    while let Some(d) = at {
        let config = d.join(".cargo/config.toml");
        if config.exists() {
            let doc: toml::Table = toml::from_str(&fs::read_to_string(&config).unwrap())
                .unwrap_or_else(|e| panic!("{} does not parse: {e}", config.display()));
            let flags = doc
                .get("target")
                .and_then(|t| t.get("x86_64-unknown-none"))
                .and_then(|t| t.get("rustflags"))
                .and_then(|f| f.as_array());
            for flag in flags.into_iter().flatten() {
                if let Some(script) = flag.as_str().and_then(|f| f.strip_prefix("link-arg=-T")) {
                    scripts.push(format!("{script} ({})", config.display()));
                }
            }
        }
        if d == root {
            break;
        }
        at = d.parent();
    }

    let mut packages = Vec::new();
    manifests(dir, &mut packages);
    for manifest in packages {
        let build_rs = manifest.with_file_name("build.rs");
        let Ok(text) = fs::read_to_string(&build_rs) else {
            continue;
        };
        if let Some((_, rest)) = text.split_once("=-T") {
            let script: String = rest
                .chars()
                .take_while(|c| *c != '"' && *c != '{')
                .collect();
            scripts.push(format!("{script} ({})", build_rs.display()));
        }
    }
    scripts
}

/// lld reads a script named twice twice. Its second SECTIONS restarts at
/// GUEST_CODE_START, which moved `__bss_start` and `__bss_end` there, and with
/// a layout offset in `.text` overlaps the first.
#[test]
fn every_guest_links_with_fluxos_ld_once() {
    let root = repo_root();
    let mut problems = Vec::new();
    for dir in GUEST_BUILD_DIRS {
        let scripts = linker_scripts(&root, &root.join(dir));
        if scripts.len() != 1 || !scripts[0].starts_with("fluxos.ld ") {
            problems.push(format!(
                "{dir}: linker scripts {scripts:?}, want fluxos.ld once"
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
