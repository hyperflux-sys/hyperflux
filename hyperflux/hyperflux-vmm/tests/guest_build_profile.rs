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
