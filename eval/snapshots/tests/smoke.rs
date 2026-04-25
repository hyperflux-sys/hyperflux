//! Integration smoke tests for the snapshot harness.
//!
//! Every test writes to its own tempdir so repeated runs don't collide and
//! leftover state doesn't leak into the `results/` tree.

use eval_snapshots::{Manifest, SCHEMA_VERSION, create_snapshot};
use std::fs;
use std::path::PathBuf;

fn tempdir_for(test_name: &str) -> PathBuf {
    let mut base = std::env::temp_dir();
    base.push(format!(
        "eval-snapshots-test-{}-{}",
        test_name,
        std::process::id()
    ));
    // Clean any prior run of this same test under this pid.
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).expect("create tempdir");
    base
}

#[test]
fn smoke_create_snapshot_produces_manifest_and_subdirs() {
    let root = tempdir_for("basic");
    let exp_cfg = serde_json::json!({ "mode": "kflux", "vm_count": 2 });
    let snap = create_snapshot(&root, "exp1", exp_cfg.clone()).expect("create_snapshot");

    assert!(snap.exists(), "snapshot directory should exist");
    assert!(snap.join("manifest.json").exists());
    assert!(snap.join("raw").is_dir());
    assert!(snap.join("derived").is_dir());
    assert!(snap.join("figures").is_dir());

    let manifest_str = fs::read_to_string(snap.join("manifest.json")).expect("read manifest");
    let manifest: Manifest =
        serde_json::from_str(&manifest_str).expect("manifest.json is valid JSON");

    assert_eq!(manifest.schema_version, SCHEMA_VERSION);
    assert_eq!(manifest.snapshot_tool_version, "0.1.0");
    assert_eq!(manifest.experiment_config, exp_cfg);
    assert!(
        !manifest.start_timestamp_iso8601.is_empty(),
        "start_timestamp_iso8601 populated"
    );
}

#[test]
fn smoke_two_runs_produce_distinct_paths() {
    let root = tempdir_for("distinct-paths");
    let cfg = serde_json::json!({ "mode": "affinity" });

    let a = create_snapshot(&root, "exp2", cfg.clone()).expect("first snapshot");
    // Sleep one second so the second-precision timestamp differs.
    std::thread::sleep(std::time::Duration::from_millis(1_100));
    let b = create_snapshot(&root, "exp2", cfg).expect("second snapshot");

    assert_ne!(a, b, "two consecutive snapshots must have distinct paths");
}

#[test]
fn smoke_exp_name_rejects_path_traversal() {
    let root = tempdir_for("traversal-reject");
    let cfg = serde_json::json!({});
    let err =
        create_snapshot(&root, "../evil", cfg).expect_err("'..' in exp_name must be rejected");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn smoke_exp_name_rejects_slash() {
    let root = tempdir_for("slash-reject");
    let cfg = serde_json::json!({});
    let err = create_snapshot(&root, "a/b", cfg).expect_err("'/' in exp_name must be rejected");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}
