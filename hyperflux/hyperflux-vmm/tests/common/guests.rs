//! Paths of the guest programs that `hyperflux-vmm/build.rs` builds.
//!
//! A missing program fails the test. Skipping it would report a test that
//! never ran as passed.

use std::path::PathBuf;

const GUEST_APPS: &str = "hyperflux-guest-apps/target/x86_64-unknown-none/release";

/// Path of an example from `hyperflux-guest-apps/examples`.
#[allow(dead_code)]
pub fn guest_app_path(name: &str) -> PathBuf {
    built_guest(&format!("{GUEST_APPS}/examples/{name}"))
}

/// Path of a TPC-H guest, such as `tpch_q1_continuous`.
#[allow(dead_code)]
pub fn tpch_guest_path(name: &str) -> PathBuf {
    built_guest(&format!("{GUEST_APPS}/{name}"))
}

/// Path of a guest from `fluxos-std/guests`, which uses the Rust standard library.
#[allow(dead_code)]
pub fn std_guest_path(name: &str) -> PathBuf {
    built_guest(&format!(
        "fluxos-std/guests/target/x86_64-unknown-fluxos/release/{name}"
    ))
}

/// Path of the guest `avx2`, built with the feature of the same name.
#[allow(dead_code)]
pub fn avx2_guest_path() -> PathBuf {
    built_guest("fluxos-std/guests/target/avx2/x86_64-unknown-fluxos/release/avx2")
}

fn built_guest(program: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crate is in the hyperflux workspace")
        .join(program);
    assert!(
        path.exists(),
        "guest program {} is missing. The hyperflux-vmm build script builds it; if it was \
         deleted since, run `touch hyperflux/hyperflux-vmm/build.rs` and build again",
        path.display()
    );
    path
}
