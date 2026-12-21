//! Warns when FluxOS is compiled size-optimized.
//!
//! FluxOS takes the optimization level of the application it is linked into,
//! because Cargo reads `[profile]` only from the workspace root. A guest built
//! with `opt-level = "s"` or `"z"` runs FluxOS and the application much slower,
//! so say so in the application's build.

use std::env;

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
}
