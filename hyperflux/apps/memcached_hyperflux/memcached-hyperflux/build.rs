fn main() {
    require_static_relocation_model();
    // Named here and only here: naming the linker script twice breaks the link.
    // FluxOS's build script puts fluxos.ld on the linker search path.
    for bin in ["memcached_hyperflux", "memcached_loadgen_hyperflux"] {
        println!("cargo:rustc-link-arg-bin={bin}=-Tfluxos.ld");
        println!("cargo:rustc-link-arg-bin={bin}=-no-pie");
    }
}

/// Cargo reads `.cargo/config.toml` from the directory it runs in, not from the
/// manifest's. A guest build started elsewhere silently loses the flags there
/// and gives a different binary, so refuse it.
fn require_static_relocation_model() {
    println!("cargo:rerun-if-env-changed=CARGO_ENCODED_RUSTFLAGS");
    let guest = std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|os| os == "none");
    let rustflags = std::env::var("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default();
    if guest && !rustflags.contains("relocation-model=static") {
        panic!(
            "build this guest from hyperflux/apps/memcached_hyperflux, so that Cargo reads its .cargo/config.toml"
        );
    }
}
