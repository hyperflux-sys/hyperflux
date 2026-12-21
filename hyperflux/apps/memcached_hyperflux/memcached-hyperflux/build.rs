fn main() {
    // Scripts build this guest with --manifest-path from the repository root,
    // where Cargo does not read this workspace's .cargo/config.toml, so the
    // linker script is named here and only here. FluxOS's build script puts
    // fluxos.ld on the linker search path.
    for bin in ["memcached_hyperflux", "memcached_loadgen_hyperflux"] {
        println!("cargo:rustc-link-arg-bin={bin}=-Tfluxos.ld");
        println!("cargo:rustc-link-arg-bin={bin}=-no-pie");
    }
}
