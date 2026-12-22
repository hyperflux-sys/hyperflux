fn main() {
    // Scripts build this guest with --manifest-path from the repository root,
    // where Cargo does not read this workspace's .cargo/config.toml, so the
    // linker script is named here and only here. FluxOS's build script puts
    // fluxos.ld on the linker search path.
    println!("cargo:rustc-link-arg-bin=x264_hyperflux=-Tfluxos.ld");
    println!("cargo:rustc-link-arg-bin=x264_hyperflux=-no-pie");
}
