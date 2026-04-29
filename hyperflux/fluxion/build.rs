fn main() {
    println!("cargo:rerun-if-changed=src/dpdk_shim.c");
    println!("cargo:rerun-if-env-changed=PKG_CONFIG_PATH");
    if std::env::var_os("CARGO_FEATURE_DPDK_NET").is_none() {
        return;
    }

    let dpdk = pkg_config::Config::new()
        .cargo_metadata(true)
        .probe("libdpdk")
        .expect("dpdk-net feature requires libdpdk via pkg-config");

    let mut build = cc::Build::new();
    build.file("src/dpdk_shim.c").warnings(false);
    if cfg!(target_arch = "x86_64") {
        build.flag_if_supported("-mssse3");
    }
    for include in dpdk.include_paths {
        build.include(include);
    }
    build.compile("hf_dpdk_shim");
}
