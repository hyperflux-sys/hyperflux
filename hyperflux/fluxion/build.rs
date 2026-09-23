use std::env;
use std::path::{Path, PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=src/dpdk_shim.c");
    if std::env::var_os("CARGO_FEATURE_DPDK_NET").is_none() {
        return;
    }

    let pkg_config_path = repo_local_dpdk_pkg_config_path().unwrap_or_else(|| {
        panic!(
            "dpdk-net feature requires the repo-local DPDK build; run `just dpdk-build` \
             from the repository root"
        )
    });
    // Build scripts run single-threaded before pkg-config is invoked.
    unsafe {
        env::set_var("PKG_CONFIG_PATH", &pkg_config_path);
    }

    let dpdk = pkg_config::Config::new()
        .cargo_metadata(false)
        .statik(true)
        .probe("libdpdk")
        .unwrap_or_else(|err| {
            panic!(
                "dpdk-net feature requires the repo-local libdpdk.pc from \
                 hyperflux/deps/dpdk/build; run `just dpdk-build`. pkg-config error: {err}"
            )
        });

    emit_static_dpdk_link_args(&dpdk);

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

fn emit_static_dpdk_link_args(dpdk: &pkg_config::Library) {
    let libdir = dpdk
        .link_paths
        .iter()
        .find(|path| path.join("librte_eal.a").exists())
        .unwrap_or_else(|| {
            panic!(
                "dpdk-net feature requires repo-local DPDK static archives; rerun `just dpdk-build`"
            )
        });

    for path in &dpdk.link_paths {
        println!("cargo:rustc-link-search=native={}", path.display());
    }

    println!("cargo:rustc-link-arg=-Wl,--start-group");
    println!("cargo:rustc-link-arg=-Wl,--whole-archive");

    let mut found_external_packet_driver = false;
    for archive in [
        "librte_bus_pci.a",
        "librte_bus_vdev.a",
        "librte_bus_auxiliary.a",
        "librte_mempool_ring.a",
        "librte_common_mlx5.a",
        "librte_net_af_packet.a",
        "librte_net_mlx5.a",
    ] {
        if emit_archive_if_present(libdir, archive) {
            found_external_packet_driver |=
                matches!(archive, "librte_net_af_packet.a" | "librte_net_mlx5.a");
        }
    }
    if !found_external_packet_driver {
        panic!(
            "dpdk-net feature requires repo-local DPDK with at least net/af_packet \
             or net/mlx5 enabled; rerun `just dpdk-build`"
        );
    }
    println!("cargo:rustc-link-arg=-Wl,--no-whole-archive");

    for archive in [
        "librte_ethdev.a",
        "librte_meter.a",
        "librte_net.a",
        "librte_mbuf.a",
        "librte_mempool.a",
        "librte_ring.a",
        "librte_pci.a",
        "librte_eal.a",
        "librte_telemetry.a",
        "librte_argparse.a",
        "librte_kvargs.a",
        "librte_log.a",
    ] {
        emit_archive_or_panic(libdir, archive);
    }
    for archive in ["librte_hash.a", "librte_rcu.a", "librte_timer.a"] {
        emit_archive_if_present(libdir, archive);
    }
    println!("cargo:rustc-link-arg=-Wl,--end-group");

    let mut libs = Vec::new();
    for lib in &dpdk.libs {
        // libdpdk.pc describes every DPDK feature, including its optional
        // journald backend. None of the archives selected above reference
        // systemd, so requiring its development linker symlink is spurious.
        if lib.is_empty()
            || lib == "dpdk"
            || lib == "systemd"
            || lib.starts_with("rte_")
            || lib.starts_with(":librte_")
        {
            continue;
        }
        push_unique_lib(&mut libs, lib);
    }
    for lib in ["pthread", "m", "dl", "numa", "bsd", "md", "c"] {
        push_unique_lib(&mut libs, lib);
    }
    // Static DPDK archives need their external dependencies after the archive
    // group. Cargo emits rustc-link-lib entries before rustc-link-arg entries,
    // so keep these as raw linker args to preserve the required order.
    for lib in libs {
        println!("cargo:rustc-link-arg=-l{lib}");
    }
}

fn push_unique_lib<'a>(libs: &mut Vec<&'a str>, lib: &'a str) {
    if !libs.contains(&lib) {
        libs.push(lib);
    }
}

fn emit_archive_if_present(libdir: &Path, archive: &str) -> bool {
    let path = libdir.join(archive);
    if path.exists() {
        println!("cargo:rustc-link-arg={}", path.display());
        true
    } else {
        false
    }
}

fn emit_archive_or_panic(libdir: &Path, archive: &str) {
    if !emit_archive_if_present(libdir, archive) {
        panic!(
            "missing required DPDK static archive: {}",
            libdir.join(archive).display()
        );
    }
}

fn repo_local_dpdk_pkg_config_path() -> Option<PathBuf> {
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR")?);
    let workspace_dir = manifest_dir.parent()?;
    let dpdk_build_dir = workspace_dir.join("deps/dpdk/build");
    println!("cargo:rerun-if-changed={}", dpdk_build_dir.display());
    find_file(&dpdk_build_dir, "libdpdk.pc").and_then(|path| path.parent().map(Path::to_path_buf))
}

fn find_file(root: &Path, filename: &str) -> Option<PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().is_some_and(|name| name == filename) {
                return Some(path);
            }
        }
    }
    None
}
