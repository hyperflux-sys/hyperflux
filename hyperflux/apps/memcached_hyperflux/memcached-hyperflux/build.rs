use std::path::Path;

fn main() {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let link_script = Path::new(&manifest_dir).join("../link.ld");
    for bin in [
        "memcached_hyperflux",
        "memcached_loadgen_hyperflux",
        "memcached_noop_hyperflux",
    ] {
        println!("cargo:rustc-link-arg-bin={bin}=-T{}", link_script.display());
        println!("cargo:rustc-link-arg-bin={bin}=-no-pie");
    }
}
