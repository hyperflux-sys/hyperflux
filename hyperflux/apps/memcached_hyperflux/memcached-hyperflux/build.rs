use std::path::Path;

fn main() {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let link_script = Path::new(&manifest_dir).join("../link.ld");
    println!(
        "cargo:rustc-link-arg-bin=memcached_hyperflux=-T{}",
        link_script.display()
    );
    println!("cargo:rustc-link-arg-bin=memcached_hyperflux=-no-pie");
}
