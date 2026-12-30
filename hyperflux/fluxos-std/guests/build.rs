//! Compiles the C code that the guest `checks` runs.

fn main() {
    let source = "src/bin/checks/code.c";
    for input in [source, "../c-library/cc.sh", "../c-library/include"] {
        println!("cargo::rerun-if-changed={input}");
    }
    cc::Build::new().file(source).compile("code");
}
