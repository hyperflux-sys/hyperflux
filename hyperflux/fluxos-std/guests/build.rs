//! Compiles the C code that the guest `checks` runs.

fn main() {
    let sources = ["src/bin/checks/code.c", "src/bin/checks/threads.c"];
    let library = ["../c-library/cc.sh", "../c-library/include"];
    for input in sources.iter().chain(&library) {
        println!("cargo::rerun-if-changed={input}");
    }
    cc::Build::new().files(sources).compile("code");
}
