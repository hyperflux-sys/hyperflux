# Rust standard library for FluxOS

With this, a guest can use `std` and many packages from crates.io. It is optional:
guests for `x86_64-unknown-none` neither need nor contain it.

`build.sh` copies the sources of the pinned Rust release, applies `library.patch`,
adds the files in `library/`, and builds the result into `target/sysroot` with the
ordinary stable compiler. A program for `x86_64-unknown-fluxos` is compiled through
`rustc-wrapper.sh`, which its workspace names in `.cargo/config.toml`:

```toml
[build]
target = "x86_64-unknown-fluxos"
rustc-wrapper = "../fluxos-std/rustc-wrapper.sh"
```

The wrapper uses the library in `target/sysroot` for that target only. Build scripts
and procedural macros get the compiler as it is. If the library is missing or older
than its sources, the wrapper says which command to run.

The target differs from `x86_64-unknown-none` in two ways that matter: it uses SSE2
registers for floating point, and it has thread-local variables.

## What std asks of FluxOS

`library/std/src/sys/pal/fluxos/abi.rs` declares every function that `std` calls in
FluxOS. Nothing checks these declarations against the definitions, so change both
together.

An operation that FluxOS does not have must not fail silently at run time. It goes
through `unsupported_operation!` with a name that starts with `fluxos_unsupported_`,
which nothing defines. A program that can reach the operation then does not link, and
the linker prints the name. Do not return an "unsupported" error without it. Files
still do, until FluxOS has them.

A thread keeps its vCPU until it waits or yields. The time limits of the threads that
began to wait on the same vCPU, also of `sleep`, are noticed only then. So a long
computation should call `std::thread::yield_now()` now and then.

## Change the library

Files of our own go into `library/`, at the path they have in Rust's sources. Changes
to existing files go into `library.patch`; keep those to a few lines each, because
every new Rust release can move the text around them. To change the patch, run
`build.sh`, edit the files in `target/library`, and write the difference:

```bash
cd hyperflux/fluxos-std/target
ln -sfn "$(rustc --print sysroot)/lib/rustlib/src/rust/library" original
diff -ru original library | grep -v '^Only in' >../library.patch
```

`std` has no stable interface to its platforms. After a change of the release in
`rust-toolchain.toml`, compare the files in `library/` with those of Hermit, which
is the platform most like FluxOS (`std/src/sys/**/hermit.rs`).
