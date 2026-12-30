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

A program depends on `hyperflux-fluxos` with the feature `std`, names it once with
`use hyperflux_fluxos as _;`, and has an ordinary `main`. The target names the linker
script, so `.cargo/config.toml` must not. The workspace has the same release profile as
all guests. [`guests/`](guests) has examples, which test the library.

Threads have stacks of 256 KB, and Rust gives them 2 MB elsewhere. A package that goes
deeper, for example a parser of nested data, ends the VM. For such a program, set
`FLUXOS_THREAD_STACK_KB`; see [FluxOS](../hyperflux-fluxos/AGENTS.md#boot-and-memory).

The target differs from `x86_64-unknown-none` in two ways that matter: it uses SSE2
registers for floating point, and it has thread-local variables.

## What std asks of FluxOS

`library/std/src/sys/pal/fluxos/abi.rs` declares every function that `std` calls in
FluxOS. Nothing checks these declarations against the definitions, so change both
together.

An operation that FluxOS does not have must not fail silently at run time. It goes
through `unsupported_operation!` with a name that starts with `fluxos_unsupported_`,
which nothing defines. A program that can reach the operation then does not link, and
the linker prints the name. Do not return an "unsupported" error without it.

Often a package contains such a call but the program never makes it, or copes when it
fails. After checking that, the program accepts the name, and the call returns an error:

```rust
hyperflux_fluxos::accept_unsupported!(fluxos_unsupported_process_spawn);
```

A thread keeps its vCPU until it waits or yields. The time limits of the threads that
began to wait on the same vCPU, also of `sleep`, are noticed only then. So a long
computation should call `std::thread::yield_now()` now and then.

Some answers are fixed: the current directory is `/`, the first argument is `program`,
and standard input is empty.

## Files

A directory that is attached to the VM as `LABEL` is `/LABEL`, and `/` lists all of them.
They are read-only: a change fails with `ErrorKind::ReadOnlyFilesystem`. A path that leads
out of an attached directory, also through a symlink, fails with
`ErrorKind::PermissionDenied`, even if it leads into another one. A directory cannot be
opened as a file, not even to ask for its metadata.

Files of the host can change while the guest reads them, like on a network filesystem.
Every read leaves the VM, so read in large pieces, and do not ask for metadata that
`read_dir` has already given.

## Test

`just test fluxos` builds the library and the guests, and runs them in VMs, also while
the host takes cores from them (`hyperflux-vmm/tests/fluxos_std.rs`). It needs the
sources of the library: `rustup component add rust-src`.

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
