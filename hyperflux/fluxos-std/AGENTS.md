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

A thread keeps its vCPU until it waits or yields, or until Fluxion interrupts it at the
end of its [time slice](../../bench/time-slice/README.md) because other threads or the
network wait. Received data and the time limits of the threads that began to wait on the
same vCPU, also of `sleep`, are noticed only then, so they can be late by a time slice.
In a VM without time slices or without Fluxion, a long computation should call
`std::thread::yield_now()` now and then.

Some answers are fixed: the current directory is `/`, the first argument is `program`,
and standard input is empty.

`std::thread::available_parallelism` gives the number of vCPUs of the VM. That is the
maximum, not the number of cores that the VM has at the moment. A program that wants the
current number uses `capacity()` and `wait_for_capacity_change()` from
`hyperflux_fluxos::fluxos::runtime`. The package `num_cpus` from crates.io does not know
FluxOS and always gives 1.

## Functions that run before and after `main`

Packages and C code can register functions that run before `main`, for example with the
package `ctor` or `__attribute__((constructor))`. FluxOS calls them in the first thread,
in the order of their priorities, and they can use all of `std`. They get empty lists of
arguments and environment variables: use `std::env` or `getenv`.

Functions that are registered to run at the end, for example with
`__attribute__((destructor))`, run in the opposite order when `main` returns or a thread
calls `std::process::exit`, whatever the status. They do not run after a panic or
`abort`. Other threads run until the last one returns. Then the VM stops, and
`hf-ctl list` shows the exit status, of which the lowest eight bits count, as on Linux.

The package `inventory` from crates.io does not know FluxOS. It compiles, but registers
nothing, and its lists are empty.

## Random numbers

They come from the CPU's instruction RDRAND, for `std` and for packages that use
`getrandom`, for example `rand` and `uuid`. Nothing in the program is needed for that:
FluxOS defines the functions that `getrandom` calls on a system that it does not know,
and the wrapper sets `getrandom_backend="custom"` for it, unless the program sets another.

Only version 0.2 of `getrandom` also needs its feature `custom`. If it says that the
target is not supported, add this to the program, even if only another package uses it:

```toml
getrandom = { version = "0.2", features = ["custom"] }
```

A program must not define these functions itself or use `register_custom_getrandom!`. The
linker then reports `__getrandom_custom` or `__getrandom_v03_custom` as a duplicate or
"multiply defined" symbol, and with link-time optimization also that it "failed to load
bitcode". Remove the definition from the program.

## Files

A directory that is attached to the VM as `LABEL` is `/LABEL`, and `/` lists all of them.
They are read-only: a change fails with `ErrorKind::ReadOnlyFilesystem`. A path that leads
out of an attached directory, also through a symlink, fails with
`ErrorKind::PermissionDenied`, even if it leads into another one. A directory cannot be
opened as a file, not even to ask for its metadata.

Files of the host can change while the guest reads them, like on a network filesystem. What a
program reads, and the size that it gets, can be what an earlier read or the opening of the file
has brought, if that ended less than a millisecond ago.

Leaving the VM takes longer than reading a small file on the host, so FluxOS does it rarely:

- A file of up to 64 KB takes one call: opening it brings the content, the metadata and the
  end. A directory with up to 16 KB of names takes one call too.
- A program that reads a larger file in small pieces, one after the other, gets them from
  pieces of 64 KB. With a buffer of more than 32 KB on the heap, the host writes straight to
  that buffer, which is best for large files.
- Each `fs::metadata` is a call. Do not ask for what `read_dir` has already given.

## Network

`TcpStream` and `TcpListener` work as on Linux in a VM that has a network, with the
limits and errors that [FluxOS](../hyperflux-fluxos/docs/packet-runtime.md) describes. A
VM without one gets `ErrorKind::NetworkUnreachable`. The differences:

- A program cannot connect to its own VM, neither as 127.0.0.1 nor by its address.
  Listen on 0.0.0.0.
- There is no IPv6 (`ErrorKind::Unsupported`), and `UdpSocket` and names of machines are
  unsupported operations as above. An address in text, such as `"10.0.0.2:80"`, needs no
  lookup, but the linker cannot know that. If all addresses of the program are numbers,
  accept `fluxos_unsupported_net_lookup_host`.
- FluxOS sends everything at once, as if `set_nodelay(true)` was always on. Options for
  TTL, linger and keepalive are unsupported operations.
- When the program ends, FluxOS closes the connections that are still open. The VM stays
  for up to a second until the peers have received everything that was sent.

Each thread that waits for the network needs its stack, but no core. One thread can also
wait for many connections, with `std::os::fluxos::net`. That is meant for libraries such as
`mio`, which need it where they use `epoll` on Linux.

## tokio

`tokio`, `mio` and `socket2` do not know FluxOS. Take them from the repositories that
[`guests/Cargo.toml`](guests/Cargo.toml) names, with the same `[patch.crates-io]`, which
counts only in the `Cargo.toml` of the workspace. Packages that are built on them, such as
`axum` and `reqwest`, then work as they are. [`guests/tokio`](guests/tokio/src/bin) has
examples, which also show the unsupported operations that a program has to accept.

`tokio::signal::ctrl_c` waits forever, because nobody can send a signal to a VM.

## AVX

Programs use SSE2, and libraries that ask the CPU can use up to SSE4.2. For AVX and AVX2,
enable the feature `avx2` of `hyperflux-fluxos`. Libraries that ask with
`is_x86_feature_detected!` then find it, unless the CPU does not have it.

Enable it only for programs that get faster from it: when the host takes a core, FluxOS
has more registers to save, and each thread needs more memory for that. Without the
feature, a program that uses AVX instructions anyway does not compile if they come from
`-C target-feature` or `target-cpu`, and otherwise ends with a message that names the
feature. There is no support for AVX-512.

## Packages with C code

Many packages compile C in their build scripts. For that, name the compiler in
`.cargo/config.toml`, and depend on `fluxos-c-library`, with `use fluxos_c_library as _;`
next to the one for `hyperflux_fluxos`:

```toml
[env]
CC_x86_64_unknown_fluxos = { value = "../fluxos-std/c-library/cc.sh", relative = true }
```

`c-library/cc.sh` runs the host's `cc` without the headers of the host and with the
options that code in FluxOS needs. The most important one is `-mno-red-zone`: interrupts
use the stack of the code that they interrupt. Never compile C for a guest without it.
The script also defines `__fluxos__` instead of `__linux__` and `__unix__`. A package that
does not know this system may use its slowest code, or stop with an error.

C code must not change the rounding mode for longer than one call from Rust
(`_mm_setcsr`): FluxOS does not save it when a thread waits.

[`c-library`](c-library/src/lib.rs) has only the functions that a program has needed so
far, and is no way to run programs written for Linux. C code can use locks and
thread-local values of POSIX threads, but cannot start threads. Output and formatting of
text are unsupported operations as above, because packages use them for logs only. Cargo
does not notice changes of `cc.sh` and `include/`: run `cargo clean` after one.

## Test

`just test fluxos` builds the library and the guests, and runs them in VMs, also while
the host takes cores from them (`hyperflux-vmm/tests/fluxos_std.rs`). It needs the
sources of the library: `rustup component add rust-src`.

`std::net` needs two VMs in Fluxion (`fluxion/tests/packet_same_host.rs`). `just test`
includes that, and `just test fluxion --features fluxion/std-guests std_net` runs it alone.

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
