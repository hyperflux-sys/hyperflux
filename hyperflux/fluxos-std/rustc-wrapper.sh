#!/bin/sh
# Cargo runs this in place of rustc (`build.rustc-wrapper`) for programs that use
# the standard library of FluxOS. It compiles crates for x86_64-unknown-fluxos
# against target/sysroot, and passes everything else on unchanged: build scripts
# and procedural macros see an ordinary stable compiler.
#
# Usage: rustc-wrapper.sh RUSTC ARGS...
set -eu

here=$(dirname "$0")
sysroot=$here/target/sysroot

fail() {
    echo "error: $1" >&2
    exit 1
}

for_fluxos=
probe=
random=
previous=
for argument; do
    case "$previous $argument" in
    "--target x86_64-unknown-fluxos" | *" --target=x86_64-unknown-fluxos") for_fluxos=1 ;;
    "--crate-name ___") probe=1 ;; # Cargo asks for the properties of the target
    "--cfg getrandom_backend="* | *" --cfg=getrandom_backend="*) random=1 ;;
    esac
    previous=$argument
done

if [ -n "$for_fluxos" ]; then
    build="Run: $(cd "$here" && pwd)/build.sh"
    [ -f "$sysroot/id" ] || fail "the Rust standard library for FluxOS is not built. $build"
    changed=$(cd "$here" && find library library.patch x86_64-unknown-fluxos.json build.sh \
        -newer target/sysroot/id -print -quit)
    [ -z "$changed" ] || fail "the Rust standard library for FluxOS is out of date. $build"
    if [ -n "$probe" ]; then
        release=$(cat "$sysroot/release")
        case "$("$1" --version)" in
        "rustc $release "*) ;;
        *) fail "programs for FluxOS need Rust $release, and Cargo uses $("$1" --version). \
Run: export RUSTUP_TOOLCHAIN=$release" ;;
        esac
    fi
    # The package getrandom calls FluxOS, unless the program has chosen something else.
    [ -n "$random" ] || set -- "$@" --cfg 'getrandom_backend="custom"'
    # rustc has no such target of its own, and takes one from elsewhere only with
    # unstable options. The empty list keeps unstable features from the crates.
    export RUSTC_BOOTSTRAP=1
    exec "$@" --sysroot "$(cd "$sysroot" && pwd)" -Zunstable-options -Zallow-features=
fi

if [ "$previous" = -vV ] && [ -f "$sysroot/id" ]; then
    # Part of what Cargo compares to decide whether to build a crate again. This
    # script is in it because it chooses options.
    "$@"
    echo "fluxos-std: $(cat "$sysroot/id") $(cksum <"$0")"
    exit
fi

exec "$@"
