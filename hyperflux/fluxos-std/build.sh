#!/usr/bin/env bash
# Build the Rust standard library for FluxOS into target/sysroot, from the
# sources of the pinned Rust release, library.patch and library/. Programs for
# x86_64-unknown-fluxos are compiled against it. Takes under a minute, and does
# nothing when target/sysroot is up to date.
#
# RUST_SRC_PATH is the `library` directory of Rust's sources, if they are not
# where rustup puts them, for example because the toolchain is not yours.
#
# Usage: hyperflux/fluxos-std/build.sh
set -euo pipefail

if [[ -n "${RUST_SRC_PATH:-}" ]]; then
  RUST_SRC_PATH="$(realpath -- "${RUST_SRC_PATH}")"
fi
cd "$(dirname "${BASH_SOURCE[0]}")"

TARGET=x86_64-unknown-fluxos
INPUTS=(library library.patch "${TARGET}.json" build.sh) # as in rustc-wrapper.sh and hyperflux-vmm/build.rs

fail() {
  printf 'fluxos-std: %s\n' "$@" >&2
  exit 1
}

pinned="$(sed -n 's/^channel = "\(.*\)"$/\1/p' ../../rust-toolchain.toml)"
export RUSTUP_TOOLCHAIN="${pinned}" # whatever the caller's shell selects
if [[ "$(rustc --version)" != "rustc ${pinned} "* ]]; then
  fail "library.patch is for Rust ${pinned}, but $(command -v rustc) is $(rustc --version)."
fi
source="${RUST_SRC_PATH:-$(rustc --print sysroot)/lib/rustlib/src/rust/library}"
if [[ ! -d "${source}/std" ]]; then
  fail "the sources of the standard library are not in ${source}." \
    "To install them, run: rustup component add rust-src --toolchain ${pinned}"
fi

mkdir -p target
exec 9>target/lock
flock 9

# Taken now, so that a change made during the build is seen as newer.
touch target/started
id="$({
  rustc -vV
  echo "${source}"
  find "${INPUTS[@]}" -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum
} | sha256sum | cut -d' ' -f1)"
if [[ -f target/sysroot/id && "$(<target/sysroot/id)" == "${id}" ]]; then
  touch -r target/started target/sysroot/id
  exit 0
fi

echo "fluxos-std: building the standard library"
rm -rf target/library target/sysroot target/new
cp -R "${source}" target/library
chmod -R u+w target/library
patch --quiet --fuzz=0 --directory=target/library --strip=1 <library.patch
cp -R library/. target/library

libraries="target/new/lib/rustlib/${TARGET}/lib"
mkdir -p "${libraries}"
cp "${TARGET}.json" "target/new/lib/rustlib/${TARGET}/target.json"

# The standard library uses unstable features, and so does a target that is not
# built into rustc. RUSTC_BOOTSTRAP allows both, as in Rust's own build.
commit="$(rustc -vV | sed -n 's/^commit-hash: //p')"
flags=(
  "--sysroot=${PWD}/target/new"
  -Zunstable-options
  -Zforce-unstable-if-unmarked
  -Cembed-bitcode=yes # for guests that use link-time optimization
  "--remap-path-prefix=${PWD}/target/library=/rustc/${commit}/library"
)
(
  IFS=$'\x1f'
  # A build script that runs this has these variables for its own build.
  env -u CARGO_BUILD_TARGET -u CARGO_BUILD_RUSTC -u CARGO_BUILD_RUSTC_WRAPPER \
    -u CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER -u RUSTC -u RUSTC_WRAPPER -u RUSTC_WORKSPACE_WRAPPER \
    RUSTC_BOOTSTRAP=1 __CARGO_DEFAULT_LIB_METADATA="${TARGET}" \
    CARGO_ENCODED_RUSTFLAGS="${flags[*]}" CARGO_TARGET_DIR="${PWD}/target/build" \
    cargo build --release --locked --offline --quiet \
    --manifest-path target/library/sysroot/Cargo.toml --target "${TARGET}" \
    --no-default-features --features compiler-builtins-mem \
    --config 'source.crates-io.replace-with="vendored-sources"' \
    --config "source.vendored-sources.directory='${PWD}/target/library/vendor'" \
    --message-format=json-render-diagnostics
) >target/messages.json

# Cargo names every library that it built in its messages.
grep -o "\"[^\"]*/${TARGET}/[^\"]*-[0-9a-f]\{16\}\.rlib\"" target/messages.json |
  tr -d '"' | sort -u | xargs -d '\n' cp -t "${libraries}"

printf '%s\n' "${pinned}" >target/new/release
printf '%s\n' "${id}" >target/new/id
touch -r target/started target/new/id
# Cargo asks rustc for its version again, and so rebuilds what used the old
# library, only when the wrapper is newer than its last answer. The first time is
# for the case that this script is stopped between the two.
touch rustc-wrapper.sh
mv target/new target/sysroot
touch rustc-wrapper.sh
