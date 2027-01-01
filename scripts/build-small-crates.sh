#!/usr/bin/env bash
# Build the crates and feature variants that the workspace build leaves out:
# probes, workload guests, benchmark helpers. Three crates are not built here,
# because they need a source checkout under deps/ (see THIRD_PARTY.md):
# hyperlight-hello, hyperlight-runner and dandelion-kvm-runner.
#
# Needs the sources of the Rust standard library: rustup component add rust-src
#
# Usage: scripts/build-small-crates.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

build() { # FOLDER CARGO_ARGS...
  local dir="$1"
  shift
  echo "::group::${dir} $*"
  # Run in the folder: guests take linker flags from its .cargo/config.toml.
  (cd "${dir}" && cargo build "$@")
  echo "::endgroup::"
}

GUEST=(--release --target x86_64-unknown-none)
HOST=(--release --target x86_64-unknown-linux-gnu)

build hyperflux/hyperflux-guest-apps/rdtsc_trap_probe --release
build hyperflux/hyperflux-guest-apps/startup_latency_probe --release
build hyperflux/hyperflux-guest-apps/uthread_spawn_probe --release
build hyperflux/hyperflux-guest-apps/uthread_spawn_probe_common --release
hyperflux/fluxos-std/build.sh
build hyperflux/apps/agent-tools --release
build hyperflux/apps/memcached_hyperflux -p memcached-hyperflux "${GUEST[@]}"
build hyperflux/apps/memcached_hyperflux -p memcached-linux "${HOST[@]}"
build hyperflux/apps/webserver -p webserver-hyperflux "${GUEST[@]}"
build hyperflux/apps/webserver -p webserver-linux "${HOST[@]}"
build hyperflux/apps/x264 -p x264-hyperflux "${GUEST[@]}"
build hyperflux/apps/x264 -p x264-linux "${HOST[@]}"
build bench/file-read/guest --release
build bench/file-read/guest "${HOST[@]}"
build bench/thread-spawn/workloads/tokio --release
build eval/common/guests/hyperflux-hello --release
build eval/common/host-runners/hyperflux-runner --release
build eval/resource-efficiency/clock --release
build eval/resource-efficiency/exchange --release
build eval/resource-efficiency/guest --release
build eval/resource-efficiency/peer-host --release
build eval/tpch/tpch-q1-common --release

for features in --no-default-features \
  "--features fluxion/cooperative-only" \
  "--features fluxion/harvest-mechanism-donation"; do
  echo "::group::fluxion ${features}"
  # shellcheck disable=SC2086 # an option and its value
  (cd hyperflux && cargo check -p fluxion --all-targets --features fluxion/testing ${features})
  echo "::endgroup::"
done
