#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
make -C hyperflux/kflux clean
just build-kflux
export PKG_CONFIG_PATH="$PWD/hyperflux/deps/dpdk/build/meson-private"
(cd hyperflux && cargo build --release -p fluxion --features dpdk-net)
(cd hyperflux && cargo build --release -p hf-ctl)
cargo build --manifest-path eval/scenarios/Cargo.toml --release
(cd hyperflux/apps/memcached_hyperflux && cargo build -p memcached-hyperflux --release --target x86_64-unknown-none)
(cd hyperflux/apps/x264 && cargo build -p x264-hyperflux --release --target x86_64-unknown-none)

bash hyperflux/scripts/check-rdtsc-exiting.sh
