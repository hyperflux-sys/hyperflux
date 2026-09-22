#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/guest"
cargo build --offline --release "$@"
