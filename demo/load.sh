#!/usr/bin/env bash
# Send a memcached VM a load that changes every ten seconds, until Ctrl-C.
#
# Usage: demo/load.sh ADDRESS RATE...
#   ADDRESS   the VM, for example 10.77.0.40
#   RATE...   requests per second, ten seconds each; the list repeats
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ $# -lt 2 ]]; then
  echo "usage: demo/load.sh ADDRESS RATE..." >&2
  exit 2
fi
driver=eval/memcached/target/release/memcached-driver
if [[ ! -x "${driver}" ]]; then
  echo "The load generator is not built. Run:" >&2
  echo "  cargo build --release --manifest-path eval/memcached/Cargo.toml" >&2
  exit 1
fi

address="$1"
shift
phases=()
for rate in "$@"; do
  phases+=(--rate-phase "p${#phases[@]}:10:${rate}")
done

trap 'exit 130' INT TERM
while :; do
  echo "$(date +%T) ${address}: $* requests/s"
  "${driver}" --addr "${address}:11211" --connections 64 --backend-label hyperflux \
    --out "/tmp/hyperflux-demo-${address}" "${phases[@]}" |
    tr ' ' '\n' | grep -E '^(goodput|p99|errors)=' | paste -sd' '
done
