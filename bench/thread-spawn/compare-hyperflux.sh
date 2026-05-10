#!/usr/bin/env bash
# Merge a thread-spawn suite run with a HyperFlux hyperflux-uthread-spawn run.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

exec "${SCRIPT_DIR}/scripts/compare-hyperflux.py" "$@"
