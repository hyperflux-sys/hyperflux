#!/usr/bin/env bash
# Compatibility wrapper for the canonical thread-spawn suite.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "${SCRIPT_DIR}/../thread-spawn/run.sh" --environment host --runtime pthread "$@"
