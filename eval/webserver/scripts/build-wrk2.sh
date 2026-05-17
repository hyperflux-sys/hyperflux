#!/usr/bin/env bash
# Build or check the repo-local wrk2 load generator.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
WRK2_DIR="${REPO_ROOT}/deps/wrk2"
WRK2_BIN="${WRK2_DIR}/wrk"

die() {
  echo "[webserver][wrk2] ERROR: $*" >&2
  exit 1
}

case "${1:-}" in
  --check)
    [[ -x "${WRK2_BIN}" ]] || die "wrk2 binary missing at ${WRK2_BIN}; run $0 --build"
    ;;
  --print-path)
    [[ -x "${WRK2_BIN}" ]] || die "wrk2 binary missing at ${WRK2_BIN}; run $0 --build"
    printf '%s\n' "${WRK2_BIN}"
    ;;
  --build|"")
    command -v make >/dev/null || die "make is required"
    [[ -d "${WRK2_DIR}" ]] || die "deps/wrk2 is missing"
    make -C "${WRK2_DIR}" >/dev/null
    [[ -x "${WRK2_BIN}" ]] || die "build did not produce ${WRK2_BIN}"
    printf '%s\n' "${WRK2_BIN}"
    ;;
  *)
    die "usage: $0 [--check|--build|--print-path]"
    ;;
esac
