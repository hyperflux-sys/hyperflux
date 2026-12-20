#!/usr/bin/env bash
# Refuse a TEST_MODE kFlux build in benchmarks.
#
# Usage: scripts/kflux-require-production.sh [--loaded] [KO]
#
#   KO        module file to check; default hyperflux/kflux/kflux.ko.
#   --loaded  also check the module currently loaded (requires sudo).
#
# `make TEST_MODE=1` (used by `just kflux-setup` and the live test recipes)
# bypasses kFlux's CAP_SYS_ADMIN checks and leaves that build in place for the
# next loader. Benchmarks must run the production module, so every benchmark
# loader calls this before inserting or reusing kFlux. A test build is detected
# by the warning string only it contains; a loaded module by whether it grants
# mmap of /dev/kflux to a root process without CAP_SYS_ADMIN, which production
# refuses. Exit 0 when production, 1 when a test build is found, 2 on misuse or
# when the check cannot run. Rebuild with: make -C hyperflux/kflux clean &&
# just build-kflux
set -euo pipefail

die() { printf '[kflux-require-production] %s\n' "$*" >&2; exit "${2:-1}"; }

check_loaded=0
if [[ "${1:-}" == --loaded ]]; then check_loaded=1; shift; fi
[[ $# -le 1 ]] || die "usage: $0 [--loaded] [KO]" 2
ko="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/hyperflux/kflux/kflux.ko}"

if [[ -e "$ko" ]]; then
  if grep -aqF 'built with KFLUX_TEST_MODE' "$ko"; then
    die "$ko is a TEST_MODE build; rebuild with: make -C hyperflux/kflux clean && just build-kflux"
  fi
elif [[ "$check_loaded" == 0 ]]; then
  die "$ko not found" 2
fi

if [[ "$check_loaded" == 1 ]] && awk '$1 == "kflux" { f = 1 } END { exit !f }' /proc/modules; then
  [[ -e /dev/kflux ]] || die "kflux is loaded but /dev/kflux is missing" 2
  command -v setpriv >/dev/null || die "setpriv (util-linux) is required to check the loaded module" 2
  # Root without CAP_SYS_ADMIN keeps DAC override, so open succeeds and only
  # kFlux's capability check decides the mmap.
  # The probe exits 0 if mmap succeeds, 10 if kFlux refuses it, else on error.
  rc=0
  sudo -n setpriv --inh-caps=-all --bounding-set=-sys_admin -- \
    python3 -c 'import mmap, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    mmap.mmap(fd, 256 * 64, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ | mmap.PROT_WRITE).close()
except PermissionError:
    sys.exit(10)' /dev/kflux || rc=$?
  case "$rc" in
    0) die "the loaded kflux module is a TEST_MODE build; unload it (just kflux-teardown) and load a production build" ;;
    10) ;;
    *) die "could not probe the loaded kflux module (exit $rc)" 2 ;;
  esac
fi
