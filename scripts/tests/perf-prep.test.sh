#!/usr/bin/env bash
# Dependency-free unit/dry-run tests for scripts/perf-prep.sh (no bats).
set -uo pipefail

TEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${TEST_DIR}/../perf-prep.sh"

PASSES=0
FAILS=0

assert_eq() { # desc expected actual
  if [[ "$2" == "$3" ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  expected: %q\n  actual:   %q\n' "$1" "$2" "$3"; fi
}
assert_contains() { # desc haystack needle
  if [[ "$2" == *"$3"* ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  needle: %q\n  not in: %q\n' "$1" "$3" "$2"; fi
}

# Sourcing must NOT run main (guard) and must define functions.
# shellcheck source=/dev/null
source "$SCRIPT"

assert_eq "usage is a function" "function" "$(type -t usage)"
assert_contains "usage mentions prepare" "$(usage 2>&1)" "prepare"
assert_contains "usage mentions restore" "$(usage 2>&1)" "restore"

# --- cpulist parsing + hex mask ---
assert_eq "parse_cpulist range+single" "0 1 2 3 8" "$(parse_cpulist '0-3,8')"
assert_eq "parse_cpulist single"       "0"         "$(parse_cpulist '0')"
assert_eq "hexmask node0" "0000ffff,0000ffff" "$(cpulist_to_hexmask '0-15,32-47')"
assert_eq "hexmask node1" "ffff0000,ffff0000" "$(cpulist_to_hexmask '16-31,48-63')"
assert_eq "hexmask cpu0"  "00000001"          "$(cpulist_to_hexmask '0')"

printf '\n%d passed, %d failed\n' "$PASSES" "$FAILS"
[[ "$FAILS" -eq 0 ]]
