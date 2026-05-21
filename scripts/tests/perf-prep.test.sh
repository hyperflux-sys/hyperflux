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

printf '\n%d passed, %d failed\n' "$PASSES" "$FAILS"
[[ "$FAILS" -eq 0 ]]
