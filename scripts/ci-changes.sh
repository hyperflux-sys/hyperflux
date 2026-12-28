#!/usr/bin/env bash
# Print which parts of CI the changes between two commits can affect, as lines
# for $GITHUB_OUTPUT:
#
#   lint   checks of scripts and workflows
#   test   fast tests of the scripts and the CLI
#   rust   everything that compiles Rust: lints, all tests, the build
#   kflux  the kernel module
#
# A file that no rule names counts for lint, test and rust, and if the commits
# cannot be compared, everything runs. So a missing rule costs time, not coverage.
#
# Usage: scripts/ci-changes.sh BASE HEAD
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

declare -A run=([lint]=false [test]=false [rust]=false [kflux]=false)
need() { for part in "$@"; do run[${part}]=true; done; }

if ! files="$(git -c core.quotePath=false diff --name-only --no-renames "$1" "$2" --)" ||
  [[ -z "${files}" ]]; then
  echo "no list of changed files, so everything runs" >&2
  need lint test rust kflux
fi

# The first match counts. A * also matches slashes.
while IFS= read -r file; do
  case "${file}" in
    "") ;;
    *.md | LICENSE | docs/*.svg | docs/*.png | docs/*.jpg | docs/*.gif | demo/*.jpg) ;;

    .github/workflows/ci.yml | scripts/ci-changes.sh) need lint test rust kflux ;;
    .github/*) need lint ;;
    hyperflux/kflux/*) need lint kflux ;;

    # Run by the Rust jobs or by a VM test.
    scripts/lint.sh | scripts/vm-tests.sh | scripts/build-small-crates.sh | bench/core-realloc/*)
      need lint test rust
      ;;
    bench/*.sh | bench/*.py | eval/*.sh | eval/*.py | scripts/*.sh | scripts/*.py | demo/*)
      need lint test
      ;;

    *) need lint test rust ;;
  esac
done <<<"${files}"

for part in lint test rust kflux; do echo "${part}=${run[${part}]}"; done
