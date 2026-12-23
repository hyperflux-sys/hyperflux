# shellcheck shell=bash
# Sourced by the live-test scripts, which build a test as the calling user and
# then run its program as root.

# build_test_binary NAME CARGO_ARG...: build the integration test NAME and print
# the path of its program. Cargo reports the path itself, because the layout of
# its target directory changes between versions.
build_test_binary() {
  local name="$1"
  shift
  cargo test "$@" --test "${name}" --no-run --message-format=json-render-diagnostics \
    | python3 -c '
import json, sys

name = sys.argv[1]
# Read every message: Cargo fails when its output is closed early.
messages = [json.loads(line) for line in sys.stdin]
programs = [m["executable"] for m in messages
            if m["reason"] == "compiler-artifact" and m["executable"]
            and m["target"]["name"] == name]
if not programs:
    sys.exit(f"cargo built no program for the test {name}")
print(programs[0])
' "${name}"
}
