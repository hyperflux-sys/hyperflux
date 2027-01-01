#!/usr/bin/env bash
# Check formatting and lints the way CI does. Needs the pinned Rust toolchain,
# and uv or pipx, which fetch the versions of the other tools named here.
#
# Usage: scripts/lint.sh [rust|scripts]     (default: both)
set -euo pipefail

SHELLCHECK=shellcheck-py==0.12.0.1
RUFF=ruff==0.17.8
ZIZMOR=zizmor==1.33.1
JUST=rust-just==1.35.0 # the oldest one there; the README asks for 1.31

cd "$(dirname "${BASH_SOURCE[0]}")/.."

run_tool() { # PACKAGE==VERSION COMMAND ARGS...
  local package="$1"
  shift
  if command -v uvx >/dev/null; then
    uvx --quiet --from "${package}" "$@"
  else
    pipx run --spec "${package}" "$@"
  fi
}

lint_rust() {
  # Cargo reads .cargo/config.toml from the folder it runs in.
  (cd hyperflux && cargo fmt --all --check &&
    cargo clippy --workspace --all-targets --features fluxion/testing -- -D warnings)
  (cd hyperflux/hyperflux-fluxos && cargo fmt --check &&
    cargo clippy --target x86_64-unknown-none -- -D warnings &&
    cargo clippy --target x86_64-unknown-none --features std,avx2 -- -D warnings)
  (cd hyperflux/hyperflux-guest-apps && cargo fmt --all --check &&
    cargo clippy --release --bins --examples -- -D warnings)
  # Clippy for FluxOS's own target would first need its standard library.
  (cd hyperflux/fluxos-std/guests && cargo fmt --check)
  (cd hyperflux/fluxos-std/c-library && cargo fmt --check)
  (cd bench/file-read/guest && cargo fmt --check)
  (cd hyperflux/apps/agent-tools &&
    cargo clippy --locked --target x86_64-unknown-linux-gnu --all-targets -- -D warnings)
  (cd toolings && cargo fmt --all --check &&
    cargo clippy --locked --all-targets -- -D warnings)
  # Files to be added to Rust's own sources, not a crate that cargo fmt can find.
  local file
  while IFS= read -r file; do
    # With --check, rustfmt reports differences in its input but does not fail.
    rustfmt --edition 2024 <"${file}" | diff -u --label "${file}" "${file}" - || return 1
  done < <(git ls-files 'hyperflux/fluxos-std/library/*.rs')
  local manifest
  while IFS= read -r manifest; do
    cargo fmt --all --manifest-path "${manifest}" --check
  done < <(git ls-files 'eval/*/Cargo.toml' 'eval/common/tsc-sync/Cargo.toml' 'hyperflux/apps/*/Cargo.toml' |
    grep -E '^(eval/[^/]+|eval/common/tsc-sync|hyperflux/apps/[^/]+)/Cargo\.toml$')
}

lint_scripts() {
  git ls-files -z '*.sh' ':!deps' | xargs -0 -n1 bash -n
  local files=()
  mapfile -d '' files < <(git ls-files -z '*.sh' ':!deps')
  run_tool "${SHELLCHECK}" shellcheck --external-sources --severity=warning "${files[@]}"
  run_tool "${RUFF}" ruff check --exclude deps --select E9,F .
  run_tool "${ZIZMOR}" zizmor --offline .github/workflows
  run_tool "${JUST}" just --list --list-submodules >/dev/null
}

case "${1:-all}" in
  rust) lint_rust ;;
  scripts) lint_scripts ;;
  all) lint_scripts && lint_rust ;;
  *)
    echo "usage: $0 [rust|scripts]" >&2
    exit 2
    ;;
esac
