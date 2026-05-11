#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SRC="$ROOT/deps/memcached"
BUILD="$ROOT/eval/memcached/build/upstream"
COPY="$BUILD/src"
PREFIX="$BUILD/install"

if [[ ! -d "$SRC" ]]; then
  echo "deps/memcached not found at $SRC" >&2
  exit 1
fi

rm -rf "$COPY" "$PREFIX"
mkdir -p "$BUILD" "$PREFIX"
mkdir -p "$COPY"
(
  cd "$SRC"
  tar --exclude .git -cf - .
) | (
  cd "$COPY"
  tar -xf -
)

(
  cd "$COPY"
  ./autogen.sh
)

mkdir -p "$BUILD/obj"
(
  cd "$BUILD/obj"
  "$COPY/configure" --prefix="$PREFIX" --disable-docs
  make -j"$(nproc)"
  make install
)

echo "$PREFIX/bin/memcached"
