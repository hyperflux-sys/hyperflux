#!/usr/bin/env bash
# Build the pinned upstream memcached checkout into ignored local output.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
SRC="${MEMCACHED_UPSTREAM_SRC:-${ROOT}/deps/memcached}"
BUILD="${MEMCACHED_UPSTREAM_BUILD:-${ROOT}/eval/memcached/build/upstream}"
COPY="${BUILD}/src"
OBJ="${BUILD}/obj"
PREFIX="${MEMCACHED_UPSTREAM_PREFIX:-${BUILD}/install}"
BUILD_LOG="${BUILD}/build.log"
MANIFEST="${BUILD}/build-manifest.json"
LDD_OUT="${BUILD}/ldd.txt"
JOBS="${JOBS:-$(nproc)}"

die() {
  echo "[memcached][build] ERROR: $*" >&2
  exit 1
}

note() {
  echo "[memcached][build] $*" >&2
}

json_escape() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | awk 'BEGIN { sep="" } { printf "%s%s", sep, $0; sep="\\n" }'
}

run_logged() {
  note "$*"
  "$@" >>"${BUILD_LOG}" 2>&1 || {
    local rc=$?
    echo "[memcached][build] command failed: $*" >&2
    echo "[memcached][build] see ${BUILD_LOG}" >&2
    exit "${rc}"
  }
}

[[ -d "${SRC}" ]] || die "deps/memcached not found at ${SRC}"
[[ -x "${SCRIPT_DIR}/install-deps.sh" ]] || die "dependency helper is not executable: ${SCRIPT_DIR}/install-deps.sh"
"${SCRIPT_DIR}/install-deps.sh" --check >&2

rm -rf "${COPY}" "${OBJ}" "${PREFIX}"
mkdir -p "${BUILD}" "${COPY}" "${OBJ}" "${PREFIX}"
: >"${BUILD_LOG}"

note "copying upstream source from ${SRC}"
(
  cd "${SRC}"
  tar --exclude .git -cf - .
) | (
  cd "${COPY}"
  tar -xf -
)

run_logged bash -c "cd \"${COPY}\" && ./autogen.sh"
run_logged bash -c "cd \"${OBJ}\" && \"${COPY}/configure\" --prefix=\"${PREFIX}\" --disable-docs"
run_logged make -C "${OBJ}" -j"${JOBS}"
run_logged make -C "${OBJ}" install

BIN="${PREFIX}/bin/memcached"
[[ -x "${BIN}" ]] || die "expected built memcached binary at ${BIN}"

COMMIT="$(git -C "${SRC}" rev-parse HEAD 2>/dev/null || printf 'unknown')"
DESCRIBE="$(git -C "${SRC}" describe --always --dirty 2>/dev/null || printf 'unknown')"
SHA256="$(sha256sum "${BIN}" | awk '{print $1}')"
VERSION_OUTPUT="$("${BIN}" -h 2>&1 | head -n 1 || true)"
UNAME="$(uname -a)"
CONFIGURE_COMMAND="${COPY}/configure --prefix=${PREFIX} --disable-docs"
if ldd "${BIN}" >"${LDD_OUT}" 2>&1; then
  LDD_STATUS="ok"
else
  LDD_STATUS="failed"
fi
LDD_TEXT="$(cat "${LDD_OUT}" 2>/dev/null || true)"

cat >"${MANIFEST}" <<EOF
{
  "source_path": "$(json_escape "${SRC}")",
  "source_commit": "$(json_escape "${COMMIT}")",
  "source_describe": "$(json_escape "${DESCRIBE}")",
  "build_dir": "$(json_escape "${BUILD}")",
  "prefix": "$(json_escape "${PREFIX}")",
  "binary_path": "$(json_escape "${BIN}")",
  "binary_sha256": "$(json_escape "${SHA256}")",
  "configure_command": "$(json_escape "${CONFIGURE_COMMAND}")",
  "configure_flags": ["--disable-docs"],
  "jobs": ${JOBS},
  "host_uname": "$(json_escape "${UNAME}")",
  "version_output": "$(json_escape "${VERSION_OUTPUT}")",
  "ldd_status": "$(json_escape "${LDD_STATUS}")",
  "ldd_output": "$(json_escape "${LDD_TEXT}")"
}
EOF

note "built ${BIN}"
note "manifest ${MANIFEST}"
printf '%s\n' "${BIN}"
