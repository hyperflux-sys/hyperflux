#!/usr/bin/env bash
# Direct HyperFlux-native memcached live smoke through Fluxion + kFlux.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
source "${REPO_ROOT}/bench/lib/common.sh"

LOG_PREFIX="[memcached-hyperflux]"
SOCKET_DIR=""
FLUXION_PID=""
VM_ID=""

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

cleanup() {
  local rc=$?
  if [[ -n "${VM_ID}" ]]; then
    "${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" destroy --vm "${VM_ID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${FLUXION_PID}" ]]; then
    sudo kill "${FLUXION_PID}" >/dev/null 2>&1 || true
    wait "${FLUXION_PID}" 2>/dev/null || true
  fi
  if [[ -n "${SOCKET_DIR}" ]]; then
    rm -rf "${SOCKET_DIR}" 2>/dev/null || true
  fi
  unload_kflux
  exit "${rc}"
}
trap cleanup EXIT

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-hyperflux/$(date -u +%Y%m%dT%H%M%SZ)}"
CONFIG="${CONFIG:-${REPO_ROOT}/configs/hyperflux/memcached-hyperflux.toml}"
DRIVER_OUT="${OUT_ROOT}/driver"
FLUXION_TELEMETRY="${OUT_ROOT}/fluxion-telemetry.jsonl"
FLUXION_LOG="${OUT_ROOT}/fluxion.log"
DRIVER_ADDR="${DRIVER_ADDR:-127.0.0.1:11211}"
PROFILE="${PROFILE:-ycsb-b}"
KEYSPACE="${KEYSPACE:-100000}"
VALUE_BYTES="${VALUE_BYTES:-256}"
CACHE_MB="${CACHE_MB:-64}"
CONNECTIONS="${CONNECTIONS:-8}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
RATE_RPS="${RATE_RPS:-1000}"
DURATION="${DURATION:-10}"
WARMUP_OPS="${WARMUP_OPS:-0}"
SEED="${SEED:-1}"

mkdir -p "${OUT_ROOT}"

note "building guest, driver, fluxion, and hf-ctl"
cargo build --manifest-path "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux/Cargo.toml" \
  -p memcached-hyperflux --release --target x86_64-unknown-none >/dev/null
cargo build --manifest-path "${REPO_ROOT}/eval/memcached/Cargo.toml" --release >/dev/null
(cd "${REPO_ROOT}/hyperflux" && cargo build --release -p fluxion -p hf-ctl) >/dev/null

ensure_kflux

SOCKET_DIR="$(mktemp -d -t hf-memcached.XXXXXX)"
FLUXION_SOCKET="${SOCKET_DIR}/fluxion.sock"
export FLUXION_SOCKET

note "starting fluxion with kflux backend"
sudo "${REPO_ROOT}/hyperflux/target/release/fluxion" \
  --socket "${FLUXION_SOCKET}" \
  --actuation-backend kflux \
  --telemetry-output "${FLUXION_TELEMETRY}" \
  >"${FLUXION_LOG}" 2>&1 &
FLUXION_PID=$!

for _ in $(seq 1 100); do
  if [[ -S "${FLUXION_SOCKET}" ]]; then
    break
  fi
  if ! kill -0 "${FLUXION_PID}" 2>/dev/null; then
    sed 's/^/[fluxion] /' "${FLUXION_LOG}" >&2 || true
    die "fluxion exited before opening socket"
  fi
  sleep 0.1
done
[[ -S "${FLUXION_SOCKET}" ]] || die "fluxion did not open ${FLUXION_SOCKET}"

note "creating and booting memcached VM from ${CONFIG}"
RUN_OUTPUT="$("${REPO_ROOT}/hyperflux/target/release/hf-ctl" --socket "${FLUXION_SOCKET}" run \
  --config "${CONFIG}" 2>&1)"
printf '%s\n' "${RUN_OUTPUT}" >"${OUT_ROOT}/hf-ctl-run.log"
VM_ID="$(printf '%s\n' "${RUN_OUTPUT}" | sed -n 's/.*VM \([0-9][0-9]*\) created.*/\1/p' | tail -n1)"
[[ "${VM_ID}" =~ ^[0-9]+$ ]] || die "could not parse VM id from hf-ctl run output; see ${OUT_ROOT}/hf-ctl-run.log"

note "running shared memcached driver against ${DRIVER_ADDR}"
"${REPO_ROOT}/eval/memcached/target/release/memcached-driver" \
  --addr "${DRIVER_ADDR}" \
  --profile "${PROFILE}" \
  --keyspace "${KEYSPACE}" \
  --value-bytes "${VALUE_BYTES}" \
  --cache-mb "${CACHE_MB}" \
  --connections "${CONNECTIONS}" \
  --pipeline-window "${PIPELINE_WINDOW}" \
  --rate-rps "${RATE_RPS}" \
  --duration "${DURATION}" \
  --warmup-ops "${WARMUP_OPS}" \
  --seed "${SEED}" \
  --backend-label hyperflux \
  --out "${DRIVER_OUT}"

note "result directory: ${OUT_ROOT}"
