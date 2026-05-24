#!/usr/bin/env bash
# Reproducible Firecracker validation for guest-side memcached timing extras.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[fc-memcached-timing-validate]"

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-memcached-server-timing/${STAMP}}"
RATE_RPS="${RATE_RPS:-500}"
DURATION="${DURATION:-3}"
CONNECTIONS="${CONNECTIONS:-2}"
PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
KEYSPACE="${KEYSPACE:-1024}"
VALUE_BYTES="${VALUE_BYTES:-64}"
CACHE_MB="${CACHE_MB:-64}"
WARMUP_OPS="${WARMUP_OPS:-128}"
FC_VCPUS="${FC_VCPUS:-2}"
THREADS="${THREADS:-${FC_VCPUS}}"
MAX_CONNECTIONS="${MAX_CONNECTIONS:-256}"
SERVER_TIMING="${SERVER_TIMING:-1}"
SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE:-${FC_MEMCACHED_SERVER_TIMING_RX_SOURCE:-kernel}}"
SERVER_TIMING_TSC_KHZ="${SERVER_TIMING_TSC_KHZ:-1000000}"
VALIDATE_SERVER_KINDS="${VALIDATE_SERVER_KINDS:-memcached}"
VALIDATE_TWO_VM="${VALIDATE_TWO_VM:-0}"

mkdir -p "${OUT_ROOT}"

validate_summary() {
  local run_dir="$1"
  local kind="$2"
  python3 - "${run_dir}" "${kind}" <<'PY'
import csv
import json
import pathlib
import sys

run_dir = pathlib.Path(sys.argv[1])
kind = sys.argv[2]
summary_path = run_dir / "driver" / "summary.json"
latency_path = run_dir / "driver" / "raw" / "latency.csv"
summary = json.loads(summary_path.read_text())

total_ops = int(summary.get("total_ops", 0))
errors = int(summary.get("errors", -1))
timing_samples = int(summary.get("server_timing_samples", 0))
rx_samples = int(summary.get("server_rx_ready_timing_samples", 0))
rx_p99_ns = int(summary.get("server_rx_ready_to_reply_start_p99_ns", 0))
recv_p99_ns = int(summary.get("server_recv_to_reply_start_p99_ns", 0))

problems = []
if total_ops <= 0:
    problems.append("total_ops is zero")
if errors != 0:
    problems.append(f"errors={errors}")
if timing_samples != total_ops:
    problems.append(f"server_timing_samples={timing_samples} total_ops={total_ops}")
if rx_samples != total_ops:
    problems.append(f"server_rx_ready_timing_samples={rx_samples} total_ops={total_ops}")
if rx_p99_ns <= 0:
    problems.append("server_rx_ready_to_reply_start_p99_ns is zero")
if recv_p99_ns <= 0:
    problems.append("server_recv_to_reply_start_p99_ns is zero")

nonzero_rx_rows = 0
with latency_path.open(newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
        if int(row["server_rx_ready_tsc"]) > 0:
            nonzero_rx_rows += 1

if nonzero_rx_rows != total_ops:
    problems.append(f"raw latency nonzero rx_ready rows={nonzero_rx_rows} total_ops={total_ops}")

if problems:
    print(f"{kind}: validation failed for {run_dir}: " + "; ".join(problems), file=sys.stderr)
    sys.exit(1)

print(
    f"{kind}: ops={total_ops} throughput={summary['throughput_ops_s']:.2f}ops/s "
    f"rtt_p99_us={summary['p99_ns'] / 1000:.3f} "
    f"rx_ready_to_reply_p99_us={rx_p99_ns / 1000:.3f} "
    f"recv_to_reply_p99_us={recv_p99_ns / 1000:.3f}"
)
PY
}

note "output root: ${OUT_ROOT}"
for kind in ${VALIDATE_SERVER_KINDS}; do
  case "${kind}" in
    memcached) ;;
    *) die "unsupported VALIDATE_SERVER_KINDS entry '${kind}'" ;;
  esac

  run_dir="${OUT_ROOT}/${kind}"
  note "running Firecracker ${kind} timing validation"
  OUT_ROOT="${run_dir}" \
  SERVER_TIMING="${SERVER_TIMING}" \
  SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE}" \
  SERVER_TIMING_TSC_KHZ="${SERVER_TIMING_TSC_KHZ}" \
  FC_VCPUS="${FC_VCPUS}" \
  THREADS="${THREADS}" \
  MAX_CONNECTIONS="${MAX_CONNECTIONS}" \
  RATE_RPS="${RATE_RPS}" \
  DURATION="${DURATION}" \
  CONNECTIONS="${CONNECTIONS}" \
  PIPELINE_WINDOW="${PIPELINE_WINDOW}" \
  KEYSPACE="${KEYSPACE}" \
  VALUE_BYTES="${VALUE_BYTES}" \
  CACHE_MB="${CACHE_MB}" \
  WARMUP_OPS="${WARMUP_OPS}" \
  "${SCRIPT_DIR}/run.sh"

  validate_summary "${run_dir}" "${kind}"
done

if [[ "${VALIDATE_TWO_VM}" == "1" ]]; then
  run_dir="${OUT_ROOT}/two-vm"
  note "running two-VM Firecracker memcached timing validation"
  OUT_ROOT="${run_dir}" \
  SERVER_TIMING="${SERVER_TIMING}" \
  SERVER_TIMING_RX_SOURCE="${SERVER_TIMING_RX_SOURCE}" \
  SERVER_TIMING_TSC_KHZ="${SERVER_TIMING_TSC_KHZ}" \
  SERVER_FC_VCPUS="${SERVER_FC_VCPUS:-${FC_VCPUS}}" \
  LOADGEN_FC_VCPUS="${LOADGEN_FC_VCPUS:-2}" \
  SERVER_THREADS="${SERVER_THREADS:-${FC_VCPUS}}" \
  MAX_CONNECTIONS="${MAX_CONNECTIONS}" \
  RATE_RPS="${RATE_RPS}" \
  DURATION="${DURATION}" \
  CONNECTIONS="${CONNECTIONS}" \
  PIPELINE_WINDOW="${PIPELINE_WINDOW}" \
  KEYSPACE="${KEYSPACE}" \
  VALUE_BYTES="${VALUE_BYTES}" \
  CACHE_MB="${CACHE_MB}" \
  WARMUP_OPS="${WARMUP_OPS}" \
  "${SCRIPT_DIR}/run-two-vm.sh"

  validate_summary "${run_dir}" "two-vm"
fi

note "validation complete: ${OUT_ROOT}"
