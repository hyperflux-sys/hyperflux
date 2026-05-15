#!/usr/bin/env bash
# Bounded TAP/qdisc/offload tuning sweep for Firecracker memcached.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-memcached-network-tuning/$(date -u +%Y%m%dT%H%M%SZ)}"
FC_TUNE_RATE="${FC_TUNE_RATE:-64000}"
FC_TUNE_DURATION="${FC_TUNE_DURATION:-10}"
FC_TUNE_KEYSPACE="${FC_TUNE_KEYSPACE:-100000}"
FC_TUNE_WARMUP_OPS="${FC_TUNE_WARMUP_OPS:-100000}"
FC_TUNE_CONNECTIONS="${FC_TUNE_CONNECTIONS:-8}"
FC_TUNE_PIPELINE="${FC_TUNE_PIPELINE:-1}"
FC_TUNE_PROFILE="${FC_TUNE_PROFILE:-ycsb-b}"

mkdir -p "${OUT_ROOT}"

case_index=0
summary_paths=()

run_case() {
  local name="$1"
  local txqueuelen="$2"
  local qdisc="$3"
  local ethtool_features="$4"
  case_index=$((case_index + 1))

  local case_dir="${OUT_ROOT}/${name}"
  local tap_name
  tap_name="fctun${case_index}$(id -u)"

  printf '[fc-memcached-tune] case=%s txqueuelen=%s qdisc=%s ethtool=%s\n' \
    "${name}" "${txqueuelen}" "${qdisc}" "${ethtool_features:-disabled}" >&2

  OUT_ROOT="${case_dir}" \
  FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-0}" \
  FC_VCPUS="${FC_VCPUS:-8}" \
  FC_CORES="${FC_CORES:-0-10}" \
  FC_VCPU_CORES="${FC_VCPU_CORES:-}" \
  FC_SERVICE_CORES="${FC_SERVICE_CORES:-}" \
  FC_MEMORY_MB="${FC_MEMORY_MB:-512}" \
  DRIVER_AFFINITY_CORES="${DRIVER_AFFINITY_CORES:-12-15}" \
  TAP_NAME="${tap_name}" \
  TAP_TUNING_PRESET=custom \
  TAP_TXQUEUELEN="${txqueuelen}" \
  TAP_QDISC="${qdisc}" \
  TAP_ETHTOOL_FEATURES="${ethtool_features}" \
  TAP_ETHTOOL_STRICT=0 \
  KEYSPACE="${FC_TUNE_KEYSPACE}" \
  WARMUP_OPS="${FC_TUNE_WARMUP_OPS}" \
  RATE_RPS="${FC_TUNE_RATE}" \
  DURATION="${FC_TUNE_DURATION}" \
  CONNECTIONS="${FC_TUNE_CONNECTIONS}" \
  PIPELINE_WINDOW="${FC_TUNE_PIPELINE}" \
  PROFILE="${FC_TUNE_PROFILE}" \
    "${SCRIPT_DIR}/run.sh"

  summary_paths+=("${case_dir}/driver/summary.json")
}

run_case default default default ""
run_case txqlen-1000 1000 default ""
run_case txqlen-5000 5000 default ""
run_case txqlen-10000 10000 default ""
run_case qdisc-fq default fq ""
run_case qdisc-fq-codel default fq_codel ""
run_case offloads-off default default "gro off gso off tso off rx off tx off"
run_case txqlen-5000-offloads-off 5000 default "gro off gso off tso off rx off tx off"

python3 - "${OUT_ROOT}/network-tuning.csv" "${summary_paths[@]}" <<'PY'
import csv
import json
import sys
from pathlib import Path

out = Path(sys.argv[1])
rows = []
for path_s in sys.argv[2:]:
    path = Path(path_s)
    case_dir = path.parents[1]
    with path.open("r", encoding="utf-8") as f:
        s = json.load(f)
    env = {}
    run_env = case_dir / "run.env"
    if run_env.exists():
        for line in run_env.read_text(encoding="utf-8").splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                env[k] = v
    rows.append(
        {
            "case": case_dir.name,
            "tap_txqueuelen": env.get("tap_txqueuelen", ""),
            "tap_qdisc": env.get("tap_qdisc", ""),
            "tap_ethtool_features": env.get("tap_ethtool_features", ""),
            "profile": s["profile"],
            "rate_rps": s["rate_rps"],
            "connections": s["connections"],
            "pipeline_window": s["pipeline_window"],
            "throughput_ops_s": round(s["throughput_ops_s"], 3),
            "p50_us": round(s["p50_ns"] / 1000.0, 3),
            "p95_us": round(s["p95_ns"] / 1000.0, 3),
            "p99_us": round(s["p99_ns"] / 1000.0, 3),
            "p999_us": round(s["p999_ns"] / 1000.0, 3),
            "wire_p99_us": round(s["wire_p99_ns"] / 1000.0, 3),
            "pipeline_wait_p99_us": round(s["pipeline_wait_p99_ns"] / 1000.0, 3),
            "errors": s["errors"],
        }
    )

fieldnames = [
    "case",
    "tap_txqueuelen",
    "tap_qdisc",
    "tap_ethtool_features",
    "profile",
    "rate_rps",
    "connections",
    "pipeline_window",
    "throughput_ops_s",
    "p50_us",
    "p95_us",
    "p99_us",
    "p999_us",
    "wire_p99_us",
    "pipeline_wait_p99_us",
    "errors",
]
with out.open("w", encoding="utf-8", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
print(out)
PY

printf '[fc-memcached-tune] result directory: %s\n' "${OUT_ROOT}"
