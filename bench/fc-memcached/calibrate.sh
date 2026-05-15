#!/usr/bin/env bash
# Sweep Firecracker memcached load/concurrency points and collect summaries.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/fc-memcached-calibration/$(date -u +%Y%m%dT%H%M%SZ)}"
FC_CAL_DURATION="${FC_CAL_DURATION:-10}"
FC_CAL_KEYSPACE="${FC_CAL_KEYSPACE:-100000}"
FC_CAL_WARMUP_OPS="${FC_CAL_WARMUP_OPS:-100000}"
FC_CAL_RATES="${FC_CAL_RATES:-64000,100000}"
FC_CAL_PIPELINES="${FC_CAL_PIPELINES:-1,4,8,16}"
FC_CAL_CONNECTIONS="${FC_CAL_CONNECTIONS:-8}"
FC_CAL_INCLUDE_NOOP="${FC_CAL_INCLUDE_NOOP:-1}"

mkdir -p "${OUT_ROOT}"

case_index=0
summary_paths=()

run_case() {
  local name="$1"
  local profile="$2"
  local rate="$3"
  local connections="$4"
  local pipeline="$5"
  local warmup_ops="$6"
  case_index=$((case_index + 1))

  local case_dir="${OUT_ROOT}/${name}"
  local tap_name
  tap_name="fccal${case_index}$(id -u)"
  printf '[fc-memcached-calibrate] case=%s profile=%s rate=%s connections=%s pipeline=%s\n' \
    "${name}" "${profile}" "${rate}" "${connections}" "${pipeline}" >&2

  OUT_ROOT="${case_dir}" \
  FC_REBUILD_ROOTFS="${FC_REBUILD_ROOTFS:-0}" \
  FC_VCPUS="${FC_VCPUS:-8}" \
  FC_CORES="${FC_CORES:-0-10}" \
  FC_VCPU_CORES="${FC_VCPU_CORES:-}" \
  FC_SERVICE_CORES="${FC_SERVICE_CORES:-}" \
  FC_MEMORY_MB="${FC_MEMORY_MB:-512}" \
  DRIVER_AFFINITY_CORES="${DRIVER_AFFINITY_CORES:-12-15}" \
  TAP_NAME="${tap_name}" \
  KEYSPACE="${FC_CAL_KEYSPACE}" \
  WARMUP_OPS="${warmup_ops}" \
  RATE_RPS="${rate}" \
  DURATION="${FC_CAL_DURATION}" \
  CONNECTIONS="${connections}" \
  PIPELINE_WINDOW="${pipeline}" \
  PROFILE="${profile}" \
    "${SCRIPT_DIR}/run.sh"

  summary_paths+=("${case_dir}/driver/summary.json")
}

IFS=',' read -ra rates <<<"${FC_CAL_RATES}"
IFS=',' read -ra pipelines <<<"${FC_CAL_PIPELINES}"

for rate in "${rates[@]}"; do
  rate="${rate//[[:space:]]/}"
  [[ -n "${rate}" ]] || continue
  if [[ "${FC_CAL_INCLUDE_NOOP}" == "1" ]]; then
    run_case "noop-${rate}-c${FC_CAL_CONNECTIONS}-p1" \
      noop "${rate}" "${FC_CAL_CONNECTIONS}" 1 0
  fi
  for pipeline in "${pipelines[@]}"; do
    pipeline="${pipeline//[[:space:]]/}"
    [[ -n "${pipeline}" ]] || continue
    run_case "ycsbb-${rate}-c${FC_CAL_CONNECTIONS}-p${pipeline}" \
      ycsb-b "${rate}" "${FC_CAL_CONNECTIONS}" "${pipeline}" "${FC_CAL_WARMUP_OPS}"
  done
done

python3 - "${OUT_ROOT}/calibration.csv" "${summary_paths[@]}" <<'PY'
import csv
import json
import sys
from pathlib import Path

out = Path(sys.argv[1])
rows = []
for path_s in sys.argv[2:]:
    path = Path(path_s)
    with path.open("r", encoding="utf-8") as f:
        s = json.load(f)
    rows.append(
        {
            "case": path.parents[1].name,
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

printf '[fc-memcached-calibrate] result directory: %s\n' "${OUT_ROOT}"
