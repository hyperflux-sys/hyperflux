#!/usr/bin/env bash
# Sweep open-loop TPC-H Q1 load across Firecracker and HyperFlux.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/tpch-open-loop/$(date -u +%Y%m%dT%H%M%SZ)}"
LOADS="${LOADS:-50 100 200}"
BACKENDS="${BACKENDS:-firecracker hyperflux}"
TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-${REPO_ROOT}/eval/tpch/dataset/sf-0.01}"
DURATION="${DURATION:-5}"
CONNECTIONS="${CONNECTIONS:-4}"
SEED="${SEED:-1}"

mkdir -p "${OUT_ROOT}"
SUMMARY_CSV="${OUT_ROOT}/summary.csv"
printf 'backend,rate_rps,queries,p50_ms,p95_ms,p99_ms,max_ms,out_dir\n' >"${SUMMARY_CSV}"
FC_ROOTFS_BUILT=0

append_summary() {
  local backend="$1"
  local rate="$2"
  local run_out="$3"
  python3 - "${backend}" "${rate}" "${run_out}" "${SUMMARY_CSV}" <<'PY'
import csv
import json
import sys

backend, rate, run_out, csv_path = sys.argv[1:5]
with open(f"{run_out}/driver/summary.json", "r", encoding="utf-8") as f:
    data = json.load(f)
target = data["targets"][0]
with open(csv_path, "a", encoding="utf-8", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        backend,
        rate,
        target["successful_queries"],
        f"{target['p50_ms']:.6f}",
        f"{target['p95_ms']:.6f}",
        f"{target['p99_ms']:.6f}",
        f"{target['max_ms']:.6f}",
        run_out,
    ])
PY
}

for rate in ${LOADS}; do
  for backend in ${BACKENDS}; do
    run_out="${OUT_ROOT}/${backend}/rate-${rate}"
    echo "[tpch-open-loop] backend=${backend} rate=${rate} out=${run_out}" >&2
    case "${backend}" in
      firecracker)
        fc_rebuild="${FC_REBUILD_ROOTFS:-0}"
        if [[ "${FC_ROOTFS_BUILT}" -eq 0 ]]; then
          fc_rebuild="${FC_REBUILD_ROOTFS:-1}"
        fi
        env \
          OUT_ROOT="${run_out}" \
          TPCH_DATASET_DIR="${TPCH_DATASET_DIR}" \
          RATE_RPS="${rate}" \
          DURATION="${DURATION}" \
          CONNECTIONS="${CONNECTIONS}" \
          SEED="${SEED}" \
          FC_REBUILD_ROOTFS="${fc_rebuild}" \
          "${REPO_ROOT}/bench/fc-tpch/run.sh"
        FC_ROOTFS_BUILT=1
        ;;
      hyperflux)
        env \
          OUT_ROOT="${run_out}" \
          TPCH_DATASET_DIR="${TPCH_DATASET_DIR}" \
          RATE_RPS="${rate}" \
          DURATION="${DURATION}" \
          CONNECTIONS="${CONNECTIONS}" \
          SEED="${SEED}" \
          "${REPO_ROOT}/bench/hyperflux-tpch/run.sh"
        ;;
      *)
        echo "[tpch-open-loop] ERROR: unknown backend ${backend}" >&2
        exit 1
        ;;
    esac
    append_summary "${backend}" "${rate}" "${run_out}"
  done
done

echo "[tpch-open-loop] summary: ${SUMMARY_CSV}" >&2
cat "${SUMMARY_CSV}"
