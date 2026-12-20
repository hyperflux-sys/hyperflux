#!/usr/bin/env bash
# Reproduce the HyperFlux 2x2 colocation experiment.
#
# Defaults for the controlled kFlux run:
#   - 2 LC apps: memcached + webserver
#   - 2 BE apps: TPC-H SF-0.1 + x264
#   - staggered LC bursts with measured cooldown probes
#   - 16 VM-core budget via COLOCATION_BOUNDED_CORES=18

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  eval/colocation-2x2/run.sh

Runs two latency-critical VMs (memcached, webserver) and two best-effort VMs
(TPC-H, x264) together for 150 seconds. Set options in the environment:

  COLOCATION_RUN_MATRIX      Actuation and pattern to run [default: kflux:a]
  COLOCATION_BOUNDED_CORES   Cores for services and VMs [default: 19]
  COLOCATION_SNAPSHOT_ROOT   Result root [default: eval/colocation-2x2/results]
  TPCH_DATASET_DIR           TPC-H SF-0.1 data [default: eval/tpch/dataset/sf-0.1]
EOF
}

case "${1:-}" in
  "") ;;
  -h|--help) usage; exit 0 ;;
  *) echo "[colocation-2x2] ERROR: unknown argument '$1'" >&2; usage >&2; exit 2 ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CONFIG="${COLOCATION_2X2_CONFIG:-$SCRIPT_DIR/scenario-full.json}"
SCENARIO_NAME="colocation-2x2-full"
SNAPSHOT_ROOT="${COLOCATION_SNAPSHOT_ROOT:-$REPO_ROOT/eval/colocation-2x2/results}"
SUMMARY_ROOT="${COLOCATION_SUMMARY_ROOT:-$SNAPSHOT_ROOT/summary}"
TPCH_SF01_DIR="${TPCH_DATASET_DIR:-$REPO_ROOT/eval/tpch/dataset/sf-0.1}"

cd "$REPO_ROOT"

if [[ ! -f "$TPCH_SF01_DIR/manifest.json" ]]; then
  echo "[colocation-2x2] TPC-H SF-0.1 dataset missing at $TPCH_SF01_DIR; generating it"
  eval/tpch/scripts/gen-dataset.sh --sf 0.1 --out "$TPCH_SF01_DIR"
fi

before="$(find_latest_snapshot() {
  local root="$1" name="$2"
  find "$root/$name" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sort | tail -n 1
}; find_latest_snapshot "$SNAPSHOT_ROOT" "$SCENARIO_NAME" || true)"

export COLOCATION_SCENARIO_CONFIG="$CONFIG"
export COLOCATION_SCENARIO_NAME="$SCENARIO_NAME"
export COLOCATION_RUN_MATRIX="${COLOCATION_RUN_MATRIX:-kflux:a}"
export COLOCATION_CORE_POLICY="${COLOCATION_CORE_POLICY:-bounded}"
export COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-18}"
export COLOCATION_SNAPSHOT_ROOT="$SNAPSHOT_ROOT"
export COLOCATION_SUMMARY_ROOT="$SUMMARY_ROOT"
export COLOCATION_SKIP_EVALUATE="${COLOCATION_SKIP_EVALUATE:-1}"
export COLOCATION_TPCH_Q1_BIN="${COLOCATION_TPCH_Q1_BIN:-tpch_q1_continuous_query}"
export TPCH_DATASET_DIR="$TPCH_SF01_DIR"
export COLOCATION_TIMEOUT_SECONDS="${COLOCATION_TIMEOUT_SECONDS:-900}"

echo "[colocation-2x2] config=$CONFIG"
echo "[colocation-2x2] snapshot_root=$SNAPSHOT_ROOT"
echo "[colocation-2x2] run_matrix=$COLOCATION_RUN_MATRIX"
echo "[colocation-2x2] bounded_cores=$COLOCATION_BOUNDED_CORES"
echo "[colocation-2x2] tpch_dataset=$TPCH_DATASET_DIR"

scripts/run-colocation-scenario.sh

after="$(find "$SNAPSHOT_ROOT/$SCENARIO_NAME" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sort | tail -n 1 || true)"
if [[ -z "$after" || "$after" == "$before" ]]; then
  echo "[colocation-2x2] ERROR: no new snapshot found under $SNAPSHOT_ROOT/$SCENARIO_NAME" >&2
  exit 1
fi

python3 "$SCRIPT_DIR/derive_timeseries.py" "$after"
echo "[colocation-2x2] snapshot=$after"
echo "[colocation-2x2] derived=$after/derived/colocation-2x2"
