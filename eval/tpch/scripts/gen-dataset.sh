#!/usr/bin/env bash
# gen-dataset.sh — generate TPC-H lineitem columns for Q1/Q6 guest apps.
#
# Builds dbgen if needed (one-time), then invokes the Rust harness to
# transform dbgen's pipe-delimited text into our packed columnar binary
# layout under eval/tpch/dataset/sf-<sf>/.
#
# Usage:
#   eval/tpch/scripts/gen-dataset.sh                 # SF-1 → eval/tpch/dataset/sf-1/
#   eval/tpch/scripts/gen-dataset.sh --sf 0.1        # SF-0.1 (smoke-sized)
#   eval/tpch/scripts/gen-dataset.sh --sf 1 --force  # regenerate even if output exists
#   eval/tpch/scripts/gen-dataset.sh --sf 1 --out /tmp/mydata

set -euo pipefail

# ─── arg parse ────────────────────────────────────────────────────────────
SF="1"
OUT=""
FORCE=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --sf)    SF="$2"; shift 2 ;;
        --out)   OUT="$2"; shift 2 ;;
        --force) FORCE=1; shift ;;
        -h|--help)
            sed -n '3,12p' "$0"
            exit 0
            ;;
        *)
            echo "unknown arg: $1" >&2
            exit 2
            ;;
    esac
done

# ─── paths ────────────────────────────────────────────────────────────────
REPO_ROOT="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
TPCH_KIT="$REPO_ROOT/third_party/tpch-kit/dbgen"
DBGEN_BIN="$TPCH_KIT/dbgen"
HARNESS_TOML="$REPO_ROOT/eval/tpch/Cargo.toml"
: "${OUT:=$REPO_ROOT/eval/tpch/dataset/sf-$SF}"

# ─── sanity checks ────────────────────────────────────────────────────────
if [[ ! -d "$TPCH_KIT" ]]; then
    echo "error: $TPCH_KIT not found." >&2
    echo "Get the TPC-H generator first:" >&2
    echo "  git clone https://github.com/gregrahn/tpch-kit.git third_party/tpch-kit" >&2
    exit 1
fi
if [[ ! -f "$TPCH_KIT/dists.dss" ]]; then
    echo "error: $TPCH_KIT/dists.dss not found." >&2
    echo "The tpch-kit checkout looks incomplete." >&2
    exit 1
fi

# ─── short-circuit if output already good ─────────────────────────────────
MANIFEST="$OUT/manifest.json"
if [[ -f "$MANIFEST" && "$FORCE" -ne 1 ]]; then
    echo "→ dataset already present at $OUT (manifest.json exists)."
    echo "  pass --force to regenerate."
    exit 0
fi

# ─── build dbgen if missing ───────────────────────────────────────────────
if [[ ! -x "$DBGEN_BIN" ]]; then
    echo "→ building dbgen (one-time)..."
    make -C "$TPCH_KIT" -s \
        CC=gcc \
        MACHINE=LINUX \
        DATABASE=POSTGRESQL \
        WORKLOAD=TPCH \
        dbgen
    if [[ ! -x "$DBGEN_BIN" ]]; then
        echo "error: make completed but $DBGEN_BIN is not executable." >&2
        exit 1
    fi
    echo "  ✓ dbgen built at $DBGEN_BIN"
else
    echo "→ dbgen already built at $DBGEN_BIN"
fi

# ─── run the harness ──────────────────────────────────────────────────────
mkdir -p "$OUT"
echo "→ generating SF-$SF lineitem columns into $OUT ..."
echo "  (dbgen runs in a tmpdir; DSS_CONFIG=$TPCH_KIT so dists.dss is found)"

DSS_CONFIG="$TPCH_KIT" \
    cargo run \
        --manifest-path "$HARNESS_TOML" \
        --release \
        --bin tpch-dataset-gen \
        -- \
        --mode dbgen \
        --dbgen-path "$DBGEN_BIN" \
        --sf "$SF" \
        --out "$OUT"

# ─── report ───────────────────────────────────────────────────────────────
echo
echo "→ done. contents of $OUT:"
ls -lh "$OUT"
echo
echo "to smoke-test a guest app against this dataset:"
echo "  VM runs with VmConfig.attached_dirs = [{ label: \"data\", host_path: \"$OUT\" }]"
