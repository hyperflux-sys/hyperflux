#!/usr/bin/env bash
#
# scripts/run-colocation-gate.sh — colocation gate driver.
#
# Runs the canonical colocation scenario four times against a real
# fluxion daemon + kflux kernel module, then aggregates the four
# resulting snapshots through `colocation-evaluate --aggregate`.
#
# Usage:
#   scripts/run-colocation-gate.sh [short|full]
#
#     short — runs eval/scenarios/colocation-canonical-short.json
#             (4 × 30 s = ~3–4 min, used for smoke + acceptance)
#     full  — runs eval/scenarios/colocation-canonical.json
#             (4 × 120 s = ~10–12 min, used for the full gate)
#
# Default: short.
#
# Lifecycle:
#   1. Ensure kflux is loaded — skip insmod if `lsmod` shows it already
#   2. Ensure fluxion is running — start in background if not, record PID
#   3. Wait for the Unix socket to appear (timeout: 10 s)
#   4. Build colocation-runner + colocation-evaluate (release)
#   5. Pre-build guest ELFs via the hyperflux-vmm build.rs cascade
#   6. For each of {affinity, kflux} × {a, b}, invoke the runner with
#      `--fluxion-socket` pointing at the live daemon
#   7. Aggregate the four snapshot dirs through colocation-evaluate
#   8. Tear down — stop fluxion if WE started it, unload kflux if WE loaded it
#
# Pre-existing kflux/fluxion state is preserved on exit (the script only
# tears down what it started). All sudo calls are gated on a state probe
# so a pre-loaded kflux means zero sudo prompts.
#
# Exit code: 0 on aggregate colocation-evaluate pass, nonzero otherwise.

set -euo pipefail

# ── argument parsing ──────────────────────────────────────────────────
VARIANT="${1:-short}"
case "$VARIANT" in
  short)
    CONFIG="eval/scenarios/colocation-canonical-short.json"
    SCENARIO_NAME="colocation-canonical-short"
    ;;
  full)
    CONFIG="eval/scenarios/colocation-canonical.json"
    SCENARIO_NAME="colocation-canonical"
    ;;
  *)
    echo "[run-colocation-gate] usage: $0 [short|full]" >&2
    exit 2
    ;;
esac

# ── repo-root setup ───────────────────────────────────────────────────
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

KFLUX_KO="hyperflux/kflux/kflux.ko"
FLUXION_BIN="hyperflux/target/release/fluxion"
RUNNER_BIN="eval/scenarios/target/release/colocation-runner"
EVAL_BIN="eval/scenarios/target/release/colocation-evaluate"

# Per-gate-run socket so we never collide with a running production daemon.
SOCKET_DIR="$(mktemp -d -t fluxion-colocation-gate.XXXXXX)"
SOCKET_PATH="$SOCKET_DIR/fluxion.sock"
FLUXION_LOG="$SOCKET_DIR/fluxion.log"

# Lifecycle bookkeeping — only tear down what we started.
WE_LOADED_KFLUX=0
WE_STARTED_FLUXION=0
FLUXION_PID=0

cleanup() {
  local exit_code=$?
  if [[ "$WE_STARTED_FLUXION" == "1" && "$FLUXION_PID" -gt 0 ]]; then
    if kill -0 "$FLUXION_PID" 2>/dev/null; then
      echo "[run-colocation-gate] stopping fluxion (PID $FLUXION_PID)"
      kill -TERM "$FLUXION_PID" 2>/dev/null || true
      # Give it 3 s to drain; SIGKILL if it lingers.
      for _ in 1 2 3 4 5 6; do
        sleep 0.5
        if ! kill -0 "$FLUXION_PID" 2>/dev/null; then break; fi
      done
      kill -KILL "$FLUXION_PID" 2>/dev/null || true
    fi
  fi
  if [[ "$WE_LOADED_KFLUX" == "1" ]]; then
    if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
      echo "[run-colocation-gate] unloading kflux (we loaded it)"
      sudo -n rmmod kflux 2>/dev/null || sudo rmmod kflux || true
    fi
  fi
  rm -rf "$SOCKET_DIR" 2>/dev/null || true
  exit "$exit_code"
}
trap cleanup EXIT

# ── 1. ensure kflux is loaded ─────────────────────────────────────────
if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
  echo "[run-colocation-gate] kflux already loaded — preserving"
else
  if [[ ! -f "$KFLUX_KO" ]]; then
    echo "[run-colocation-gate] ERROR: kflux module not built at $KFLUX_KO" >&2
    echo "[run-colocation-gate]        run \`just kflux-setup\` first." >&2
    exit 3
  fi
  echo "[run-colocation-gate] loading kflux ($KFLUX_KO) — sudo required"
  if sudo -n insmod "$KFLUX_KO" 2>/dev/null || sudo insmod "$KFLUX_KO"; then
    WE_LOADED_KFLUX=1
  else
    echo "[run-colocation-gate] ERROR: failed to load kflux module" >&2
    exit 3
  fi
fi

# ── 2. build host binaries + pre-build guest ELFs ─────────────────────
echo "[run-colocation-gate] building fluxion daemon (release)..."
( cd hyperflux && cargo build --release -p fluxion ) >/dev/null

echo "[run-colocation-gate] building colocation-runner + colocation-evaluate (release)..."
cargo build --manifest-path eval/scenarios/Cargo.toml --release >/dev/null

echo "[run-colocation-gate] pre-building guest ELFs via hyperflux-vmm build.rs cascade..."
( cd hyperflux && cargo test -p hyperflux-vmm --no-run --tests ) >/dev/null

if [[ ! -x "$FLUXION_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: fluxion binary missing at $FLUXION_BIN" >&2
  exit 3
fi
if [[ ! -x "$RUNNER_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: colocation-runner missing at $RUNNER_BIN" >&2
  exit 3
fi
if [[ ! -x "$EVAL_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: colocation-evaluate missing at $EVAL_BIN" >&2
  exit 3
fi

# ── 3. ensure a fluxion daemon is reachable on $SOCKET_PATH ───────────
echo "[run-colocation-gate] starting fluxion on private socket: $SOCKET_PATH"
"$FLUXION_BIN" --socket "$SOCKET_PATH" >"$FLUXION_LOG" 2>&1 &
FLUXION_PID=$!
WE_STARTED_FLUXION=1

# Wait for the socket to appear (10 s budget).
for _ in $(seq 1 100); do
  if [[ -S "$SOCKET_PATH" ]]; then break; fi
  if ! kill -0 "$FLUXION_PID" 2>/dev/null; then
    echo "[run-colocation-gate] ERROR: fluxion exited before opening socket. Log:" >&2
    sed 's/^/[fluxion] /' "$FLUXION_LOG" >&2 || true
    exit 3
  fi
  sleep 0.1
done
if [[ ! -S "$SOCKET_PATH" ]]; then
  echo "[run-colocation-gate] ERROR: fluxion did not open $SOCKET_PATH within 10 s" >&2
  sed 's/^/[fluxion] /' "$FLUXION_LOG" >&2 || true
  exit 3
fi
echo "[run-colocation-gate] fluxion ready (PID $FLUXION_PID, socket $SOCKET_PATH)"

# ── 4. run the four canonical combinations ───────────────────────────
declare -a SNAPSHOT_DIRS=()
declare -a RUN_LABELS=()

run_one() {
  local actuation="$1" lc_pattern="$2"
  local label="${actuation}-${lc_pattern}"
  echo
  echo "[run-colocation-gate] === run ${#SNAPSHOT_DIRS[@]} of 4: actuation=$actuation lc_pattern=$lc_pattern ==="
  local before
  before=$(ls -td "results/$SCENARIO_NAME/$SCENARIO_NAME"/*/ 2>/dev/null | head -1 || true)
  TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
    "$RUNNER_BIN" \
      --config "$CONFIG" \
      --actuation "$actuation" \
      --lc-pattern "$lc_pattern" \
      --fluxion-socket "$SOCKET_PATH"
  local newest
  newest=$(ls -td "results/$SCENARIO_NAME/$SCENARIO_NAME"/*/ 2>/dev/null | head -1 || true)
  if [[ -z "$newest" || "$newest" == "$before" ]]; then
    echo "[run-colocation-gate] ERROR: no new snapshot dir produced for $label" >&2
    return 1
  fi
  # Reject INCOMPLETE-marked snapshots up-front so the aggregate
  # evaluator gets clean inputs.
  if [[ -f "${newest}raw/INCOMPLETE" ]]; then
    echo "[run-colocation-gate] ERROR: snapshot $newest is marked INCOMPLETE" >&2
    cat "${newest}raw/INCOMPLETE" >&2 || true
    return 1
  fi
  SNAPSHOT_DIRS+=("${newest%/}")
  RUN_LABELS+=("$label")
  echo "[run-colocation-gate] $label snapshot: ${newest%/}"
}

run_one affinity a
run_one affinity b
run_one kflux    a
run_one kflux    b

# ── 5. aggregate verdict ──────────────────────────────────────────────
echo
echo "[run-colocation-gate] === aggregate colocation-evaluate over ${#SNAPSHOT_DIRS[@]} snapshots ==="
for i in "${!SNAPSHOT_DIRS[@]}"; do
  echo "  [$i] ${RUN_LABELS[$i]}: ${SNAPSHOT_DIRS[$i]}"
done

# colocation-evaluate exit code drives the overall gate verdict.
if "$EVAL_BIN" --aggregate "${SNAPSHOT_DIRS[@]}"; then
  echo "[run-colocation-gate] COLOCATION GATE: PASS"
  exit 0
else
  echo "[run-colocation-gate] COLOCATION GATE: FAIL" >&2
  exit 1
fi
