#!/usr/bin/env bash
#
# eval/scenarios/scripts/sweep-policy.sh — policy tunables sweep.
#
# Runs a sensitivity sweep over three OrchestratorConfig tunables using the
# colocation-canonical-short (30 s) Pattern B kFlux run.  Pattern B was
# chosen because Pattern A 30 s consistently produces ZERO real harvests
# (the 30-second window does not give the LC VM enough
# queue-pressure accumulation post-warmup-grace).  Pattern B produces ≥1 real
# harvest per run, giving a meaningful sensitivity surface.
#
# Sweep axes (27 configs total):
#   poll_interval_us          ∈ {50, 100, 200}
#   queue_delay_grant_threshold_ns  ∈ {5000, 10000, 50000}
#   needer_warmup_grace_ms    ∈ {1000, 2000, 3000}
#
# Tunable injection: the fluxion daemon reads three environment variables
# for these tunables:
#   FLUXION_POLL_US              → poll_interval_us
#   FLUXION_GRANT_THRESHOLD_NS   → queue_delay_grant_threshold_ns
#   FLUXION_WARMUP_GRACE_MS      → needer_warmup_grace_ms
# All other OrchestratorConfig fields stay at their validated defaults.
#
# Output layout:
#   results/policy-tuning/<STAMP>/
#     sweep-summary.csv          — one row per config (27 rows + header)
#     <config-hash>/             — snapshot directory for each run
#       raw/telemetry.jsonl      — merged workload_metric + harvest_event records
#       derived/colocation_result.json  — per-run colocation-gate evaluation
#
# Usage:
#   eval/scenarios/scripts/sweep-policy.sh [--skip-build]
#
#     --skip-build   Skip `cargo build --release`; use pre-built binaries.
#
# Prerequisites:
#   - /dev/kvm access (use `sg kvm -c "..."` if needed)
#   - kflux module required — evaluation sweeps fail closed instead of
#     silently falling back to affinity
#   - Packet mode requires passwordless sudo for the veth pair and repo-local DPDK
#   - TPCH_DATASET_DIR env var or default eval/tpch/dataset/sf-0.01 present
#
# Exit code: 0 if all 27 runs completed (individual run failures logged to
#            CSV; the sweep itself is best-effort).  Nonzero on hard failures.
#
# Note:
#   After the sweep completes, `OrchestratorConfig::default()` should
#   be updated with the chosen defaults.  The sweep script chooses the config
#   that maximises real_harvests subject to a donor-throughput pass and recovery p99 ≤ 1000 µs.
#   If no config achieves ≥5 real harvests (Pattern B 30s may only produce 1),
#   the config with the most real harvests is selected and noted.

set -euo pipefail

# ── argument parsing ──────────────────────────────────────────────────────────
SKIP_BUILD=0
for arg in "$@"; do
  case "$arg" in
    --skip-build) SKIP_BUILD=1 ;;
    *)
      echo "[sweep-policy] unknown argument: $arg" >&2
      echo "Usage: $0 [--skip-build]" >&2
      exit 2
      ;;
  esac
done

# ── repo-root setup ───────────────────────────────────────────────────────────
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$REPO_ROOT"

# shellcheck source=../../../bench/lib/common.sh
source "${REPO_ROOT}/bench/lib/common.sh"

FLUXION_BIN="hyperflux/target/release/fluxion"
RUNNER_BIN="eval/scenarios/target/release/colocation-runner"
DERIVE_BIN="eval/scenarios/target/release/snapshot-derive"
EVAL_BIN="eval/scenarios/target/release/colocation-evaluate"
DPDK_BUILD_SCRIPT="hyperflux/scripts/build-dpdk.sh"

SCENARIO_CONFIG="eval/scenarios/colocation-canonical-short.json"
SCENARIO_NAME="colocation-canonical-short"
ACTUATION="kflux"
LC_PATTERN="b"   # Pattern B: 30s consistently produces ≥1 real harvest
SWEEP_NET_MODE="${SWEEP_NET_MODE:-packet}"
SWEEP_PACKET_HOST_IFACE="${SWEEP_PACKET_HOST_IFACE:-hf-sweep-host}"
SWEEP_PACKET_DPDK_IFACE="${SWEEP_PACKET_DPDK_IFACE:-hf-sweep-dpdk}"
SWEEP_PACKET_HOST_CIDR="${SWEEP_PACKET_HOST_CIDR:-10.77.0.1/24}"
SWEEP_PACKET_BASE_OCTET="${SWEEP_PACKET_BASE_OCTET:-40}"

if [[ "$SWEEP_NET_MODE" != "packet" ]]; then
  echo "[sweep-policy] ERROR: SWEEP_NET_MODE must be packet; HostSocket is deprecated" >&2
  exit 2
fi

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

resolve_dpdk_pkg_config_path() {
  if [[ -n "${HF_DPDK_PKG_CONFIG_PATH:-}" ]]; then
    PKG_CONFIG_PATH="${HF_DPDK_PKG_CONFIG_PATH}" pkg-config --exists libdpdk \
      || {
        echo "[sweep-policy] ERROR: pkg-config cannot find libdpdk via HF_DPDK_PKG_CONFIG_PATH=${HF_DPDK_PKG_CONFIG_PATH}" >&2
        exit 3
      }
    printf '%s\n' "${HF_DPDK_PKG_CONFIG_PATH}"
    return
  fi
  if [[ -n "${PKG_CONFIG_PATH:-}" ]]; then
    PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk \
      || {
        echo "[sweep-policy] ERROR: pkg-config cannot find libdpdk via PKG_CONFIG_PATH=${PKG_CONFIG_PATH}" >&2
        exit 3
      }
    printf '%s\n' "${PKG_CONFIG_PATH}"
    return
  fi
  if ! "$DPDK_BUILD_SCRIPT" --check >/dev/null 2>&1; then
    echo "[sweep-policy] repo-local DPDK is missing; building it now"
    "$DPDK_BUILD_SCRIPT" --build
  fi
  "$DPDK_BUILD_SCRIPT" --print-pkg-config-path
}

setup_packet_links() {
  if [[ "$SWEEP_PACKET_HOST_CIDR" != 10.77.0.1/* ]]; then
    echo "[sweep-policy] ERROR: SWEEP_PACKET_HOST_CIDR=$SWEEP_PACKET_HOST_CIDR is unsupported; workload fixtures expect host 10.77.0.1" >&2
    exit 2
  fi
  command -v ip >/dev/null || {
    echo "[sweep-policy] ERROR: ip command is required for Packet AF_PACKET setup" >&2
    exit 3
  }
  command -v pkg-config >/dev/null || {
    echo "[sweep-policy] ERROR: pkg-config is required for Packet AF_PACKET setup" >&2
    exit 3
  }
  if [[ "${EUID}" -ne 0 ]]; then
    sudo -n ip link show >/dev/null 2>&1 || {
      echo "[sweep-policy] ERROR: passwordless sudo is required for Packet veth setup" >&2
      exit 3
    }
  fi
  run_root ip link del "$SWEEP_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  if run_root ip link show "$SWEEP_PACKET_DPDK_IFACE" >/dev/null 2>&1; then
    echo "[sweep-policy] ERROR: interface $SWEEP_PACKET_DPDK_IFACE already exists after deleting $SWEEP_PACKET_HOST_IFACE" >&2
    exit 3
  fi
  echo "[sweep-policy] creating Packet veth pair $SWEEP_PACKET_HOST_IFACE<->$SWEEP_PACKET_DPDK_IFACE"
  run_root ip link add "$SWEEP_PACKET_HOST_IFACE" type veth peer name "$SWEEP_PACKET_DPDK_IFACE"
  run_root ip addr add "$SWEEP_PACKET_HOST_CIDR" dev "$SWEEP_PACKET_HOST_IFACE"
  run_root ip link set "$SWEEP_PACKET_HOST_IFACE" mtu 1500 up
  run_root ip link set "$SWEEP_PACKET_DPDK_IFACE" mtu 1500 up
  if command -v ethtool >/dev/null; then
    run_root ethtool -K "$SWEEP_PACKET_HOST_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
    run_root ethtool -K "$SWEEP_PACKET_DPDK_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  fi
}

# Timestamp for this sweep run
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
SWEEP_DIR="results/policy-tuning/${STAMP}"
mkdir -p "$SWEEP_DIR"

CSV="${SWEEP_DIR}/sweep-summary.csv"
echo "config_hash,poll_us,grant_ns,warmup_ms,real_harvests,stranded,stall_pass,throughput_pass,recovery_p99_us,recovery_pass,attribution_pass,verdict" > "$CSV"

echo "[sweep-policy] sweep run: $STAMP"
echo "[sweep-policy] output:    $SWEEP_DIR"
echo "[sweep-policy] axes: poll_us∈{50,100,200}  grant_ns∈{5000,10000,50000}  warmup_ms∈{1000,2000,3000}"
echo "[sweep-policy] pattern: ${ACTUATION}-${LC_PATTERN}  (Pattern B, 30s, kFlux)"
echo "[sweep-policy] net mode:  ${SWEEP_NET_MODE}"

# ── 1. build ──────────────────────────────────────────────────────────────────
if [[ "$SKIP_BUILD" -eq 0 ]]; then
  echo "[sweep-policy] building fluxion (release)..."
  if [[ "$SWEEP_NET_MODE" == "packet" ]]; then
    PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
    export PKG_CONFIG_PATH
    DPDK_LIB_DIR="$(PKG_CONFIG_PATH="$PKG_CONFIG_PATH" pkg-config --variable=libdir libdpdk || true)"
    if [[ -n "$DPDK_LIB_DIR" ]]; then
      export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
    fi
    setup_packet_links
    ( cd hyperflux && cargo build --release -p fluxion --features dpdk-net )
  else
    ( cd hyperflux && sg kvm -c "cargo build --release -p fluxion" ) 2>&1 | grep -v "^$" || \
      ( cd hyperflux && cargo build --release -p fluxion )
  fi

  echo "[sweep-policy] building colocation-runner + colocation-evaluate + snapshot-derive (release)..."
  cargo build --manifest-path eval/scenarios/Cargo.toml --release 2>&1 | grep -v "^$"
elif [[ "$SWEEP_NET_MODE" == "packet" ]]; then
  PKG_CONFIG_PATH="$(resolve_dpdk_pkg_config_path)"
  export PKG_CONFIG_PATH
  DPDK_LIB_DIR="$(PKG_CONFIG_PATH="$PKG_CONFIG_PATH" pkg-config --variable=libdir libdpdk || true)"
  if [[ -n "$DPDK_LIB_DIR" ]]; then
    export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
  fi
  setup_packet_links
fi

for bin in "$FLUXION_BIN" "$RUNNER_BIN" "$DERIVE_BIN" "$EVAL_BIN"; do
  if [[ ! -x "$bin" ]]; then
    echo "[sweep-policy] ERROR: required binary not found: $bin" >&2
    echo "[sweep-policy]        run without --skip-build or build manually." >&2
    exit 3
  fi
done

# ── 2. sweep grid ─────────────────────────────────────────────────────────────

# Scratch directory for sockets and per-run fluxion logs
SOCKET_DIR="$(mktemp -d -t sweep-policy.XXXXXX)"
FLUXION_PID=0

stop_fluxion() {
  local pid="$FLUXION_PID"
  if [[ "$pid" -gt 0 ]] && kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in 1 2 3 4 5 6; do
      sleep 0.5
      if ! kill -0 "$pid" 2>/dev/null; then break; fi
    done
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  FLUXION_PID=0
}

cleanup() {
  stop_fluxion
  unload_kflux
  if [[ "$SWEEP_NET_MODE" == "packet" ]]; then
    run_root ip link del "$SWEEP_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  fi
  rm -rf "$SOCKET_DIR" 2>/dev/null || true
}
trap cleanup EXIT

if [[ "$ACTUATION" == "kflux" ]]; then
  ensure_kflux
fi

RUN_IDX=0
BEST_CONFIG_HASH=""
BEST_REAL_HARVESTS=0

for poll_us in 50 100 200; do
  for grant_ns in 5000 10000 50000; do
    for warmup_ms in 1000 2000 3000; do
      RUN_IDX=$(( RUN_IDX + 1 ))
      CONFIG_HASH="$(printf '%03d' "$RUN_IDX")-p${poll_us}-g${grant_ns}-w${warmup_ms}"
      echo ""
      echo "[sweep-policy] --- run $RUN_IDX/27: poll_us=$poll_us grant_ns=$grant_ns warmup_ms=$warmup_ms ---"

      # per-run fluxion files
      SOCKET_PATH="${SOCKET_DIR}/fluxion-${CONFIG_HASH}.sock"
      FLUXION_LOG="${SOCKET_DIR}/fluxion-${CONFIG_HASH}.log"
      FLUXION_JSONL="${SOCKET_DIR}/fluxion-${CONFIG_HASH}.jsonl"

      fluxion_cmd=(
        "$FLUXION_BIN"
        --socket "$SOCKET_PATH"
        --telemetry-output "$FLUXION_JSONL"
        --actuation-backend "$ACTUATION"
      )
      if [[ "$SWEEP_NET_MODE" == "packet" ]]; then
        fluxion_cmd+=(--dpdk-af-packet-iface "$SWEEP_PACKET_DPDK_IFACE")
      fi

      # Start fluxion with env-var tunable overrides.
      if [[ "$SWEEP_NET_MODE" == "packet" ]]; then
        FLUXION_POLL_US="$poll_us" \
        FLUXION_GRANT_THRESHOLD_NS="$grant_ns" \
        FLUXION_WARMUP_GRACE_MS="$warmup_ms" \
        run_root env \
          PKG_CONFIG_PATH="${PKG_CONFIG_PATH:-}" \
          LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
          FLUXION_POLL_US="$poll_us" \
          FLUXION_GRANT_THRESHOLD_NS="$grant_ns" \
          FLUXION_WARMUP_GRACE_MS="$warmup_ms" \
          "${fluxion_cmd[@]}" \
          >"$FLUXION_LOG" 2>&1 &
      else
        FLUXION_POLL_US="$poll_us" \
        FLUXION_GRANT_THRESHOLD_NS="$grant_ns" \
        FLUXION_WARMUP_GRACE_MS="$warmup_ms" \
        "${fluxion_cmd[@]}" \
          >"$FLUXION_LOG" 2>&1 &
      fi
      FLUXION_PID=$!

      # Wait up to 10 s for the socket
      READY=0
      for _ in $(seq 1 100); do
        if [[ -S "$SOCKET_PATH" ]]; then READY=1; break; fi
        if ! kill -0 "$FLUXION_PID" 2>/dev/null; then
          echo "[sweep-policy] WARN: fluxion exited before socket for $CONFIG_HASH" >&2
          break
        fi
        sleep 0.1
      done
      if [[ "$READY" -ne 1 ]]; then
        echo "[sweep-policy] WARN: fluxion socket never appeared for $CONFIG_HASH — skipping" >&2
        echo "${CONFIG_HASH},${poll_us},${grant_ns},${warmup_ms},ERROR,,,,,,,socket_timeout" >> "$CSV"
        stop_fluxion
        continue
      fi

      # Snapshot dir before the run
      # shellcheck disable=SC2012
      BEFORE_SNAPSHOT="$(ls -td "results/${SCENARIO_NAME}/${SCENARIO_NAME}"/*/ 2>/dev/null | head -1 || true)"

      RUNNER_RC=0
      TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
        "$RUNNER_BIN" \
          --config "$SCENARIO_CONFIG" \
          --actuation "$ACTUATION" \
          --lc-pattern "$LC_PATTERN" \
          --fluxion-socket "$SOCKET_PATH" \
          --net-mode "$SWEEP_NET_MODE" \
          --packet-net-base-octet "$SWEEP_PACKET_BASE_OCTET" \
        || RUNNER_RC=$?

      stop_fluxion

      if [[ "$RUNNER_RC" -ne 0 ]]; then
        echo "[sweep-policy] WARN: runner exited $RUNNER_RC for $CONFIG_HASH — skipping" >&2
        echo "${CONFIG_HASH},${poll_us},${grant_ns},${warmup_ms},ERROR,,,,,,,runner_rc_${RUNNER_RC}" >> "$CSV"
        continue
      fi

      # Find the newly created snapshot
      # shellcheck disable=SC2012
      SNAPSHOT="$(ls -td "results/${SCENARIO_NAME}/${SCENARIO_NAME}"/*/ 2>/dev/null | head -1 || true)"
      if [[ -z "$SNAPSHOT" || "$SNAPSHOT" == "$BEFORE_SNAPSHOT" ]]; then
        echo "[sweep-policy] WARN: no new snapshot for $CONFIG_HASH — skipping" >&2
        echo "${CONFIG_HASH},${poll_us},${grant_ns},${warmup_ms},ERROR,,,,,,,no_snapshot" >> "$CSV"
        continue
      fi
      SNAPSHOT="${SNAPSHOT%/}"

      # Merge fluxion harvest-event JSONL into snapshot telemetry
      SNAPSHOT_TELEMETRY="${SNAPSHOT}/raw/telemetry.jsonl"
      REAL_HARVESTS=0
      STRANDED=0
      if [[ -s "$FLUXION_JSONL" ]]; then
        REAL_HARVESTS=$(grep -c '"kind":"harvest_event"' "$FLUXION_JSONL" \
          | awk 'BEGIN{n=0} {n+=$1} END{print n}' || echo 0)
        # stranded wakes have donor_vm_id == 4294967295 (u32::MAX)
        STRANDED=$(grep '"kind":"harvest_event"' "$FLUXION_JSONL" \
          | grep -c '"donor_vm_id":4294967295' || echo 0)
        REAL_HARVESTS=$(( REAL_HARVESTS - STRANDED ))
        [[ $REAL_HARVESTS -lt 0 ]] && REAL_HARVESTS=0
        cat "$FLUXION_JSONL" >> "$SNAPSHOT_TELEMETRY"
      fi

      # Rename snapshot to config-hash subdir under sweep results
      CONFIG_SNAP="${SWEEP_DIR}/${CONFIG_HASH}"
      mv "$SNAPSHOT" "$CONFIG_SNAP"

      # Run snapshot-derive
      if ! "$DERIVE_BIN" "$CONFIG_SNAP" 2>/dev/null; then
        echo "[sweep-policy] WARN: snapshot-derive failed for $CONFIG_HASH" >&2
      fi

      # Run colocation-evaluate (single snapshot, not aggregate)
      STALL_PASS="N/A"
      THROUGHPUT_PASS="N/A"
      RECOVERY_P99="N/A"
      RECOVERY_PASS="N/A"
      ATTRIBUTION_PASS="N/A"
      VERDICT="unknown"

      COLOCATION_RESULT="${CONFIG_SNAP}/derived/colocation_result.json"
      if "$EVAL_BIN" "$CONFIG_SNAP" >/dev/null 2>&1; then
        VERDICT="pass"
      else
        VERDICT="fail"
      fi

      # Parse derived/colocation_result.json for gate details if present
      if [[ -f "$COLOCATION_RESULT" ]]; then
        STALL_PASS=$(python3 -c "import json,sys; d=json.load(open('$COLOCATION_RESULT')); print('1' if d.get('stall',{}).get('pass') else '0')" 2>/dev/null || echo "N/A")
        THROUGHPUT_PASS=$(python3 -c "import json,sys; d=json.load(open('$COLOCATION_RESULT')); print('1' if d.get('throughput',{}).get('pass') else '0')" 2>/dev/null || echo "N/A")
        RECOVERY_P99=$(python3 -c "import json,sys; d=json.load(open('$COLOCATION_RESULT')); print(d.get('recovery',{}).get('p99_us','N/A'))" 2>/dev/null || echo "N/A")
        RECOVERY_PASS=$(python3 -c "import json,sys; d=json.load(open('$COLOCATION_RESULT')); print('1' if d.get('recovery',{}).get('pass') else '0')" 2>/dev/null || echo "N/A")
        ATTRIBUTION_PASS=$(python3 -c "import json,sys; d=json.load(open('$COLOCATION_RESULT')); print('1' if d.get('attribution',{}).get('pass') else '0')" 2>/dev/null || echo "N/A")
      fi

      echo "[sweep-policy] $CONFIG_HASH: real_harvests=$REAL_HARVESTS stranded=$STRANDED verdict=$VERDICT recovery_p99=$RECOVERY_P99"
      echo "${CONFIG_HASH},${poll_us},${grant_ns},${warmup_ms},${REAL_HARVESTS},${STRANDED},${STALL_PASS},${THROUGHPUT_PASS},${RECOVERY_P99},${RECOVERY_PASS},${ATTRIBUTION_PASS},${VERDICT}" >> "$CSV"

      # Track best config: maximise real_harvests s.t. donor-throughput pass + recovery p99 ≤ 1000 µs
      if [[ "$THROUGHPUT_PASS" == "1" ]] && [[ "$REAL_HARVESTS" -gt "$BEST_REAL_HARVESTS" ]]; then
        # Only update best if recovery p99 is within target (or unknown)
        RECOVERY_OK=1
        if [[ "$RECOVERY_P99" != "N/A" ]] && python3 -c "import sys; sys.exit(0 if float('$RECOVERY_P99') <= 1000.0 else 1)" 2>/dev/null; then
          RECOVERY_OK=1
        elif [[ "$RECOVERY_P99" != "N/A" ]]; then
          RECOVERY_OK=0
        fi
        if [[ "$RECOVERY_OK" -eq 1 ]]; then
          BEST_REAL_HARVESTS="$REAL_HARVESTS"
          BEST_CONFIG_HASH="$CONFIG_HASH"
        fi
      fi

    done
  done
done

# ── 3. summary ────────────────────────────────────────────────────────────────
echo ""
echo "[sweep-policy] ============================================================"
echo "[sweep-policy] sweep complete: $RUN_IDX runs, results in $SWEEP_DIR"
echo "[sweep-policy] sweep-summary.csv: $CSV"
if [[ -n "$BEST_CONFIG_HASH" ]]; then
  echo "[sweep-policy] RECOMMENDED config: $BEST_CONFIG_HASH (real_harvests=$BEST_REAL_HARVESTS)"
else
  echo "[sweep-policy] NOTE: no config achieved a donor-throughput pass with real_harvests > 0."
  echo "[sweep-policy]   Pattern B 30s may only produce 1 harvest per run; this is a"
  echo "[sweep-policy]   sensitivity surface, not a tuning proof."
fi
echo "[sweep-policy] ============================================================"
