#!/usr/bin/env bash
#
# scripts/run-colocation-gate.sh — colocation gate driver.
#
# Runs the canonical colocation scenario four times against a real
# fluxion daemon + kflux kernel module, then aggregates the four
# resulting snapshots through `colocation-evaluate --aggregate`.
#
# The default workload network mode is Packet over DPDK AF_PACKET so the
# benchmarked LC/TPC-H guest apps use the same guest-owned TCP/IP path as the
# Packet networking harness. Set COLOCATION_NET_MODE=host-socket to run the legacy
# host socket proxy for explicit compatibility comparisons.
#
# Usage:
#   scripts/run-colocation-gate.sh [short|short-query|large-phase-query|full]
#
#     short — runs eval/scenarios/colocation-canonical-short.json
#             (4 × 30 s = ~3–4 min, used for smoke + acceptance)
#     short-query — runs eval/scenarios/colocation-canonical-short-query.json
#             (same duration, but BE uses tpch_q1_continuous_query)
#     large-phase-query — runs eval/scenarios/colocation-canonical-short-query_large_phase.json
#             (same BE, with a warmup before the measured phases)
#     full  — runs eval/scenarios/colocation-canonical.json
#             (4 × 120 s = ~10–12 min, used for the full gate)
#
# Optional:
#   COLOCATION_RUN_FILTER=kflux:a scripts/run-colocation-gate.sh large-phase-query
#             runs only one matrix cell. Accepted separator is ":" or "-".
#
#   COLOCATION_NET_MODE=host-socket scripts/run-colocation-gate.sh large-phase-query
#             runs the legacy HostSocket backend instead of Packet.
#
# Default: short.
#
# Lifecycle:
#   1. Ensure kflux is loaded — skip insmod if `lsmod` shows it already
#   2. Build fluxion + hf-ctl + colocation-runner + colocation-evaluate (release)
#   3. Pre-build guest ELFs via the hyperflux-vmm build.rs cascade
#   4. For each of {affinity, kflux} × {a, b}:
#        a. Start fluxion with `--telemetry-output <per-run-jsonl>` so
#           the daemon's dataplane appends harvest_event records to a
#           dedicated per-run file
#        b. Wait for the socket, query Fluxion's calibrated TSC frequency
#           through `hf-ctl tsc-freq`, then invoke the runner with
#           `--fluxion-socket` pointing at the live daemon — the runner
#           emits workload_metric records into its own snapshot's
#           `raw/telemetry.jsonl`
#        c. Stop fluxion and wait for it to drain
#        d. Append fluxion's per-run jsonl into the runner's snapshot's
#           `raw/telemetry.jsonl` so the snapshot contains BOTH record
#           kinds (workload_metric + harvest_event). The merge happens
#           AFTER the runner's finalize step, so telemetry_summary.txt
#           may under-count harvest events — but the colocation evaluator
#           reads telemetry.jsonl directly, so the gate verdict sees
#           every record.
#   5. Aggregate the four snapshot dirs through colocation-evaluate
#   6. Tear down — unload kflux if WE loaded it
#
# Pre-existing kflux/fluxion state is preserved on exit (the script only
# tears down what it started). A pre-loaded kflux needs no sudo when
# /dev/kflux is already accessible; otherwise the script applies the same
# device-node group/mode setup used by the live kFlux test harness and then
# verifies that unprivileged mmap works before any kflux-labeled run starts.
#
# Exit code: 0 on aggregate colocation-evaluate pass, nonzero otherwise.

set -euo pipefail

# ── argument parsing ──────────────────────────────────────────────────
VARIANT="${1:-short}"
case "$VARIANT" in
  short)
    CONFIG="eval/scenarios/colocation-canonical-short.json"
    SCENARIO_NAME="colocation-canonical-short"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    DEFAULT_FLUXION_ALLOWED_CORES="0-13"
    ;;
  short-query)
    CONFIG="eval/scenarios/colocation-canonical-short-query.json"
    SCENARIO_NAME="colocation-canonical-short-query"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous_query"
    DEFAULT_FLUXION_ALLOWED_CORES="0-13"
    ;;
  large-phase-query)
    CONFIG="eval/scenarios/colocation-canonical-short-query_large_phase.json"
    SCENARIO_NAME="colocation-canonical-short-query"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous_query"
    DEFAULT_FLUXION_ALLOWED_CORES="0-13"
    ;;
  full)
    CONFIG="eval/scenarios/colocation-canonical.json"
    SCENARIO_NAME="colocation-canonical"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    DEFAULT_FLUXION_ALLOWED_CORES="0-13"
    ;;
  *)
    echo "[run-colocation-gate] usage: $0 [short|short-query|large-phase-query|full]" >&2
    exit 2
    ;;
esac

# ── repo-root setup ───────────────────────────────────────────────────
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

DPDK_BUILD_SCRIPT="hyperflux/scripts/build-dpdk.sh"
KFLUX_KO="hyperflux/kflux/kflux.ko"
KFLUX_DEVICE="/dev/kflux"
FLUXION_BIN="hyperflux/target/release/fluxion"
HF_CTL_BIN="hyperflux/target/release/hf-ctl"
RUNNER_BIN="eval/scenarios/target/release/colocation-runner"
EVAL_BIN="eval/scenarios/target/release/colocation-evaluate"
DERIVE_BIN="eval/scenarios/target/release/snapshot-derive"

# Per-gate-run scratch dir holds the socket + per-run fluxion logs +
# per-run fluxion telemetry jsonl files. We never collide with a running
# production daemon because we mint a fresh socket path here.
SOCKET_DIR="$(mktemp -d -t fluxion-colocation-gate.XXXXXX)"

# This is a contention gate: Fluxion must manage a bounded core pool so LC
# pressure has to harvest BE/ADV surplus instead of draining an oversized
# host-wide free pool. The default pool leaves 11 VM cores after Fluxion's
# three control/dataplane/network reservations. Startup admission is now
# scheduler-owned, so the query-barrier variant uses the same bounded pool
# instead of needing extra boot cores. Operators can override this for
# nonstandard hosts.
FLUXION_ALLOWED_CORES="${FLUXION_COLOCATION_ALLOWED_CORES:-$DEFAULT_FLUXION_ALLOWED_CORES}"

COLOCATION_NET_MODE="${COLOCATION_NET_MODE:-packet}"
case "$COLOCATION_NET_MODE" in
  packet|host-socket|host_socket) ;;
  *)
    echo "[run-colocation-gate] ERROR: COLOCATION_NET_MODE must be 'packet' or 'host-socket', got '$COLOCATION_NET_MODE'" >&2
    exit 2
    ;;
esac
if [[ "$COLOCATION_NET_MODE" == "host_socket" ]]; then
  COLOCATION_NET_MODE="host-socket"
fi

COLOCATION_PACKET_HOST_IFACE="${COLOCATION_PACKET_HOST_IFACE:-hf-coloc-host}"
COLOCATION_PACKET_DPDK_IFACE="${COLOCATION_PACKET_DPDK_IFACE:-hf-coloc-dpdk}"
COLOCATION_PACKET_HOST_CIDR="${COLOCATION_PACKET_HOST_CIDR:-10.77.0.1/24}"
COLOCATION_PACKET_BASE_OCTET="${COLOCATION_PACKET_BASE_OCTET:-40}"

PKG_CONFIG_PATH_FOR_DPDK=""
DPDK_LIB_DIR=""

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
        echo "[run-colocation-gate] ERROR: pkg-config cannot find libdpdk via HF_DPDK_PKG_CONFIG_PATH=${HF_DPDK_PKG_CONFIG_PATH}" >&2
        exit 3
      }
    printf '%s\n' "${HF_DPDK_PKG_CONFIG_PATH}"
    return
  fi

  if [[ -n "${PKG_CONFIG_PATH:-}" ]]; then
    PKG_CONFIG_PATH="${PKG_CONFIG_PATH}" pkg-config --exists libdpdk \
      || {
        echo "[run-colocation-gate] ERROR: pkg-config cannot find libdpdk via PKG_CONFIG_PATH=${PKG_CONFIG_PATH}" >&2
        exit 3
      }
    printf '%s\n' "${PKG_CONFIG_PATH}"
    return
  fi

  if ! "$DPDK_BUILD_SCRIPT" --check >/dev/null 2>&1; then
    echo "[run-colocation-gate] repo-local DPDK is missing; building it now"
    "$DPDK_BUILD_SCRIPT" --build
  fi
  "$DPDK_BUILD_SCRIPT" --print-pkg-config-path
}

setup_packet_links() {
  if [[ "$COLOCATION_PACKET_HOST_CIDR" != 10.77.0.1/* ]]; then
    echo "[run-colocation-gate] ERROR: COLOCATION_PACKET_HOST_CIDR=${COLOCATION_PACKET_HOST_CIDR} is unsupported; workload fixtures expect host 10.77.0.1" >&2
    exit 2
  fi

  if ! command -v ip >/dev/null; then
    echo "[run-colocation-gate] ERROR: ip command is required for Packet AF_PACKET setup" >&2
    exit 3
  fi
  if ! command -v pkg-config >/dev/null; then
    echo "[run-colocation-gate] ERROR: pkg-config is required for Packet AF_PACKET setup" >&2
    exit 3
  fi
  if [[ "${EUID}" -ne 0 ]]; then
    sudo -n ip link show >/dev/null 2>&1 \
      || {
        echo "[run-colocation-gate] ERROR: passwordless sudo is required for Packet veth setup" >&2
        exit 3
      }
  fi

  run_root ip link del "$COLOCATION_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  if run_root ip link show "$COLOCATION_PACKET_DPDK_IFACE" >/dev/null 2>&1; then
    echo "[run-colocation-gate] ERROR: interface $COLOCATION_PACKET_DPDK_IFACE already exists after deleting $COLOCATION_PACKET_HOST_IFACE" >&2
    exit 3
  fi

  echo "[run-colocation-gate] creating Packet veth pair $COLOCATION_PACKET_HOST_IFACE<->$COLOCATION_PACKET_DPDK_IFACE with $COLOCATION_PACKET_HOST_CIDR"
  run_root ip link add "$COLOCATION_PACKET_HOST_IFACE" type veth peer name "$COLOCATION_PACKET_DPDK_IFACE"
  run_root ip addr add "$COLOCATION_PACKET_HOST_CIDR" dev "$COLOCATION_PACKET_HOST_IFACE"
  run_root ip link set "$COLOCATION_PACKET_HOST_IFACE" mtu 1500 up
  run_root ip link set "$COLOCATION_PACKET_DPDK_IFACE" mtu 1500 up

  if command -v ethtool >/dev/null; then
    run_root ethtool -K "$COLOCATION_PACKET_HOST_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
    run_root ethtool -K "$COLOCATION_PACKET_DPDK_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  fi
}

declare -a COLOCATION_TSC_ARGS=()

set_colocation_tsc_freq_hz() {
  local freq_hz="$1" source="$2"
  if [[ ! "$freq_hz" =~ ^[1-9][0-9]*$ ]]; then
    echo "[run-colocation-gate] ERROR: COLOCATION_TSC_FREQ_HZ from $source must be a positive integer, got '${freq_hz}'" >&2
    exit 2
  fi

  COLOCATION_TSC_FREQ_HZ="$freq_hz"
  export COLOCATION_TSC_FREQ_HZ
  COLOCATION_TSC_ARGS=(--tsc-freq-hz "$COLOCATION_TSC_FREQ_HZ")
  echo "[run-colocation-gate] using COLOCATION_TSC_FREQ_HZ=$COLOCATION_TSC_FREQ_HZ from $source for runner/derive/evaluate"
}

if [[ -n "${COLOCATION_TSC_FREQ_HZ:-}" ]]; then
  set_colocation_tsc_freq_hz "$COLOCATION_TSC_FREQ_HZ" "environment"
fi

ensure_colocation_tsc_freq_from_fluxion() {
  local socket_path="$1"
  if [[ -n "${COLOCATION_TSC_FREQ_HZ:-}" ]]; then
    return 0
  fi

  local freq_hz
  if ! freq_hz="$("$HF_CTL_BIN" --socket "$socket_path" tsc-freq)"; then
    echo "[run-colocation-gate] ERROR: failed to query calibrated TSC frequency from fluxion" >&2
    return 2
  fi

  set_colocation_tsc_freq_hz "$freq_hz" "fluxion"
}

# Lifecycle bookkeeping — only tear down what we started. Fluxion is
# now restarted per run, so FLUXION_PID is set/cleared inside
# `run_one` and the cleanup handler just reaps whatever is currently
# alive.
WE_LOADED_KFLUX=0
FLUXION_PID=0
FLUXION_SOCKET_PATH=""

pid_exists() {
  local pid="$1"
  kill -0 "$pid" 2>/dev/null || run_root kill -0 "$pid" 2>/dev/null
}

terminate_pid() {
  local pid="$1"
  kill -TERM "$pid" 2>/dev/null || run_root kill -TERM "$pid" 2>/dev/null || true
}

kill_pid() {
  local pid="$1"
  kill -KILL "$pid" 2>/dev/null || run_root kill -KILL "$pid" 2>/dev/null || true
}

fluxion_pids_for_socket() {
  local socket_path="$1"
  [[ -n "$socket_path" ]] || return 0
  local candidate
  for candidate in $(pgrep -f "$FLUXION_BIN" 2>/dev/null || true); do
    local cmdline
    cmdline="$(tr '\0' ' ' <"/proc/${candidate}/cmdline" 2>/dev/null || true)"
    if [[ "$cmdline" == *"$socket_path"* ]]; then
      printf '%s\n' "$candidate"
    fi
  done
}

stop_fluxion_socket_processes() {
  local socket_path="$1"
  [[ -n "$socket_path" ]] || return 0
  local pids pid
  pids="$(fluxion_pids_for_socket "$socket_path")"
  [[ -n "$pids" ]] || return 0
  while read -r pid; do
    [[ -n "$pid" ]] || continue
    terminate_pid "$pid"
  done <<<"$pids"
  for _ in 1 2 3 4 5 6; do
    sleep 0.5
    pids="$(fluxion_pids_for_socket "$socket_path")"
    [[ -z "$pids" ]] && return 0
  done
  while read -r pid; do
    [[ -n "$pid" ]] || continue
    kill_pid "$pid"
  done <<<"$pids"
}

stop_fluxion() {
  local pid="${1:-$FLUXION_PID}"
  if [[ "$pid" -gt 0 ]] && pid_exists "$pid"; then
    terminate_pid "$pid"
    # Give it 3 s to drain; SIGKILL if it lingers.
    for _ in 1 2 3 4 5 6; do
      sleep 0.5
      if ! pid_exists "$pid"; then break; fi
    done
    kill_pid "$pid"
    wait "$pid" 2>/dev/null || true
  fi
  stop_fluxion_socket_processes "$FLUXION_SOCKET_PATH"
  FLUXION_PID=0
  FLUXION_SOCKET_PATH=""
}

wait_for_kflux_device() {
  local want_present="$1"
  for _ in $(seq 1 20); do
    if [[ "$want_present" == "1" ]] && [[ -e "$KFLUX_DEVICE" ]]; then
      return 0
    fi
    if [[ "$want_present" != "1" ]] && [[ ! -e "$KFLUX_DEVICE" ]]; then
      return 0
    fi
    sleep 0.1
  done

  if [[ "$want_present" == "1" ]]; then
    echo "[run-colocation-gate] ERROR: $KFLUX_DEVICE did not appear after kflux load" >&2
  else
    echo "[run-colocation-gate] ERROR: $KFLUX_DEVICE did not disappear after kflux unload" >&2
  fi
  return 3
}

ensure_kflux_device_access() {
  wait_for_kflux_device 1

  if [[ ! -r "$KFLUX_DEVICE" || ! -w "$KFLUX_DEVICE" ]]; then
    echo "[run-colocation-gate] granting current group access to $KFLUX_DEVICE"
    sudo -n chgrp "$(id -g)" "$KFLUX_DEVICE" 2>/dev/null || sudo chgrp "$(id -g)" "$KFLUX_DEVICE"
    sudo -n chmod 660 "$KFLUX_DEVICE" 2>/dev/null || sudo chmod 660 "$KFLUX_DEVICE"
  fi

  if [[ ! -r "$KFLUX_DEVICE" || ! -w "$KFLUX_DEVICE" ]]; then
    echo "[run-colocation-gate] ERROR: $KFLUX_DEVICE is not readable/writable by $(id -un)" >&2
    ls -l "$KFLUX_DEVICE" >&2 || true
    return 3
  fi

  if command -v python3 >/dev/null 2>&1; then
    KFLUX_DEVICE="$KFLUX_DEVICE" python3 - <<'PY'
import mmap
import os
import sys

path = os.environ["KFLUX_DEVICE"]
fd = os.open(path, os.O_RDWR)
try:
    mapping = mmap.mmap(
        fd,
        256 * 64,
        flags=mmap.MAP_SHARED,
        prot=mmap.PROT_READ | mmap.PROT_WRITE,
    )
    mapping.close()
except OSError as exc:
    sys.stderr.write(
        f"[run-colocation-gate] ERROR: unprivileged mmap of {path} failed: {exc}\n"
        "[run-colocation-gate]        kflux legs require TEST_MODE=1 kflux "
        "or a Fluxion process with CAP_SYS_ADMIN.\n"
    )
    sys.exit(3)
finally:
    os.close(fd)
PY
  else
    echo "[run-colocation-gate] WARN: python3 missing; skipping /dev/kflux mmap preflight" >&2
  fi
}

cleanup() {
  local exit_code=$?
  stop_fluxion
  if [[ "$COLOCATION_NET_MODE" == "packet" ]]; then
    run_root ip link del "$COLOCATION_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  fi
  if [[ "$WE_LOADED_KFLUX" == "1" ]]; then
    if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
      echo "[run-colocation-gate] unloading kflux (we loaded it)"
      sudo -n rmmod kflux 2>/dev/null || sudo rmmod kflux || true
    fi
  fi
  if [[ "$exit_code" -ne 0 ]] && [[ -n "$SOCKET_DIR" ]] && [[ -d "$SOCKET_DIR" ]]; then
    local preserve_dir="${REPO_ROOT}/results/fluxion-jsonl-$(date +%Y%m%dT%H%M%SZ)"
    mkdir -p "$preserve_dir"
    cp "$SOCKET_DIR"/*.jsonl "$preserve_dir"/ 2>/dev/null || true
    cp "$SOCKET_DIR"/*.log "$preserve_dir"/ 2>/dev/null || true
    cp "$SOCKET_DIR"/*.pid "$preserve_dir"/ 2>/dev/null || true
    echo "[run-colocation-gate] preserved failure telemetry: $preserve_dir" >&2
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
ensure_kflux_device_access

# ── 2. build host binaries + pre-build guest ELFs ─────────────────────
echo "[run-colocation-gate] building fluxion daemon + hf-ctl (release)..."
if [[ "$COLOCATION_NET_MODE" == "packet" ]]; then
  PKG_CONFIG_PATH_FOR_DPDK="$(resolve_dpdk_pkg_config_path)"
  export PKG_CONFIG_PATH="$PKG_CONFIG_PATH_FOR_DPDK"
  DPDK_LIB_DIR="$(PKG_CONFIG_PATH="$PKG_CONFIG_PATH" pkg-config --variable=libdir libdpdk || true)"
  if [[ -n "$DPDK_LIB_DIR" ]]; then
    export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
  fi
  setup_packet_links
  ( cd hyperflux && PKG_CONFIG_PATH="$PKG_CONFIG_PATH" cargo build --release -p fluxion --features dpdk-net ) >/dev/null
  ( cd hyperflux && cargo build --release -p hf-ctl ) >/dev/null
else
  ( cd hyperflux && cargo build --release -p fluxion -p hf-ctl ) >/dev/null
fi

echo "[run-colocation-gate] building colocation-runner + colocation-evaluate (release)..."
cargo build --manifest-path eval/scenarios/Cargo.toml --release >/dev/null

echo "[run-colocation-gate] pre-building guest ELFs via hyperflux-vmm build.rs cascade..."
( cd hyperflux && cargo test -p hyperflux-vmm --no-run --tests ) >/dev/null

echo "[run-colocation-gate] building selected TPC-H Q1 guest ELF ($TPCH_Q1_CONTINUOUS_BIN)..."
( cd hyperflux/hyperflux-guest-apps && \
  cargo build --release -p tpch_q1 --bin "$TPCH_Q1_CONTINUOUS_BIN" --target x86_64-unknown-none ) >/dev/null

if [[ ! -x "$FLUXION_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: fluxion binary missing at $FLUXION_BIN" >&2
  exit 3
fi
if [[ ! -x "$HF_CTL_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: hf-ctl binary missing at $HF_CTL_BIN" >&2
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
if [[ ! -x "$DERIVE_BIN" ]]; then
  echo "[run-colocation-gate] ERROR: snapshot-derive missing at $DERIVE_BIN" >&2
  exit 3
fi

# ── 3. run the selected canonical combinations ───────────────────────
declare -a SNAPSHOT_DIRS=()
declare -a RUN_LABELS=()
declare -a COLOCATION_RUN_MATRIX=("affinity:a" "affinity:b" "kflux:a" "kflux:b")
declare -a SELECTED_RUNS=()
COLOCATION_RUN_FILTER_NORMALIZED="${COLOCATION_RUN_FILTER:-}"
COLOCATION_RUN_FILTER_NORMALIZED="${COLOCATION_RUN_FILTER_NORMALIZED/:/-}"
for entry in "${COLOCATION_RUN_MATRIX[@]}"; do
  label="${entry/:/-}"
  if [[ -z "$COLOCATION_RUN_FILTER_NORMALIZED" || "$label" == "$COLOCATION_RUN_FILTER_NORMALIZED" ]]; then
    SELECTED_RUNS+=("$entry")
  fi
done
if [[ "${#SELECTED_RUNS[@]}" -eq 0 ]]; then
  echo "[run-colocation-gate] ERROR: COLOCATION_RUN_FILTER=${COLOCATION_RUN_FILTER:-} matched no matrix cell" >&2
  echo "[run-colocation-gate]        valid cells: affinity:a affinity:b kflux:a kflux:b" >&2
  exit 2
fi
TOTAL_RUNS="${#SELECTED_RUNS[@]}"

# Each run gets its own fluxion instance + dedicated telemetry
# output file. After the runner's snapshot is finalized we concatenate
# fluxion's per-run telemetry into the snapshot's `raw/telemetry.jsonl`
# so the file contains BOTH kinds of records.
run_one() {
  local actuation="$1" lc_pattern="$2"
  local idx="${#SNAPSHOT_DIRS[@]}"
  local label="${actuation}-${lc_pattern}"
  echo
  echo "[run-colocation-gate] === run $((idx + 1)) of $TOTAL_RUNS: actuation=$actuation lc_pattern=$lc_pattern ==="

  local run_tag="run${idx}-${label}"
  local socket_path="$SOCKET_DIR/fluxion-${run_tag}.sock"
  local fluxion_log="$SOCKET_DIR/fluxion-${run_tag}.log"
  # Fluxion writes its harvest_event records here; we merge into the
  # snapshot's raw/telemetry.jsonl once the runner exits.
  local fluxion_jsonl="$SOCKET_DIR/fluxion-${run_tag}.jsonl"
  FLUXION_SOCKET_PATH="$socket_path"

  echo "[run-colocation-gate] starting fluxion (socket=$socket_path telemetry=$fluxion_jsonl)"
  local -a fluxion_cmd=(
    "$FLUXION_BIN"
    --allowed-cores "$FLUXION_ALLOWED_CORES" \
    --actuation-backend "$actuation" \
    --socket "$socket_path" \
    --telemetry-output "$fluxion_jsonl"
  )
  if [[ "$COLOCATION_NET_MODE" == "packet" ]]; then
    fluxion_cmd+=(--dpdk-af-packet-iface "$COLOCATION_PACKET_DPDK_IFACE")
  fi
  if [[ "$COLOCATION_NET_MODE" == "packet" ]]; then
    local -a packet_env=(
      "PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}"
      "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}"
    )
    if [[ -n "${HF_DISABLE_WARM_POOL:-}" ]]; then
      packet_env+=("HF_DISABLE_WARM_POOL=${HF_DISABLE_WARM_POOL}")
    fi
    run_root env "${packet_env[@]}" "${fluxion_cmd[@]}" >"$fluxion_log" 2>&1 &
  else
    "${fluxion_cmd[@]}" >"$fluxion_log" 2>&1 &
  fi
  FLUXION_PID=$!

  # Wait for the socket to appear (10 s budget).
  local ready=0
  for _ in $(seq 1 100); do
    if [[ -S "$socket_path" ]]; then ready=1; break; fi
    if ! kill -0 "$FLUXION_PID" 2>/dev/null; then
      echo "[run-colocation-gate] ERROR: fluxion exited before opening socket. Log:" >&2
      sed 's/^/[fluxion] /' "$fluxion_log" >&2 || true
      return 3
    fi
    sleep 0.1
  done
  if [[ "$ready" != "1" ]]; then
    echo "[run-colocation-gate] ERROR: fluxion did not open $socket_path within 10 s" >&2
    sed 's/^/[fluxion] /' "$fluxion_log" >&2 || true
    stop_fluxion
    return 3
  fi
  echo "[run-colocation-gate] fluxion ready (PID $FLUXION_PID)"
  ensure_colocation_tsc_freq_from_fluxion "$socket_path"

  local before
  before=$(ls -td "results/$SCENARIO_NAME/$SCENARIO_NAME"/*/ 2>/dev/null | head -1 || true)
  local runner_rc=0
  local -a runner_cmd=(
    "$RUNNER_BIN"
    --config "$CONFIG"
    --actuation "$actuation"
    --lc-pattern "$lc_pattern"
    --fluxion-socket "$socket_path"
  )
  if [[ "$COLOCATION_NET_MODE" == "packet" ]]; then
    runner_cmd+=(--net-mode packet --packet-net-base-octet "$COLOCATION_PACKET_BASE_OCTET")
  else
    runner_cmd+=(--net-mode host-socket)
  fi
  TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
    "${runner_cmd[@]}" \
    || runner_rc=$?

  # Stop fluxion BEFORE the merge so its FileSink flushes + closes
  # and no stray emit interleaves with our append. stop_fluxion sends
  # SIGTERM, waits up to 3 s, then SIGKILL.
  stop_fluxion

  if [[ "$runner_rc" != "0" ]]; then
    echo "[run-colocation-gate] ERROR: colocation-runner exited nonzero ($runner_rc) for $label" >&2
    echo "[run-colocation-gate] fluxion log tail for $run_tag:" >&2
    tail -40 "$fluxion_log" 2>/dev/null | sed 's/^/[fluxion] /' >&2 || true
    return 1
  fi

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

  # Merge fluxion's harvest_event jsonl into the snapshot's
  # telemetry.jsonl so the evaluator sees both record kinds. Files
  # are per-record NDJSON, so a concat-append is sufficient; both
  # writers already emit "\n"-terminated lines.
  local snapshot_telemetry="${newest}raw/telemetry.jsonl"
  local harvest_count=0
  local allocation_count=0
  if [[ -s "$fluxion_jsonl" ]]; then
    harvest_count=$(grep -c '"kind":"harvest_event"' "$fluxion_jsonl" 2>/dev/null || echo 0)
    allocation_count=$(grep -c '"kind":"allocation_snapshot"' "$fluxion_jsonl" 2>/dev/null || echo 0)
    cat "$fluxion_jsonl" >> "$snapshot_telemetry"
  fi
  echo "[run-colocation-gate] $label: merged $harvest_count harvest_event and $allocation_count allocation_snapshot records into $snapshot_telemetry"

  # Offline-derive donor_throughput_{pre,during,post},
  # allocation-scaled retained fractions, and post-release recovery
  # anchors from correlated workload_metric + allocation_snapshot records.
  # The evaluator prefers derived/harvest-enriched.jsonl when present, so
  # this pre-pass must run before colocation-evaluate sees the snapshot.
  # Fluxion stays control-plane-only — derivation is offline by design.
  if ! "$DERIVE_BIN" "${COLOCATION_TSC_ARGS[@]}" "${newest%/}"; then
    echo "[run-colocation-gate] ERROR: snapshot-derive failed for $label (snapshot ${newest%/})" >&2
    return 1
  fi

  SNAPSHOT_DIRS+=("${newest%/}")
  RUN_LABELS+=("$label")
  echo "[run-colocation-gate] $label snapshot: ${newest%/}"
}

for entry in "${SELECTED_RUNS[@]}"; do
  IFS=: read -r actuation lc_pattern <<<"$entry"
  run_one "$actuation" "$lc_pattern"
done

# ── 5. aggregate verdict ──────────────────────────────────────────────
echo
echo "[run-colocation-gate] === aggregate colocation-evaluate over ${#SNAPSHOT_DIRS[@]} snapshots ==="
for i in "${!SNAPSHOT_DIRS[@]}"; do
  echo "  [$i] ${RUN_LABELS[$i]}: ${SNAPSHOT_DIRS[$i]}"
done

# colocation-evaluate exit code drives the overall gate verdict.
if "$EVAL_BIN" "${COLOCATION_TSC_ARGS[@]}" --aggregate "${SNAPSHOT_DIRS[@]}"; then
  echo "[run-colocation-gate] COLOCATION GATE: PASS"
  exit 0
else
  echo "[run-colocation-gate] COLOCATION GATE: FAIL" >&2
  exit 1
fi
