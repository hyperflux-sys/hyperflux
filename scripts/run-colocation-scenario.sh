#!/usr/bin/env bash
#
# scripts/run-colocation-scenario.sh — external-daemon colocation scenario runner.
#
# Runs one or more LC/TPC-H/adversarial colocation scenarios against a real
# Fluxion daemon. The default matrix runs the canonical colocation scenario,
# while COLOCATION_SCENARIO_CONFIG plus COLOCATION_RUN_FILTER/COLOCATION_RUN_MATRIX
# cover single-run and custom scenario reruns.
#
# Workload networking is Packet over DPDK AF_PACKET so the benchmarked
# LC/TPC-H guest apps use the same guest-owned TCP/IP path as the Packet
# networking harness.
#
# Usage:
#   scripts/run-colocation-scenario.sh [short|short-query|large-phase-query|pattern-c|full|memcached-short|memcached-full|webserver-short|webserver-full]
#
#     short — runs eval/scenarios/colocation-canonical-short.json
#             (2 × 30 s with kFlux, used for smoke + acceptance)
#     short-query — runs eval/scenarios/colocation-canonical-short-query.json
#             (same duration, but BE uses tpch_q1_continuous_query)
#     large-phase-query — runs eval/scenarios/colocation-canonical-short-query_large_phase.json
#             (same BE, with a warmup before the measured phases)
#     pattern-c — runs eval/scenarios/colocation-canonical-short-query_large_phase_pattern_c.json
#             (single kflux:c run by default, used for Packet/Pattern-C validation)
#     full  — runs eval/scenarios/colocation-canonical.json
#             (2 × 120 s with kFlux, used for the full gate)
#     memcached-short — runs eval/scenarios/memcached-canonical-short.json
#             (4 × 30 s = ~3–4 min, HyperFlux-native memcached LC smoke)
#     memcached-full — runs eval/scenarios/memcached-canonical.json
#             (4 × 120 s = ~10–12 min, HyperFlux-native memcached LC gate)
#     webserver-short — runs eval/scenarios/webserver-canonical-short.json
#             (4 × 30 s = ~3–4 min, HyperFlux-native HTTP/1.1 LC smoke)
#     webserver-full — runs eval/scenarios/webserver-canonical.json
#             (4 × 120 s = ~10–12 min, HyperFlux-native HTTP/1.1 LC gate)
#
# Testbed (scripts/testbed.sh):
#   HF_TESTBED=same-host (default) runs the load generators, Fluxion and the
#             VMs on this host over a veth pair. A profile name such as
#             HF_TESTBED=chameleon (eval/common/testbeds/<name>.env) runs Fluxion
#             and the VMs here on the profile's mlx5 NIC and the runner with its
#             load generators on the profile's client host. Run the launcher on
#             the profile's server; prepare both hosts as described in
#             eval/common/testbeds/README.md. HF_TESTBED_CLIENT_CORES overrides
#             the profile's client CPU set. Every other knob below keeps its
#             meaning; COLOCATION_HOST_CORES stays on this host. The baseline
#             runners under bench/ read the same HF_TESTBED.
#
# Optional:
#   COLOCATION_RUN_FILTER=kflux:a scripts/run-colocation-scenario.sh large-phase-query
#             runs only one matrix cell. Accepted separator is ":" or "-".
#
#   kflux-labeled cells always use the production kFlux module: the launcher
#             builds it (unless COLOCATION_SKIP_BUILD=1) and refuses a TEST_MODE
#             build or loaded module (scripts/kflux-require-production.sh).
#
#   COLOCATION_SCENARIO_CONFIG=eval/scenarios/custom.json \
#   COLOCATION_SCENARIO_NAME=custom-name \
#   COLOCATION_RUN_MATRIX=kflux:c \
#     scripts/run-colocation-scenario.sh
#
#   COLOCATION_GUEST_ENV=HYPERFLUX_PACKET_SOFTIRQ_WORKERS=0 \
#   COLOCATION_RUN_MATRIX=kflux:a scripts/run-colocation-scenario.sh memcached-short
#             overlays comma-separated KEY=VALUE guest boot env on every VM.
#             Packet benchmarks already run with softirq workers enabled,
#             app-miss kicks disabled, broad active RX kicks disabled, and
#             legacy halted-lane RX kicks disabled. Fluxion's legacy same-core
#             Packet resume is disabled by default; no-spin Packet progress
#             uses explicit Yield boundaries plus scheduler-owned softirq work.
#             This override is only for legacy diagnostic A/B probes such as
#             the inline Packet polling fallback.
#             Canonical experiments must leave HYPERFLUX_PACKET_IDLE_POLL_US
#             unset and use the FluxOS source default; set
#             COLOCATION_ALLOW_PACKET_IDLE_POLL_OVERRIDE=1 only for a run
#             explicitly labeled as an idle-poll sensitivity A/B.
#
#   COLOCATION_HOST_CORES=14-31 scripts/run-colocation-scenario.sh memcached-short
#             pins host-side helper work such as the scenario runner and client
#             workloads away from Fluxion's managed VM cores. They must be
#             housekeeping CPUs: threads are not balanced across isolated ones,
#             and the receive work of the Packet veth's host end, which is
#             steered to the same cores, cannot run there. By default, the
#             harness uses the housekeeping CPUs outside FLUXION_ALLOWED_CORES
#             when a bounded pool is configured, falling back to Fluxion
#             service cores only on small hosts with no other cores.
#
#   COLOCATION_SKIP_EVALUATE=1 scripts/run-colocation-scenario.sh memcached-short
#             runs the scenario and writes snapshots/summary without applying
#             colocation scoring. This is for single-VM baseline cells
#             where there is no BE donor to evaluate.
#
#   COLOCATION_SKIP_BUILD=1 scripts/run-colocation-scenario.sh memcached-short
#             reuses existing Fluxion, hf-ctl, scenario-runner, guest ELF, and
#             workload-driver builds. Packet link setup and binary existence
#             checks still run.
#
# Default: short.
#
# Lifecycle:
#   Defaults use kFlux only. Affinity comparisons require an explicit matrix.
#   1. Resolve the selected run matrix and bounded core pool
#   2. Ensure kflux is loaded when a kflux run is selected
#   3. Build fluxion + hf-ctl + colocation-runner + colocation-evaluate (release)
#   4. Pre-build guest ELFs via the hyperflux-vmm build.rs cascade
#   5. For each selected actuation/pattern run:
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
#   6. Evaluate the produced snapshot(s) through colocation-evaluate
#   7. Tear down — unload kflux if this script loaded it
#
# Pre-existing kflux/fluxion state is preserved on exit (the script only
# tears down what it started). A pre-loaded kflux needs no sudo when
# /dev/kflux is already accessible; otherwise the script applies the same
# device-node group/mode setup used by the live kFlux test harness and then
# verifies that unprivileged mmap works before any kflux-labeled run starts.
#
# Exit code: 0 when colocation-evaluate passes, nonzero otherwise.

set -euo pipefail

LOG_PREFIX="[colocation-scenario]"

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

reject_packet_idle_poll_override() {
  local raw="${1:-}"
  if [[ "${raw}" == *"HYPERFLUX_PACKET_IDLE_POLL_US="* \
        && "${COLOCATION_ALLOW_PACKET_IDLE_POLL_OVERRIDE:-0}" != "1" ]]; then
    die "canonical colocation experiments use the FluxOS default HYPERFLUX_PACKET_IDLE_POLL_US; set COLOCATION_ALLOW_PACKET_IDLE_POLL_OVERRIDE=1 only for labeled sensitivity A/B runs"
  fi
}

read_scenario_json_string() {
  local config="$1"
  local key="$2"
  python3 - "$config" "$key" <<'PY'
import json
import pathlib
import sys

config = pathlib.Path(sys.argv[1])
key = sys.argv[2]
try:
    value = json.loads(config.read_text()).get(key)
except Exception as exc:
    print(f"failed to read {config}: {exc}", file=sys.stderr)
    sys.exit(1)
if not isinstance(value, str) or not value:
    print(f"{config}: missing non-empty string field {key!r}", file=sys.stderr)
    sys.exit(1)
print(value)
PY
}

# ── argument parsing ──────────────────────────────────────────────────
VARIANT="${1:-${COLOCATION_VARIANT:-short}}"
DEFAULT_RUN_MATRIX="kflux:a kflux:b"
case "$VARIANT" in
  short)
    CONFIG="eval/scenarios/colocation-canonical-short.json"
    SCENARIO_NAME="colocation-canonical-short"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  short-query)
    CONFIG="eval/scenarios/colocation-canonical-short-query.json"
    SCENARIO_NAME="colocation-canonical-short-query"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous_query"
    ;;
  large-phase-query)
    CONFIG="eval/scenarios/colocation-canonical-short-query_large_phase.json"
    SCENARIO_NAME="colocation-canonical-short-query"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous_query"
    ;;
  pattern-c)
    CONFIG="eval/scenarios/colocation-canonical-short-query_large_phase_pattern_c.json"
    SCENARIO_NAME="colocation-canonical-short-query-pattern-c"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous_query"
    DEFAULT_RUN_MATRIX="kflux:c"
    ;;
  full)
    CONFIG="eval/scenarios/colocation-canonical.json"
    SCENARIO_NAME="colocation-canonical"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  memcached-short)
    CONFIG="eval/scenarios/memcached-canonical-short.json"
    SCENARIO_NAME="memcached-canonical-short"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  memcached-full)
    CONFIG="eval/scenarios/memcached-canonical.json"
    SCENARIO_NAME="memcached-canonical"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  webserver-short)
    CONFIG="eval/scenarios/webserver-canonical-short.json"
    SCENARIO_NAME="webserver-canonical-short"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  webserver-full)
    CONFIG="eval/scenarios/webserver-canonical.json"
    SCENARIO_NAME="webserver-canonical"
    TPCH_Q1_CONTINUOUS_BIN="tpch_q1_continuous"
    ;;
  *)
    echo "${LOG_PREFIX} usage: $0 [short|short-query|large-phase-query|pattern-c|full|memcached-short|memcached-full|webserver-short|webserver-full]" >&2
    exit 2
    ;;
esac

if [[ -n "${COLOCATION_SCENARIO_CONFIG:-}" ]]; then
  CONFIG="${COLOCATION_SCENARIO_CONFIG}"
  if [[ -z "${COLOCATION_RUN_MATRIX:-}" && -z "${COLOCATION_RUN_FILTER:-}" ]]; then
    DEFAULT_RUN_MATRIX="${COLOCATION_ACTUATION:-kflux}:${COLOCATION_LC_PATTERN:-a}"
  fi
fi
if [[ -z "${COLOCATION_RUN_MATRIX:-}" && -z "${COLOCATION_RUN_FILTER:-}" ]] &&
  [[ -n "${COLOCATION_ACTUATION:-}" || -n "${COLOCATION_LC_PATTERN:-}" ]]; then
  DEFAULT_RUN_MATRIX="${COLOCATION_ACTUATION:-kflux}:${COLOCATION_LC_PATTERN:-a}"
fi
SCENARIO_NAME="${COLOCATION_SCENARIO_NAME:-$SCENARIO_NAME}"
TPCH_Q1_CONTINUOUS_BIN="${COLOCATION_TPCH_Q1_BIN:-$TPCH_Q1_CONTINUOUS_BIN}"

# ── repo-root setup ───────────────────────────────────────────────────
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

RUNNER_SCENARIO_NAME="$(read_scenario_json_string "$CONFIG" name)" ||
  die "failed to read scenario name from $CONFIG"
RUNNER_SNAPSHOT_ROOT="$(read_scenario_json_string "$CONFIG" snapshot_root)" ||
  die "failed to read snapshot_root from $CONFIG"
if [[ "$RUNNER_SCENARIO_NAME" != "$SCENARIO_NAME" ]]; then
  note "wrapper label ${SCENARIO_NAME} differs from runner scenario ${RUNNER_SCENARIO_NAME}; snapshot discovery will follow the runner scenario name"
fi

DPDK_BUILD_SCRIPT="hyperflux/scripts/build-dpdk.sh"
KFLUX_KO="hyperflux/kflux/kflux.ko"
KFLUX_DEVICE="/dev/kflux"
FLUXION_BIN="hyperflux/target/release/fluxion"
HF_CTL_BIN="hyperflux/target/release/hf-ctl"
RUNNER_BIN="eval/scenarios/target/release/colocation-runner"
EVAL_BIN="eval/scenarios/target/release/colocation-evaluate"
DERIVE_BIN="eval/scenarios/target/release/snapshot-derive"

# Per invocation scratch dir holds the socket + per-run fluxion logs +
# per-run fluxion telemetry jsonl files. We never collide with a running
# production daemon because we mint a fresh socket path here.
SOCKET_DIR="$(mktemp -d -t fluxion-colocation.XXXXXX)"

# Colocation evaluation is a contention gate: Fluxion must manage a bounded core pool so LC
# pressure has to harvest BE/ADV surplus instead of draining an oversized
# host-wide free pool. The default pool leaves 11 VM cores after Fluxion's
# three control/dataplane/network reservations. Startup admission is now
# scheduler-owned, so the query-barrier variant uses the same bounded pool
# instead of needing extra boot cores. Operators can override this for
# nonstandard hosts.
COLOCATION_CORE_POLICY="${COLOCATION_CORE_POLICY:-bounded}"
COLOCATION_BOUNDED_CORES="${COLOCATION_BOUNDED_CORES:-14}"
case "$COLOCATION_CORE_POLICY" in
  bounded|host-wide|host_wide) ;;
  *)
    die "COLOCATION_CORE_POLICY must be 'bounded' or 'host-wide'"
    ;;
esac
if [[ "$COLOCATION_CORE_POLICY" == "host_wide" ]]; then
  COLOCATION_CORE_POLICY="host-wide"
fi
if [[ ! "$COLOCATION_BOUNDED_CORES" =~ ^[1-9][0-9]*$ ]]; then
  die "COLOCATION_BOUNDED_CORES must be a positive integer"
fi

COLOCATION_NET_MODE="${COLOCATION_NET_MODE:-packet}"
if [[ "$COLOCATION_NET_MODE" != "packet" ]]; then
  die "COLOCATION_NET_MODE must be 'packet'; HostSocket is deprecated"
fi

COLOCATION_PACKET_HOST_IFACE="${COLOCATION_PACKET_HOST_IFACE:-hf-col-host}"
COLOCATION_PACKET_DPDK_IFACE="${COLOCATION_PACKET_DPDK_IFACE:-hf-col-dpdk}"
COLOCATION_PACKET_HOST_CIDR="${COLOCATION_PACKET_HOST_CIDR:-10.77.0.1/24}"
COLOCATION_PACKET_BASE_OCTET="${COLOCATION_PACKET_BASE_OCTET:-40}"
COLOCATION_SNAPSHOT_ROOT="${COLOCATION_SNAPSHOT_ROOT:-${EVAL_RUN_DIR:-}}"
COLOCATION_SUMMARY_ROOT="${COLOCATION_SUMMARY_ROOT:-${EVAL_RUN_DIR:-}}"
# Retired knob: benchmarks never run a TEST_MODE kFlux. 0 is accepted so older
# wrappers that set it keep working.
case "${COLOCATION_KFLUX_TEST_MODE:-0}" in
  0) ;;
  *)
    die "COLOCATION_KFLUX_TEST_MODE was removed; kflux cells always use the production module"
    ;;
esac
COLOCATION_SKIP_EVALUATE="${COLOCATION_SKIP_EVALUATE:-0}"
case "$COLOCATION_SKIP_EVALUATE" in
  0|1) ;;
  *)
    die "COLOCATION_SKIP_EVALUATE must be 0 or 1"
    ;;
esac
COLOCATION_SKIP_BUILD="${COLOCATION_SKIP_BUILD:-0}"
case "$COLOCATION_SKIP_BUILD" in
  0|1) ;;
  *)
    die "COLOCATION_SKIP_BUILD must be 0 or 1"
    ;;
esac
FLUXION_ALLOWED_CORES=""
FLUXION_SERVICE_CORES=""
COLOCATION_HOST_CORES_RESOLVED=""

PKG_CONFIG_PATH_FOR_DPDK=""
DPDK_LIB_DIR=""
NEEDS_WEBSERVER_GUEST=0
if [[ -r "$CONFIG" ]] && grep -q '"workload"[[:space:]]*:[[:space:]]*"webserver_lc"' "$CONFIG"; then
  NEEDS_WEBSERVER_GUEST=1
fi
NEEDS_X264_GUEST=0
if [[ -r "$CONFIG" ]] && grep -q '"workload"[[:space:]]*:[[:space:]]*"x264_be"' "$CONFIG"; then
  NEEDS_X264_GUEST=1
fi
NEEDS_TPCH_LC_GUEST=0
if [[ -r "$CONFIG" ]] && grep -q '"workload"[[:space:]]*:[[:space:]]*"tpch_lc"' "$CONFIG"; then
  NEEDS_TPCH_LC_GUEST=1
fi

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

# shellcheck source=bench/lib/cpu-affinity.sh
source bench/lib/cpu-affinity.sh
# shellcheck source=scripts/testbed.sh
source scripts/testbed.sh
testbed_load
# Core knobs count harness CPUs; a profile with TESTBED_SERVER_CPUS renumbers
# them (scripts/testbed.sh). Helper work on the server stays on housekeeping.
testbed_map_server_cpus COLOCATION_ALLOWED_CORES COLOCATION_CONTROL_CORE COLOCATION_DATAPLANE_CORE COLOCATION_NET_CORE
if testbed_is_two_host && [[ -z "${COLOCATION_HOST_CORES:-}" && -n "${TESTBED_SERVER_HOUSEKEEPING_CORES:-}" ]]; then
  COLOCATION_HOST_CORES="${TESTBED_SERVER_HOUSEKEEPING_CORES}"
fi

expand_cpu_list() {
  local list="$1"
  local part start end cpu
  IFS=',' read -ra parts <<<"${list}"
  for part in "${parts[@]}"; do
    if [[ "${part}" == *-* ]]; then
      start="${part%-*}"
      end="${part#*-}"
      for ((cpu = start; cpu <= end; cpu++)); do
        printf '%s\n' "${cpu}"
      done
    elif [[ -n "${part}" ]]; then
      printf '%s\n' "${part}"
    fi
  done
}

first_n_online_cores() {
  local online="$1"
  local count="$2"
  local -a selected=()
  local cpu
  while read -r cpu; do
    [[ -z "${cpu}" ]] && continue
    selected+=("${cpu}")
    if [[ "${#selected[@]}" -ge "${count}" ]]; then
      break
    fi
  done < <(expand_cpu_list "${online}")
  (IFS=','; echo "${selected[*]}")
}

cpu_list_difference() {
  local universe="$1"
  local exclude="$2"
  python3 - "$universe" "$exclude" <<'PY'
import sys

def expand(raw):
    cpus = set()
    if not raw:
        return cpus
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            start, end = part.split("-", 1)
            cpus.update(range(int(start), int(end) + 1))
        else:
            cpus.add(int(part))
    return cpus

items = sorted(expand(sys.argv[1]) - expand(sys.argv[2]))
print(",".join(str(cpu) for cpu in items))
PY
}

# Kernel cpumask syntax: hex, comma-separated 32-bit groups.
cpu_list_mask() {
  python3 - "$1" <<'PY'
import sys

mask = 0
for part in sys.argv[1].split(","):
    part = part.strip()
    if part:
        start, _, end = part.partition("-")
        for cpu in range(int(start), int(end or start) + 1):
            mask |= 1 << cpu
digits = f"{mask:x}"
digits = digits.zfill(-(-len(digits) // 8) * 8)
print(",".join(digits[i:i + 8] for i in range(0, len(digits), 8)))
PY
}

# A veth delivers a frame in the sender's context, so without steering the
# client's netfilter and TCP receive run inline on Fluxion's dataplane CPU,
# which a remote client's never do. Run them on the client's CPUs instead.
# The kernel silently drops isolated CPUs from the mask, so read it back.
steer_client_receive() {
  local iface="$1"
  local cpus="$2"
  local mask queue kept
  mask="$(cpu_list_mask "$cpus")"
  local -a queues=(/sys/class/net/"$iface"/queues/rx-*)
  [[ -e "${queues[0]}" ]] || die "$iface has no receive queue to steer"
  for queue in "${queues[@]}"; do
    printf '%s\n' "$mask" | run_root tee "$queue/rps_cpus" >/dev/null \
      || die "$queue/rps_cpus rejected CPUs $cpus; use housekeeping CPUs"
    kept="$(<"$queue/rps_cpus")"
    python3 -c 'import sys; a, b = (int(m.replace(",", ""), 16) for m in sys.argv[1:]); sys.exit(a != b)' \
      "$kept" "$mask" || die "$queue/rps_cpus kept $kept, not CPUs $cpus; use housekeeping CPUs"
  done
}

join_cpu_csv() {
  local -a cpus=("$@")
  local joined=""
  local cpu
  for cpu in "${cpus[@]}"; do
    [[ -n "$cpu" ]] || continue
    if [[ -z "$joined" ]]; then
      joined="$cpu"
    else
      joined="${joined},${cpu}"
    fi
  done
  printf '%s\n' "$joined"
}

derive_fluxion_service_cores() {
  local allowed="$1"
  local ctrl="${COLOCATION_CONTROL_CORE:-}"
  local dp="${COLOCATION_DATAPLANE_CORE:-}"
  local net="${COLOCATION_NET_CORE:-}"
  if [[ -n "$ctrl" || -n "$dp" || -n "$net" ]]; then
    if [[ -z "$ctrl" ]]; then
      ctrl="$(first_n_online_cores "$allowed" 1)"
    fi
    if [[ -z "$dp" ]]; then
      dp="$(first_n_online_cores "$(cpu_list_difference "$allowed" "$ctrl")" 1)"
    fi
    if [[ -z "$net" ]]; then
      net="$(first_n_online_cores "$(cpu_list_difference "$allowed" "$(join_cpu_csv "$ctrl" "$dp")")" 1)"
    fi
    join_cpu_csv "$ctrl" "$dp" "$net"
    return
  fi

  first_n_online_cores "$allowed" 3
}

resolve_host_affinity_cores() {
  local allowed="$1"
  local service="$2"

  if [[ -n "${COLOCATION_HOST_CORES:-}" ]]; then
    bench_require_client_cpus COLOCATION_HOST_CORES "$COLOCATION_HOST_CORES" || return 1
    printf '%s\n' "$COLOCATION_HOST_CORES"
    return
  fi

  if [[ -n "$allowed" ]]; then
    local outside
    outside="$(bench_client_cpus_outside COLOCATION_HOST_CORES "$allowed")" || return 1
    if [[ -n "$outside" ]]; then
      printf '%s\n' "$outside"
      return
    fi
  fi

  printf '%s\n' "$service"
}

find_latest_snapshot() {
  local root="$1"
  local scenario_name="$2"
  local newest=""
  while IFS= read -r candidate; do
    [[ "${candidate}" =~ /[0-9]{8}T[0-9]{6}Z$ ]] || continue
    if [[ -z "${newest}" || "${candidate}" -nt "${newest}" ]]; then
      newest="${candidate}"
    fi
  done < <(find "${root}/${scenario_name}" -mindepth 1 -maxdepth 1 -type d 2>/dev/null)
  [[ -n "${newest}" ]] || return 1
  printf '%s\n' "${newest}"
}

write_summary() {
  local out_root="$1"
  shift
  [[ -n "${out_root}" ]] || return 0
  python3 - "$out_root" "$@" <<'PY'
import json
import pathlib
import sys

out_root = pathlib.Path(sys.argv[1])
snapshots = [pathlib.Path(arg) for arg in sys.argv[2:]]
items = []
for snapshot in snapshots:
    packet_path = snapshot / "derived" / "packet-net-workload-verdict.json"
    colocation_path = snapshot / "derived" / "colocation_result.json"
    telemetry_summary_path = snapshot / "raw" / "telemetry_summary.txt"
    packet = json.loads(packet_path.read_text()) if packet_path.exists() else {"classification": "missing"}
    colocation = json.loads(colocation_path.read_text()) if colocation_path.exists() else {"verdict": "missing"}
    workload_counts = {}
    if telemetry_summary_path.exists():
        for line in telemetry_summary_path.read_text().splitlines():
            if line.startswith("#") or " count=" not in line:
                continue
            key, raw_count = line.split(" count=", 1)
            workload_counts[key.strip()] = int(raw_count.strip())
    items.append(
        {
            "snapshot": str(snapshot),
            "packet_verdict": packet,
            "colocation_result": colocation,
            "workload_counts": workload_counts,
            "runtime_transfers": json.loads((snapshot / "derived/runtime-transfers.json").read_text()) if (snapshot / "derived/runtime-transfers.json").exists() else None,
        }
    )

summary = {"snapshots": items}
out_root.mkdir(parents=True, exist_ok=True)
(out_root / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
lines = ["# Colocation Scenario Summary", ""]
for item in items:
    packet = item["packet_verdict"]
    colocation = item["colocation_result"]
    lines.extend(
        [
            f"- snapshot: `{item['snapshot']}`",
            f"  - packet classification: `{packet.get('classification', 'unknown')}`",
            f"  - colocation verdict: `{colocation.get('colocation_verdict', colocation.get('verdict', colocation.get('classification', 'unknown')))}`",
        ]
    )
lines.append("")
(out_root / "summary.md").write_text("\n".join(lines))
PY
}

resolve_dpdk_pkg_config_path() {
  if ! "$DPDK_BUILD_SCRIPT" --check >/dev/null 2>&1; then
    echo "[colocation-scenario] repo-local DPDK is missing; building it now"
    "$DPDK_BUILD_SCRIPT" --build >&2
  fi
  "$DPDK_BUILD_SCRIPT" --print-pkg-config-path
}

setup_packet_links() {
  if [[ "$COLOCATION_PACKET_HOST_CIDR" != 10.77.0.1/* ]]; then
    echo "[colocation-scenario] ERROR: COLOCATION_PACKET_HOST_CIDR=${COLOCATION_PACKET_HOST_CIDR} is unsupported; workload fixtures expect host 10.77.0.1" >&2
    exit 2
  fi
  # Two-host: the peer address lives on the client's NIC, set up by
  # scripts/testbed-host.sh and checked by testbed_preflight_fluxion; there is
  # no local link to create.
  testbed_is_two_host && return 0

  if ! command -v ip >/dev/null; then
    echo "[colocation-scenario] ERROR: ip command is required for Packet AF_PACKET setup" >&2
    exit 3
  fi
  if ! command -v pkg-config >/dev/null; then
    echo "[colocation-scenario] ERROR: pkg-config is required for Packet AF_PACKET setup" >&2
    exit 3
  fi
  if [[ "${EUID}" -ne 0 ]]; then
    sudo -n ip link show >/dev/null 2>&1 \
      || {
        echo "[colocation-scenario] ERROR: passwordless sudo is required for Packet veth setup" >&2
        exit 3
      }
  fi

  run_root ip link del "$COLOCATION_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  if run_root ip link show "$COLOCATION_PACKET_DPDK_IFACE" >/dev/null 2>&1; then
    echo "[colocation-scenario] ERROR: interface $COLOCATION_PACKET_DPDK_IFACE already exists after deleting $COLOCATION_PACKET_HOST_IFACE" >&2
    exit 3
  fi

  echo "[colocation-scenario] creating Packet veth pair $COLOCATION_PACKET_HOST_IFACE<->$COLOCATION_PACKET_DPDK_IFACE with $COLOCATION_PACKET_HOST_CIDR"
  run_root ip link add "$COLOCATION_PACKET_HOST_IFACE" type veth peer name "$COLOCATION_PACKET_DPDK_IFACE"
  run_root ip addr add "$COLOCATION_PACKET_HOST_CIDR" dev "$COLOCATION_PACKET_HOST_IFACE"
  run_root ip link set "$COLOCATION_PACKET_HOST_IFACE" mtu 1500 up
  run_root ip link set "$COLOCATION_PACKET_DPDK_IFACE" mtu 1500 up

  if command -v ethtool >/dev/null; then
    run_root ethtool -K "$COLOCATION_PACKET_HOST_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
    run_root ethtool -K "$COLOCATION_PACKET_DPDK_IFACE" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  fi
  if [[ -n "$COLOCATION_HOST_CORES_RESOLVED" ]]; then
    steer_client_receive "$COLOCATION_PACKET_HOST_IFACE" "$COLOCATION_HOST_CORES_RESOLVED"
    note "steered $COLOCATION_PACKET_HOST_IFACE receive work to CPUs $COLOCATION_HOST_CORES_RESOLVED"
  fi
}

declare -a COLOCATION_TSC_ARGS=()

set_colocation_tsc_freq_hz() {
  local freq_hz="$1" source="$2"
  if [[ ! "$freq_hz" =~ ^[1-9][0-9]*$ ]]; then
    echo "[colocation-scenario] ERROR: COLOCATION_TSC_FREQ_HZ from $source must be a positive integer, got '${freq_hz}'" >&2
    exit 2
  fi

  COLOCATION_TSC_FREQ_HZ="$freq_hz"
  export COLOCATION_TSC_FREQ_HZ
  COLOCATION_TSC_ARGS=(--tsc-freq-hz "$COLOCATION_TSC_FREQ_HZ")
  echo "[colocation-scenario] using COLOCATION_TSC_FREQ_HZ=$COLOCATION_TSC_FREQ_HZ from $source for runner/derive/evaluate"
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
  local -a tsc_cmd=("$HF_CTL_BIN" --socket "$socket_path" tsc-freq)
  if [[ -n "$COLOCATION_HOST_CORES_RESOLVED" ]]; then
    tsc_cmd=(taskset -c "$COLOCATION_HOST_CORES_RESOLVED" "${tsc_cmd[@]}")
  fi
  if ! freq_hz="$("${tsc_cmd[@]}")"; then
    echo "[colocation-scenario] ERROR: failed to query calibrated TSC frequency from fluxion" >&2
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
  local pid="$FLUXION_PID"
  # Drain pending telemetry and its writer before falling back to signals.
  if [[ -S "$FLUXION_SOCKET_PATH" ]] && python3 - "$FLUXION_SOCKET_PATH" <<'PYSHUTDOWN'
import socket
import sys
try:
    connection = socket.socket(socket.AF_UNIX)
    connection.settimeout(2)
    connection.connect(sys.argv[1])
    connection.sendall(b'{"cmd":"shutdown"}\n')
except OSError:
    sys.exit(1)
try:
    # The reply waits behind any teardown already running; delivery is enough.
    connection.recv(4096)
except OSError:
    pass
PYSHUTDOWN
  then
    # Teardown resets each VM's memory before Fluxion exits, which takes
    # seconds for a large guest. A signal in the middle of it leaves the
    # daemon half torn down, so give a delivered shutdown time to finish.
    for _ in $(seq 1 120); do
      [[ -z "$(fluxion_pids_for_socket "$FLUXION_SOCKET_PATH")" ]] && break
      sleep 0.5
    done
    if [[ -n "$(fluxion_pids_for_socket "$FLUXION_SOCKET_PATH")" ]]; then
      echo "[colocation-scenario] WARN: fluxion still running 60 s after shutdown; signalling it" >&2
    fi
  fi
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
    echo "[colocation-scenario] ERROR: $KFLUX_DEVICE did not appear after kflux load" >&2
  else
    echo "[colocation-scenario] ERROR: $KFLUX_DEVICE did not disappear after kflux unload" >&2
  fi
  return 3
}

ensure_kflux_device_access() {
  wait_for_kflux_device 1

  if [[ ! -r "$KFLUX_DEVICE" || ! -w "$KFLUX_DEVICE" ]]; then
    echo "[colocation-scenario] granting current group access to $KFLUX_DEVICE"
    sudo -n chgrp "$(id -g)" "$KFLUX_DEVICE" 2>/dev/null || sudo chgrp "$(id -g)" "$KFLUX_DEVICE"
    sudo -n chmod 660 "$KFLUX_DEVICE" 2>/dev/null || sudo chmod 660 "$KFLUX_DEVICE"
  fi

  if [[ ! -r "$KFLUX_DEVICE" || ! -w "$KFLUX_DEVICE" ]]; then
    echo "[colocation-scenario] ERROR: $KFLUX_DEVICE is not readable/writable by $(id -un)" >&2
    ls -l "$KFLUX_DEVICE" >&2 || true
    return 3
  fi

  if command -v python3 >/dev/null 2>&1; then
    # Production mmap needs CAP_SYS_ADMIN, matching the root daemon launch.
    run_root python3 - "$KFLUX_DEVICE" <<'PY'
import mmap
import os
import sys

path = sys.argv[1]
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
        f"[colocation-scenario] ERROR: mmap preflight of {path} failed: {exc}\n"
        "[colocation-scenario]        Fluxion maps /dev/kflux as root; check the "
        "module load and dmesg.\n"
    )
    sys.exit(3)
finally:
    os.close(fd)
PY
  else
    echo "[colocation-scenario] WARN: python3 missing; skipping /dev/kflux mmap preflight" >&2
  fi
}

# shellcheck disable=SC2317
cleanup() {
  local exit_code=$?
  stop_fluxion
  testbed_stop_clock
  if [[ "$COLOCATION_NET_MODE" == "packet" ]] && ! testbed_is_two_host; then
    run_root ip link del "$COLOCATION_PACKET_HOST_IFACE" >/dev/null 2>&1 || true
  fi
  if [[ "$WE_LOADED_KFLUX" == "1" ]]; then
    if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
      echo "[colocation-scenario] unloading kflux (we loaded it)"
      sudo -n rmmod kflux 2>/dev/null || sudo rmmod kflux || true
    fi
  fi
  if [[ "$exit_code" -ne 0 ]] && [[ -n "$SOCKET_DIR" ]] && [[ -d "$SOCKET_DIR" ]]; then
    local preserve_dir
    preserve_dir="${COLOCATION_FAILURE_ROOT:-${COLOCATION_SUMMARY_ROOT:-${COLOCATION_SNAPSHOT_ROOT:-results/policy-transient}}/failure-telemetry-$(date +%Y%m%dT%H%M%SZ)}"
    mkdir -p "$preserve_dir"
    cp "$SOCKET_DIR"/*.jsonl "$preserve_dir"/ 2>/dev/null || true
    cp "$SOCKET_DIR"/*.log "$preserve_dir"/ 2>/dev/null || true
    cp "$SOCKET_DIR"/*.pid "$preserve_dir"/ 2>/dev/null || true
    echo "[colocation-scenario] preserved failure telemetry: $preserve_dir" >&2
  fi
  rm -rf "$SOCKET_DIR" 2>/dev/null || true
  exit "$exit_code"
}
trap cleanup EXIT

# ── 1. resolve run matrix + core pool ─────────────────────────────────
reject_packet_idle_poll_override "${COLOCATION_GUEST_ENV:-}"

declare -a SNAPSHOT_DIRS=()
declare -a RUN_LABELS=()
declare -a SELECTED_RUNS=()

RUN_MATRIX_RAW="${COLOCATION_RUN_MATRIX:-$DEFAULT_RUN_MATRIX}"
RUN_MATRIX_RAW="${RUN_MATRIX_RAW//,/ }"
read -ra MATRIX_ENTRIES <<<"$RUN_MATRIX_RAW"

COLOCATION_RUN_FILTER_NORMALIZED="${COLOCATION_RUN_FILTER:-}"
COLOCATION_RUN_FILTER_NORMALIZED="${COLOCATION_RUN_FILTER_NORMALIZED/:/-}"
for entry in "${MATRIX_ENTRIES[@]}"; do
  [[ -n "$entry" ]] || continue
  if [[ "$entry" != *:* ]]; then
    echo "[colocation-scenario] ERROR: invalid COLOCATION_RUN_MATRIX entry '$entry' (expected actuation:pattern)" >&2
    exit 2
  fi
  label="${entry/:/-}"
  if [[ -z "$COLOCATION_RUN_FILTER_NORMALIZED" || "$label" == "$COLOCATION_RUN_FILTER_NORMALIZED" ]]; then
    SELECTED_RUNS+=("$entry")
  fi
done
if [[ "${#SELECTED_RUNS[@]}" -eq 0 ]]; then
  echo "[colocation-scenario] ERROR: COLOCATION_RUN_FILTER=${COLOCATION_RUN_FILTER:-} matched no matrix cell" >&2
  echo "[colocation-scenario]        configured cells: ${RUN_MATRIX_RAW}" >&2
  exit 2
fi
TOTAL_RUNS="${#SELECTED_RUNS[@]}"

NEEDS_KFLUX=0
for entry in "${SELECTED_RUNS[@]}"; do
  IFS=: read -r actuation _lc_pattern <<<"$entry"
  if [[ "$actuation" == "kflux" ]]; then
    NEEDS_KFLUX=1
  fi
done

if [[ -n "${COLOCATION_ALLOWED_CORES:-}" ]]; then
  FLUXION_ALLOWED_CORES="$COLOCATION_ALLOWED_CORES"
elif [[ "$COLOCATION_CORE_POLICY" == "bounded" ]]; then
  if testbed_has_server_cpus; then
    FLUXION_ALLOWED_CORES="$(testbed_server_cpus "0-$((COLOCATION_BOUNDED_CORES - 1))")"
  else
    online_cores="$(cat /sys/devices/system/cpu/online 2>/dev/null || echo "0")"
    FLUXION_ALLOWED_CORES="$(first_n_online_cores "$online_cores" "$COLOCATION_BOUNDED_CORES")"
  fi
fi
if [[ -n "$FLUXION_ALLOWED_CORES" ]]; then
  FLUXION_SERVICE_CORES="$(derive_fluxion_service_cores "$FLUXION_ALLOWED_CORES")"
  COLOCATION_HOST_CORES_RESOLVED="$(resolve_host_affinity_cores "$FLUXION_ALLOWED_CORES" "$FLUXION_SERVICE_CORES")"
  note "using Fluxion allowed cores=${FLUXION_ALLOWED_CORES}"
  if [[ -n "$FLUXION_SERVICE_CORES" ]]; then
    note "using Fluxion service/helper launch cores=${FLUXION_SERVICE_CORES}"
  fi
  if [[ -n "$COLOCATION_HOST_CORES_RESOLVED" ]]; then
    note "using host workload/helper cores=${COLOCATION_HOST_CORES_RESOLVED}"
  fi
else
  note "using host-wide Fluxion core pool"
fi

if [[ -n "$COLOCATION_SUMMARY_ROOT" ]]; then
  mkdir -p "$COLOCATION_SUMMARY_ROOT"
  cat >"${COLOCATION_SUMMARY_ROOT}/colocation-metadata.env" <<EOF
variant=${VARIANT}
scenario_config=${CONFIG}
scenario_name=${SCENARIO_NAME}
runner_scenario_name=${RUNNER_SCENARIO_NAME}
run_matrix=${RUN_MATRIX_RAW}
run_filter=${COLOCATION_RUN_FILTER:-}
net_mode=${COLOCATION_NET_MODE}
packet_host_iface=${COLOCATION_PACKET_HOST_IFACE}
packet_dpdk_iface=${COLOCATION_PACKET_DPDK_IFACE}
packet_host_cidr=${COLOCATION_PACKET_HOST_CIDR}
packet_base_octet=${COLOCATION_PACKET_BASE_OCTET}
core_policy=${COLOCATION_CORE_POLICY}
bounded_cores=${COLOCATION_BOUNDED_CORES}
fluxion_allowed_cores=${FLUXION_ALLOWED_CORES}
fluxion_service_cores=${FLUXION_SERVICE_CORES}
host_affinity_cores=${COLOCATION_HOST_CORES_RESOLVED}
snapshot_root=${COLOCATION_SNAPSHOT_ROOT}
tpch_q1_bin=${TPCH_Q1_CONTINUOUS_BIN}
kflux_build=production
skip_evaluate=${COLOCATION_SKIP_EVALUATE}
skip_build=${COLOCATION_SKIP_BUILD}
guest_env_override=${COLOCATION_GUEST_ENV:-}
fluxion_poll_us=${FLUXION_POLL_US:-}
fluxion_min_hold_us=${FLUXION_MIN_HOLD_US:-}
fluxion_cooldown_ms=${FLUXION_COOLDOWN_MS:-}
needs_webserver_guest=${NEEDS_WEBSERVER_GUEST}
needs_x264_guest=${NEEDS_X264_GUEST}
needs_tpch_lc_guest=${NEEDS_TPCH_LC_GUEST}
EOF
  testbed_metadata >>"${COLOCATION_SUMMARY_ROOT}/colocation-metadata.env"
fi
if testbed_is_two_host; then
  # The runner writes its snapshots from the client.
  mkdir -p "${COLOCATION_SNAPSHOT_ROOT:-$RUNNER_SNAPSHOT_ROOT}"
  testbed_preflight_fluxion "$COLOCATION_PACKET_HOST_CIDR" "10.77.0.${COLOCATION_PACKET_BASE_OCTET}" \
    "${COLOCATION_SNAPSHOT_ROOT:-$RUNNER_SNAPSHOT_ROOT}"
fi

# ── 2. ensure kflux is loaded when selected ───────────────────────────
if [[ "$NEEDS_KFLUX" == "1" ]]; then
  if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    scripts/kflux-require-production.sh --loaded "$KFLUX_KO" || exit 3
    echo "[colocation-scenario] production kflux already loaded — preserving"
  else
    if [[ "$COLOCATION_SKIP_BUILD" == "0" ]]; then
      if [[ -f "$KFLUX_KO" ]] && ! scripts/kflux-require-production.sh "$KFLUX_KO" 2>/dev/null; then
        echo "[colocation-scenario] replacing TEST_MODE kflux build"
        make -C hyperflux/kflux clean >/dev/null
      fi
      echo "[colocation-scenario] building production kflux module..."
      make -C hyperflux/kflux >/dev/null
    fi
    if [[ ! -f "$KFLUX_KO" ]]; then
      echo "[colocation-scenario] ERROR: kflux module not built at $KFLUX_KO" >&2
      echo "[colocation-scenario]        run \`just build-kflux\` first." >&2
      exit 3
    fi
    scripts/kflux-require-production.sh "$KFLUX_KO" || exit 3
    echo "[colocation-scenario] loading kflux ($KFLUX_KO) — sudo required"
    if sudo -n insmod "$KFLUX_KO" 2>/dev/null || sudo insmod "$KFLUX_KO"; then
      WE_LOADED_KFLUX=1
    else
      echo "[colocation-scenario] ERROR: failed to load kflux module" >&2
      exit 3
    fi
  fi
  ensure_kflux_device_access
fi

# ── 3. build host binaries + pre-build guest ELFs ─────────────────────
if [[ "$COLOCATION_SKIP_BUILD" == "1" ]]; then
  echo "[colocation-scenario] skipping repeated host/guest builds (COLOCATION_SKIP_BUILD=1)"
else
  echo "[colocation-scenario] building fluxion daemon + hf-ctl (release)..."
fi
if testbed_is_two_host; then
  PKG_CONFIG_PATH_FOR_DPDK="$(testbed_dpdk_pkg_config_path)"
else
  PKG_CONFIG_PATH_FOR_DPDK="$(resolve_dpdk_pkg_config_path)"
fi
export PKG_CONFIG_PATH="$PKG_CONFIG_PATH_FOR_DPDK"
DPDK_LIB_DIR="$(PKG_CONFIG_PATH="$PKG_CONFIG_PATH" pkg-config --variable=libdir libdpdk || true)"
if [[ -n "$DPDK_LIB_DIR" ]]; then
  export LD_LIBRARY_PATH="${DPDK_LIB_DIR}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi
setup_packet_links
if [[ "$COLOCATION_SKIP_BUILD" == "0" ]]; then
  ( cd hyperflux && PKG_CONFIG_PATH="$PKG_CONFIG_PATH" cargo build --release -p fluxion --features dpdk-net ) >/dev/null
  ( cd hyperflux && cargo build --release -p hf-ctl ) >/dev/null

  echo "[colocation-scenario] building colocation-runner + colocation-evaluate (release)..."
  cargo build --manifest-path eval/scenarios/Cargo.toml --release >/dev/null

  echo "[colocation-scenario] pre-building guest ELFs via hyperflux-vmm build.rs cascade..."
  ( cd hyperflux && cargo test -p hyperflux-vmm --no-run --tests ) >/dev/null

  echo "[colocation-scenario] building selected TPC-H Q1 guest ELF ($TPCH_Q1_CONTINUOUS_BIN)..."
  ( cd hyperflux/hyperflux-guest-apps && \
    cargo build --release -p tpch_q1 --bin "$TPCH_Q1_CONTINUOUS_BIN" --target x86_64-unknown-none ) >/dev/null

  if [[ "$NEEDS_TPCH_LC_GUEST" == "1" && "$TPCH_Q1_CONTINUOUS_BIN" != "tpch_q1" ]]; then
    echo "[colocation-scenario] building TPC-H Q1 LC guest ELF (tpch_q1)..."
    ( cd hyperflux/hyperflux-guest-apps && \
      cargo build --release -p tpch_q1 --bin tpch_q1 --target x86_64-unknown-none ) >/dev/null
  fi

  echo "[colocation-scenario] building HyperFlux-native memcached guest ELF..."
  ( cd hyperflux/apps/memcached_hyperflux && \
    cargo build -p memcached-hyperflux --release --target x86_64-unknown-none ) >/dev/null

  if [[ "$NEEDS_WEBSERVER_GUEST" == "1" ]]; then
    echo "[colocation-scenario] building HyperFlux-native webserver guest ELF + wrk2 driver..."
    ( cd hyperflux/apps/webserver && \
      cargo build -p webserver-hyperflux --release --target x86_64-unknown-none ) >/dev/null
    cargo build --manifest-path eval/webserver/Cargo.toml --release >/dev/null
    eval/webserver/scripts/build-wrk2.sh --build >/dev/null
  fi

  if [[ "$NEEDS_X264_GUEST" == "1" ]]; then
    echo "[colocation-scenario] building HyperFlux-native x264 guest ELF..."
    x264_feature_args=()
    if [[ -n "${X264_HYPERFLUX_FEATURES:-}" ]]; then
      x264_feature_args=(--features "${X264_HYPERFLUX_FEATURES}")
    fi
    ( cd hyperflux/apps/x264 && \
      cargo build -p x264-hyperflux --release --target x86_64-unknown-none "${x264_feature_args[@]}" ) >/dev/null
  fi
fi

if [[ ! -x "$FLUXION_BIN" ]]; then
  echo "[colocation-scenario] ERROR: fluxion binary missing at $FLUXION_BIN" >&2
  exit 3
fi
if [[ ! -x "$HF_CTL_BIN" ]]; then
  echo "[colocation-scenario] ERROR: hf-ctl binary missing at $HF_CTL_BIN" >&2
  exit 3
fi
if [[ ! -x "$RUNNER_BIN" ]]; then
  echo "[colocation-scenario] ERROR: colocation-runner missing at $RUNNER_BIN" >&2
  exit 3
fi
if [[ ! -x "$EVAL_BIN" ]]; then
  echo "[colocation-scenario] ERROR: colocation-evaluate missing at $EVAL_BIN" >&2
  exit 3
fi
if [[ ! -x "$DERIVE_BIN" ]]; then
  echo "[colocation-scenario] ERROR: snapshot-derive missing at $DERIVE_BIN" >&2
  exit 3
fi
testbed_start_clock "$SOCKET_DIR"

# ── 4. run the selected combinations ─────────────────────────────────
# Each run gets its own fluxion instance + dedicated telemetry
# output file. After the runner's snapshot is finalized we concatenate
# fluxion's per-run telemetry into the snapshot's `raw/telemetry.jsonl`
# so the file contains BOTH kinds of records.
run_one() {
  local actuation="$1" lc_pattern="$2"
  local idx="${#SNAPSHOT_DIRS[@]}"
  local label="${actuation}-${lc_pattern}"
  echo
  echo "[colocation-scenario] === run $((idx + 1)) of $TOTAL_RUNS: actuation=$actuation lc_pattern=$lc_pattern ==="

  local run_tag="run${idx}-${label}"
  local socket_path="$SOCKET_DIR/fluxion-${run_tag}.sock"
  local fluxion_log="$SOCKET_DIR/fluxion-${run_tag}.log"
  # Fluxion writes its harvest_event records here; we merge into the
  # snapshot's raw/telemetry.jsonl once the runner exits.
  local fluxion_jsonl="$SOCKET_DIR/fluxion-${run_tag}.jsonl"
  FLUXION_SOCKET_PATH="$socket_path"

  echo "[colocation-scenario] starting fluxion (socket=$socket_path telemetry=$fluxion_jsonl)"
  local -a fluxion_cmd=(
    "$FLUXION_BIN"
    --actuation-backend "$actuation" \
    --socket "$socket_path" \
    --telemetry-output "$fluxion_jsonl"
  )
  if [[ "$(python3 -c 'import json,sys; print(int(json.load(open(sys.argv[1])).get("telemetry", {}).get("emit_runtime_transfers", False)))' "$CONFIG")" == "1" ]]; then
    fluxion_cmd+=(--runtime-transfer-telemetry)
  fi
  if [[ -n "$FLUXION_ALLOWED_CORES" ]]; then
    fluxion_cmd+=(--allowed-cores "$FLUXION_ALLOWED_CORES")
  fi
  if [[ -n "${COLOCATION_CONTROL_CORE:-}" ]]; then
    fluxion_cmd+=(--control-core "$COLOCATION_CONTROL_CORE")
  fi
  if [[ -n "${COLOCATION_DATAPLANE_CORE:-}" ]]; then
    fluxion_cmd+=(--dataplane-core "$COLOCATION_DATAPLANE_CORE")
  fi
  if [[ -n "${COLOCATION_NET_CORE:-}" ]]; then
    fluxion_cmd+=(--net-core "$COLOCATION_NET_CORE")
  fi
  local -a fluxion_net_args=()
  mapfile -t fluxion_net_args < <(testbed_fluxion_net_args "$COLOCATION_PACKET_DPDK_IFACE")
  fluxion_cmd+=("${fluxion_net_args[@]}")
  local -a packet_env=(
    "PKG_CONFIG_PATH=${PKG_CONFIG_PATH:-}"
    "LD_LIBRARY_PATH=${LD_LIBRARY_PATH:-}"
  )
  local env_name
  for env_name in \
    RUST_LOG \
    HF_DISABLE_WARM_POOL \
    FLUXION_PACKET_RESIDENCY \
    FLUXION_PACKET_RESIDENCY_HOLD_US \
    FLUXION_RUNTIME_TIMESHARE_PREEMPT \
    FLUXION_RUNTIME_TIMESHARE_PREEMPT_QUANTUM_US \
    FLUXION_PACKET_SAME_CORE_RESUME \
    FLUXION_KVM_SHUTDOWN_PTE_DIAG \
    HF_TPCH_ALLOC_PROFILE \
    HF_TPCH_ALLOC_PROFILE_EVERY \
    HF_TPCH_WAKE_PROFILE \
    FLUXION_FAST_PASS_TIMING \
    FLUXION_POLICY_TIMING \
    FLUXION_POLL_US \
    FLUXION_GRANT_THRESHOLD_NS \
    FLUXION_WARMUP_GRACE_MS \
    FLUXION_MIN_HOLD_US \
    FLUXION_COOLDOWN_MS; do
    if [[ -n "${!env_name:-}" ]]; then
      packet_env+=("${env_name}=${!env_name}")
    fi
  done
  local -a fluxion_launch_cmd=(env "${packet_env[@]}" "${fluxion_cmd[@]}")
  if [[ -n "$FLUXION_SERVICE_CORES" ]]; then
    fluxion_launch_cmd=(taskset -c "$FLUXION_SERVICE_CORES" "${fluxion_launch_cmd[@]}")
  fi
  run_root "${fluxion_launch_cmd[@]}" >"$fluxion_log" 2>&1 &
  FLUXION_PID=$!

  # Wait for the socket to appear (10 s budget).
  local ready=0
  for _ in $(seq 1 100); do
    if [[ -S "$socket_path" ]]; then ready=1; break; fi
    if ! kill -0 "$FLUXION_PID" 2>/dev/null; then
      echo "[colocation-scenario] ERROR: fluxion exited before opening socket. Log:" >&2
      sed 's/^/[fluxion] /' "$fluxion_log" >&2 || true
      return 3
    fi
    sleep 0.1
  done
  if [[ "$ready" != "1" ]]; then
    echo "[colocation-scenario] ERROR: fluxion did not open $socket_path within 10 s" >&2
    sed 's/^/[fluxion] /' "$fluxion_log" >&2 || true
    stop_fluxion
    return 3
  fi
  echo "[colocation-scenario] fluxion ready (PID $FLUXION_PID)"
  ensure_colocation_tsc_freq_from_fluxion "$socket_path"

  local snapshot_search_root="${COLOCATION_SNAPSHOT_ROOT:-$RUNNER_SNAPSHOT_ROOT}"
  local before
  before=$(find_latest_snapshot "$snapshot_search_root" "$RUNNER_SCENARIO_NAME" || true)
  local runner_rc=0
  local -a runner_cmd=(
    "$RUNNER_BIN"
    --config "$CONFIG"
    --actuation "$actuation"
    --lc-pattern "$lc_pattern"
    --fluxion-socket "$socket_path"
    --fluxion-core-policy "$COLOCATION_CORE_POLICY"
  )
  if [[ "$COLOCATION_CORE_POLICY" == "bounded" ]]; then
    runner_cmd+=(--fluxion-bounded-cores "$COLOCATION_BOUNDED_CORES")
  fi
  if [[ -n "$FLUXION_ALLOWED_CORES" ]]; then
    runner_cmd+=(--fluxion-allowed-cores "$FLUXION_ALLOWED_CORES")
  fi
  if [[ -n "$FLUXION_SERVICE_CORES" ]]; then
    runner_cmd+=(--fluxion-launch-affinity-cores "$FLUXION_SERVICE_CORES")
  fi
  if testbed_is_two_host; then
    runner_cmd+=(--host-affinity-cores "$TESTBED_CLIENT_CORES")
  elif [[ -n "$COLOCATION_HOST_CORES_RESOLVED" ]]; then
    runner_cmd+=(--host-affinity-cores "$COLOCATION_HOST_CORES_RESOLVED")
  fi
  runner_cmd+=(--net-mode packet --packet-net-base-octet "$COLOCATION_PACKET_BASE_OCTET")
  if [[ -n "$COLOCATION_SNAPSHOT_ROOT" ]]; then
    runner_cmd+=(--snapshot-root "$COLOCATION_SNAPSHOT_ROOT")
  fi
  local -a runner_launch_cmd=("${runner_cmd[@]}")
  if [[ -n "$COLOCATION_HOST_CORES_RESOLVED" ]]; then
    runner_launch_cmd=(taskset -c "$COLOCATION_HOST_CORES_RESOLVED" "${runner_launch_cmd[@]}")
  fi
  if testbed_is_two_host; then
    testbed_run_client_runner "$socket_path" "$run_tag" "$COLOCATION_TSC_FREQ_HZ" "${runner_cmd[@]}" \
      || runner_rc=$?
  elif [[ -n "${COLOCATION_TIMEOUT_SECONDS:-}" ]]; then
    TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
      timeout "$COLOCATION_TIMEOUT_SECONDS" "${runner_launch_cmd[@]}" \
      || runner_rc=$?
  else
    TPCH_DATASET_DIR="${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}" \
      "${runner_launch_cmd[@]}" \
      || runner_rc=$?
  fi

  # Stop fluxion BEFORE the merge so its JsonlSink flushes + closes
  # and no stray emit interleaves with our append. stop_fluxion sends
  # a graceful shutdown command before falling back to SIGTERM/SIGKILL.
  stop_fluxion

  local newest
  newest=$(find_latest_snapshot "$snapshot_search_root" "$RUNNER_SCENARIO_NAME" || true)
  if [[ -z "$newest" || "$newest" == "$before" ]]; then
    local failed_dir="${COLOCATION_SUMMARY_ROOT:-$SOCKET_DIR}/failed-${run_tag}"
    mkdir -p "$failed_dir"
    cp "$fluxion_log" "$failed_dir/fluxion.log" 2>/dev/null || true
    cp "$fluxion_jsonl" "$failed_dir/telemetry.jsonl" 2>/dev/null || true
    echo "[colocation-scenario] ERROR: no new snapshot for $label; retained daemon evidence in $failed_dir" >&2
    return 1
  fi

  # Merge fluxion's harvest_event jsonl into the snapshot's
  # telemetry.jsonl so the evaluator sees both record kinds. Files
  # are per-record NDJSON, so a concat-append is sufficient; both
  # writers already emit "\n"-terminated lines.
  local snapshot_telemetry="${newest}/raw/telemetry.jsonl"
  local harvest_count=0
  local allocation_count=0
	  if [[ -s "$fluxion_jsonl" ]]; then
	    harvest_count=$(grep -c '"kind":"harvest_event"' "$fluxion_jsonl" 2>/dev/null || echo 0)
	    allocation_count=$(grep -c '"kind":"allocation_snapshot"' "$fluxion_jsonl" 2>/dev/null || echo 0)
	    cat "$fluxion_jsonl" >> "$snapshot_telemetry"
	  fi
	  echo "[colocation-scenario] $label: merged $harvest_count harvest_event and $allocation_count allocation_snapshot records into $snapshot_telemetry"
	  cp "$fluxion_log" "${newest}/raw/fluxion-${run_tag}.log" 2>/dev/null || true
	  cp "$fluxion_jsonl" "${newest}/raw/fluxion-${run_tag}.jsonl" 2>/dev/null || true

  python3 "$REPO_ROOT/eval/scenarios/scripts/summarize-runtime-transfers.py" \
    "$snapshot_telemetry" --output "${newest}/derived/runtime-transfers.json"
  if [[ "$runner_rc" != "0" ]]; then
    echo "[colocation-scenario] ERROR: colocation-runner exited nonzero ($runner_rc) for $label" >&2
    echo "[colocation-scenario] fluxion log tail for $run_tag:" >&2
    tail -40 "$fluxion_log" 2>/dev/null | sed 's/^/[fluxion] /' >&2 || true
    return 1
  fi

  # Retain evidence before rejecting INCOMPLETE snapshots so the aggregate
  # evaluator gets clean inputs.
  if [[ -f "${newest}/raw/INCOMPLETE" ]]; then
    echo "[colocation-scenario] ERROR: snapshot $newest is marked INCOMPLETE" >&2
    cat "${newest}/raw/INCOMPLETE" >&2 || true
    return 1
  fi

	  # Offline-derive donor_throughput_{pre,during,post},
  # allocation-scaled retained fractions, and post-release recovery
  # anchors from correlated workload_metric + allocation_snapshot records.
  # The evaluator prefers derived/harvest-enriched.jsonl when present, so
  # this pre-pass must run before colocation-evaluate sees the snapshot.
  # Fluxion stays control-plane-only — derivation is offline by design.
  if ! "$DERIVE_BIN" "${COLOCATION_TSC_ARGS[@]}" "${newest%/}"; then
    echo "[colocation-scenario] ERROR: snapshot-derive failed for $label (snapshot ${newest%/})" >&2
    return 1
  fi

  SNAPSHOT_DIRS+=("${newest%/}")
  RUN_LABELS+=("$label")
  echo "[colocation-scenario] $label snapshot: ${newest%/}"
}

for entry in "${SELECTED_RUNS[@]}"; do
  IFS=: read -r actuation lc_pattern <<<"$entry"
  run_one "$actuation" "$lc_pattern"
done

# ── 5. evaluate verdict ───────────────────────────────────────────────
echo
echo "[colocation-scenario] === colocation-evaluate over ${#SNAPSHOT_DIRS[@]} snapshot(s) ==="
for i in "${!SNAPSHOT_DIRS[@]}"; do
  echo "  [$i] ${RUN_LABELS[$i]}: ${SNAPSHOT_DIRS[$i]}"
done

# Single-VM baseline scenarios intentionally have no BE donor. They still need
# the same Fluxion/scenario-runner lifecycle and snapshot layout, but the gate's
# harvest/donor-harm predicates are not meaningful for that cell.
if [[ "$COLOCATION_SKIP_EVALUATE" == "1" ]]; then
  write_summary "$COLOCATION_SUMMARY_ROOT" "${SNAPSHOT_DIRS[@]}"
  echo "[colocation-scenario] colocation evaluation skipped by COLOCATION_SKIP_EVALUATE=1"
  echo "[colocation-scenario] COLOCATION SCENARIO: PASS (colocation skipped)"
  exit 0
fi

# colocation-evaluate exit code drives the overall gate verdict.
eval_rc=0
if [[ "${#SNAPSHOT_DIRS[@]}" -eq 1 ]]; then
  "$EVAL_BIN" "${COLOCATION_TSC_ARGS[@]}" "${SNAPSHOT_DIRS[0]}" || eval_rc=$?
else
  "$EVAL_BIN" "${COLOCATION_TSC_ARGS[@]}" --aggregate "${SNAPSHOT_DIRS[@]}" || eval_rc=$?
fi

write_summary "$COLOCATION_SUMMARY_ROOT" "${SNAPSHOT_DIRS[@]}"

if [[ "$eval_rc" -eq 0 ]]; then
  echo "[colocation-scenario] COLOCATION SCENARIO: PASS"
  exit 0
else
  echo "[colocation-scenario] COLOCATION SCENARIO: FAIL" >&2
  exit "$eval_rc"
fi
