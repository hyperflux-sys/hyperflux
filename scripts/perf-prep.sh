#!/usr/bin/env bash
# perf-prep.sh — Prepare this host for controlled performance measurement.
#
# Subcommands: prepare (default) | check | restore | report
#
# `set -e` is enabled only on the execution path (bottom guard) so the script
# can be sourced by the test harness without aborting on the first non-zero.
#
# SC2034: the config block below is this script's declared knob surface; some
# globals are consumed only by functions/flags added further down the file.
# shellcheck disable=SC2034
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# --- env-overridable config (production defaults) ---------------------------
PERFPREP_DRYRUN="${PERFPREP_DRYRUN:-0}"
PERFPREP_STATE_DIR="${PERFPREP_STATE_DIR:-/run/hyperflux-perfprep}"
PERFPREP_RESULTS_DIR="${PERFPREP_RESULTS_DIR:-${REPO_ROOT}/results/perfprep}"
PERFPREP_IRQ_DIR="${PERFPREP_IRQ_DIR:-/proc/irq}"
PERFPREP_WB_CPUMASK="${PERFPREP_WB_CPUMASK:-/sys/bus/workqueue/devices/writeback/cpumask}"
PERFPREP_SYSTEMCTL="${PERFPREP_SYSTEMCTL:-systemctl}"
PERFPREP_SKIP_RDTSC="${PERFPREP_SKIP_RDTSC:-0}"
PERFPREP_VERSION="1"

# Defaults overridable by flags
MEASURE_CORES="0-15,32-47"      # NUMA node0
HOUSEKEEP_CORES="16-31,48-63"   # NUMA node1
FREQ_LOCK=1
THP_MODE="never"
STOP_SERVICES=0
FORCE=0
ASSUME_YES=0

LOG_PREFIX="[perf-prep]"
note() { printf '%s %s\n' "$LOG_PREFIX" "$*" >&2; }
warn() { printf '%s WARN: %s\n' "$LOG_PREFIX" "$*" >&2; }
die()  { printf '%s ERROR: %s\n' "$LOG_PREFIX" "$*" >&2; exit 1; }
pass() { printf '%s PASS: %s\n' "$LOG_PREFIX" "$*" >&2; }
fail() { printf '%s FAIL: %s\n' "$LOG_PREFIX" "$*" >&2; }

# --- pure helpers ----------------------------------------------------------

# parse_cpulist "0-3,8" -> "0 1 2 3 8"
parse_cpulist() {
  local spec="$1" part lo hi i
  local -a parts out=()
  IFS=',' read -r -a parts <<< "$spec"
  for part in "${parts[@]}"; do
    if [[ "$part" == *-* ]]; then
      lo="${part%-*}"; hi="${part#*-}"
      for (( i=lo; i<=hi; i++ )); do out+=("$i"); done
    else
      out+=("$part")
    fi
  done
  printf '%s' "${out[*]}"
}

# cpulist_to_hexmask "16-31,48-63" -> kernel smp_affinity hex (high word first)
cpulist_to_hexmask() {
  local list="$1"
  local -a cpus words
  read -r -a cpus <<< "$(parse_cpulist "$list")"
  local c maxbit=0
  for c in "${cpus[@]}"; do (( c > maxbit )) && maxbit=$c; done
  local i nwords=$(( maxbit / 32 + 1 ))
  for (( i=0; i<nwords; i++ )); do words[i]=0; done
  local w b
  for c in "${cpus[@]}"; do
    w=$(( c / 32 )); b=$(( c % 32 ))
    words[w]=$(( words[w] | (1 << b) ))
  done
  local hex=''
  for (( i=nwords-1; i>=0; i-- )); do
    hex="${hex}$(printf '%08x' "${words[i]}")"
    (( i > 0 )) && hex="${hex},"
  done
  printf '%s' "$hex"
}

# cores_subset SUB SUPER -> 0 if every CPU in SUB is in SUPER
cores_subset() {
  local s sub super
  sub="$(parse_cpulist "$1")"
  super=" $(parse_cpulist "$2") "
  for s in $sub; do
    [[ "$super" == *" $s "* ]] || return 1
  done
  return 0
}

# cmdline_has_token TOKEN [CMDLINE] -> 0 if whole-word TOKEN present
cmdline_has_token() {
  local token="$1"
  local cmdline="${2:-${PERFPREP_CMDLINE:-$(cat /proc/cmdline 2>/dev/null || true)}}"
  [[ " $cmdline " == *" $token "* ]]
}

# --- state snapshot layer --------------------------------------------------

STATE_FILE() { printf '%s/state.tsv' "$PERFPREP_STATE_DIR"; }

state_init() {
  mkdir -p "$PERFPREP_STATE_DIR"
  : > "$(STATE_FILE)"
}

state_record() { # type key value
  printf '%s\t%s\t%s\n' "$1" "$2" "$3" >> "$(STATE_FILE)"
}

# set_knob LABEL PATH VALUE — snapshot prior, then write (dry-run aware)
set_knob() {
  local label="$1" path="$2" value="$3" prior=""
  [[ -r "$path" ]] && prior="$(cat "$path" 2>/dev/null || true)"
  if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
    printf '%s WOULD set %s: %s = %s (prior=%s)\n' "$LOG_PREFIX" "$label" "$path" "$value" "$prior" >&2
    return 0
  fi
  if [[ ! -w "$path" ]]; then warn "skip ${label}: ${path} not writable"; return 0; fi
  state_record "knob" "$path" "$prior"
  if printf '%s' "$value" > "$path" 2>/dev/null; then
    pass "${label} = ${value} (was ${prior})"
  else
    warn "could not set ${label} (${path})"
  fi
}

# set_sysctl LABEL KEY VALUE — snapshot prior, then sysctl -w (dry-run aware)
set_sysctl() {
  local label="$1" key="$2" value="$3" prior=""
  prior="$(sysctl -n "$key" 2>/dev/null || true)"
  if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
    printf '%s WOULD set %s: %s = %s (prior=%s)\n' "$LOG_PREFIX" "$label" "$key" "$value" "$prior" >&2
    return 0
  fi
  state_record "sysctl" "$key" "$prior"
  if sysctl -q -w "${key}=${value}" 2>/dev/null; then
    pass "${label} (${key}) = ${value} (was ${prior})"
  else
    warn "could not set ${label} (${key})"
  fi
}

usage() {
  cat <<'EOF'
Usage:
  scripts/perf-prep.sh [prepare] [options]   Apply measurement tuning (default)
  scripts/perf-prep.sh check                 Audit only (read-only); non-zero on FAIL
  scripts/perf-prep.sh restore               Roll back to the prepare snapshot
  scripts/perf-prep.sh report                Emit current-state report only

Options (prepare):
  --cores LIST     Measurement CPU list (default: 0-15,32-47 = NUMA node0)
  --no-freq-lock   Do not pin scaling_min_freq = scaling_max_freq
  --thp MODE       never (default) | madvise
  --stop-services  Stop+snapshot noisy units (restored on `restore`)
  --force          Overwrite an existing prepare snapshot
  --yes            Non-interactive
  -h, --help       Show this help
EOF
}

main() {
  usage >&2
}

# Run main only when executed, not when sourced (keeps tests side-effect free).
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  set -e
  main "$@"
fi
