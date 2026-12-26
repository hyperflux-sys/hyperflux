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
PERFPREP_CPU_SYSFS="${PERFPREP_CPU_SYSFS:-/sys/devices/system/cpu}"
PERFPREP_SYSTEMCTL="${PERFPREP_SYSTEMCTL:-systemctl}"
PERFPREP_SKIP_RDTSC="${PERFPREP_SKIP_RDTSC:-0}"
PERFPREP_VERSION="1"

# Defaults overridable by flags
MEASURE_CORES="0-15,32-47"      # NUMA node0
HOUSEKEEP_CORES="16-31,48-63"   # NUMA node1
FREQ_LOCK=1
THP_MODE="never"
STOP_SERVICES=0
DROP_CACHES=1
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

# cores_disjoint LEFT RIGHT -> 0 if the two CPU sets do not overlap
cores_disjoint() {
  local cpu left right
  left=" $(parse_cpulist "$1") "
  right=" $(parse_cpulist "$2") "
  for cpu in $left; do
    [[ "$right" == *" $cpu "* ]] && return 1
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
  local label="$1" path="$2" value="$3" prior="" prior_raw=""
  [[ -r "$path" ]] && prior="$(cat "$path" 2>/dev/null || true)"
  prior_raw="$prior"
  # Selector-style sysfs files expose all choices and bracket the active one,
  # for example: "always [madvise] never". Only the selected token is a valid
  # value to write back during restore.
  if [[ "$prior" =~ \[([^][]+)\] ]]; then
    prior="${BASH_REMATCH[1]}"
  fi
  if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
    printf '%s WOULD set %s: %s = %s (prior=%s)\n' "$LOG_PREFIX" "$label" "$path" "$value" "$prior_raw" >&2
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

# --- Phase 1: assert boot invariants (read-only) ---------------------------
ASSERT_FAILS=0

assert_rdtsc() {
  if [[ "$PERFPREP_SKIP_RDTSC" == "1" ]]; then
    warn "RDTSC probe skipped (PERFPREP_SKIP_RDTSC=1)"; return 0
  fi
  local probe="${REPO_ROOT}/hyperflux/scripts/check-rdtsc-exiting.sh"
  if [[ ! -x "$probe" ]]; then
    warn "RDTSC probe not found at ${probe}"; return 0
  fi
  local output status
  output="$(bash "$probe" 2>&1)"
  status=$?
  if [[ "$status" -eq 0 ]]; then
    pass "RDTSC passthrough OK"
  elif [[ "$status" -eq 1 ]]; then
    fail "RDTSC is VMExit-trapped — TSC-based numbers would be meaningless"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
  else
    fail "RDTSC probe could not run; refusing to prepare because TSC quality is unverified"
    while IFS= read -r line; do
      [[ -n "$line" ]] && warn "RDTSC probe: ${line}"
    done <<< "$(tail -n 8 <<< "$output")"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
  fi
}

assert_cstates() {
  if cmdline_has_token "processor.max_cstate=1" && cmdline_has_token "intel_idle.max_cstate=0"; then
    pass "deep C-states disabled via cmdline"
  else
    warn "C-state limits not on cmdline (add processor.max_cstate=1 intel_idle.max_cstate=0)"
  fi
}

# assert_isolcpus_covered MEASURE ISOLCPUS_LIST
assert_isolcpus_covered() {
  local measure="$1" isol="${2:-}"
  if [[ -z "$isol" ]]; then
    warn "isolcpus is empty; measurement cores ${measure} are NOT isolated"
    warn "for hard isolation add to GRUB: isolcpus=${measure} nohz_full=${measure} rcu_nocbs=${measure}"
    return 0
  fi
  if cores_subset "$measure" "$isol"; then
    pass "isolcpus covers measurement cores (${measure})"
  else
    warn "isolcpus=${isol} does NOT cover measurement cores ${measure}"
    warn "for hard isolation add to GRUB: isolcpus=${measure} nohz_full=${measure} rcu_nocbs=${measure}"
  fi
  return 0
}

# Read current isolcpus list from cmdline (empty if unset)
current_isolcpus() {
  local tok
  for tok in ${PERFPREP_CMDLINE:-$(cat /proc/cmdline 2>/dev/null || true)}; do
    [[ "$tok" == isolcpus=* ]] && { printf '%s' "${tok#isolcpus=}"; return 0; }
  done
  printf ''
}

assert_topology() {
  local online
  online="$(cat "${PERFPREP_CPU_SYSFS}/online" 2>/dev/null || true)"
  if [[ -z "$online" ]]; then
    fail "cannot read online CPU list from ${PERFPREP_CPU_SYSFS}/online"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
    return
  fi
  if ! cores_subset "$MEASURE_CORES" "$online"; then
    fail "measurement cores ${MEASURE_CORES} are not a subset of online CPUs ${online}"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
  fi
  if ! cores_subset "$HOUSEKEEP_CORES" "$online"; then
    fail "housekeeping cores ${HOUSEKEEP_CORES} are not a subset of online CPUs ${online}"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
  fi
  if ! cores_disjoint "$MEASURE_CORES" "$HOUSEKEEP_CORES"; then
    fail "measurement cores ${MEASURE_CORES} overlap housekeeping cores ${HOUSEKEEP_CORES}"
    ASSERT_FAILS=$((ASSERT_FAILS+1))
  fi
  if [[ "$ASSERT_FAILS" -eq 0 ]]; then
    pass "CPU sets are online and disjoint (measurement=${MEASURE_CORES}, housekeeping=${HOUSEKEEP_CORES})"
  fi
}

assert_kvm() {
  # /sys/module is authoritative and needs no external tool or PATH entry.
  if [[ -d /sys/module/kvm_intel ]]; then pass "kvm_intel loaded"
  else warn "kvm_intel not loaded"; fi
}

phase_assert() {
  note "Phase 1: asserting boot invariants"
  assert_rdtsc
  assert_cstates
  assert_isolcpus_covered "$MEASURE_CORES" "$(current_isolcpus)"
  assert_topology
  assert_kvm
}

# --- Phase 2: enforce runtime knobs ----------------------------------------
enforce_governor() {
  local cpu gov
  for gov in "${PERFPREP_CPU_SYSFS}"/cpu[0-9]*/cpufreq/scaling_governor; do
    [[ -e "$gov" ]] || continue
    cpu="${gov%/cpufreq/scaling_governor}"; cpu="${cpu##*/cpu}"
    set_knob "governor cpu${cpu}" "$gov" "performance"
  done
}

enforce_turbo() {
  local p="${PERFPREP_CPU_SYSFS}/intel_pstate/no_turbo"
  if [[ -e "$p" ]]; then set_knob "turbo (no_turbo)" "$p" "1"
  else warn "intel_pstate/no_turbo not present"; fi
}

enforce_freq_lock() {
  [[ "$FREQ_LOCK" == "1" ]] || { note "frequency lock disabled (--no-freq-lock)"; return 0; }
  local minf maxf base
  for minf in "${PERFPREP_CPU_SYSFS}"/cpu[0-9]*/cpufreq/scaling_min_freq; do
    [[ -e "$minf" ]] || continue
    base="${minf%/scaling_min_freq}"; maxf="${base}/scaling_max_freq"
    [[ -r "$maxf" ]] || continue
    set_knob "freq lock ${base##*/}" "$minf" "$(cat "$maxf")"
  done
}

enforce_thp() {
  local e=/sys/kernel/mm/transparent_hugepage/enabled
  local d=/sys/kernel/mm/transparent_hugepage/defrag
  [[ -e "$e" ]] && set_knob "transparent_hugepage/enabled" "$e" "$THP_MODE"
  if [[ "$THP_MODE" == "never" && -e "$d" ]]; then
    set_knob "transparent_hugepage/defrag" "$d" "never"
  fi
}

drop_caches_once() {
  if [[ "$DROP_CACHES" != "1" ]]; then
    note "page-cache drop and memory compaction disabled (--no-cache-drop)"
    return 0
  fi
  if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
    note "WOULD drop_caches=3 and compact_memory=1"; return 0
  fi
  sync
  if printf '3' > /proc/sys/vm/drop_caches 2>/dev/null; then pass "dropped page caches"
  else warn "drop_caches failed"; fi
  if printf '1' > /proc/sys/vm/compact_memory 2>/dev/null; then pass "compacted memory"; fi
}

enforce_scalars() {
  note "Phase 2a: enforcing scalar knobs"
  enforce_governor
  enforce_turbo
  enforce_freq_lock
  set_sysctl "NMI watchdog" "kernel.nmi_watchdog" "0"
  set_sysctl "NUMA balancing" "kernel.numa_balancing" "0"
  enforce_thp
  set_sysctl "perf paranoid" "kernel.perf_event_paranoid" "1"
  drop_caches_once
}

enforce_irqs() {
  note "Phase 2b: steering IRQs and writeback to housekeeping cores"
  local mask irqdir irqnum aff prior def
  mask="$(cpulist_to_hexmask "$HOUSEKEEP_CORES")"

  # default affinity for future IRQs
  def="${PERFPREP_IRQ_DIR}/default_smp_affinity"
  if [[ -w "$def" ]]; then
    if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
      note "WOULD set default_smp_affinity = ${mask}"
    else
      state_record "knob" "$def" "$(cat "$def" 2>/dev/null || true)"
      if printf '%s' "$mask" > "$def" 2>/dev/null; then pass "default IRQ affinity -> ${mask}"
      else warn "default_smp_affinity not writable"; fi
    fi
  fi

  # per-IRQ affinity (skip managed/per-CPU IRQs that reject writes)
  for irqdir in "${PERFPREP_IRQ_DIR}"/[0-9]*; do
    aff="${irqdir}/smp_affinity"
    [[ -e "$aff" ]] || continue
    irqnum="${irqdir##*/}"
    if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
      [[ -w "$aff" ]] && note "WOULD steer irq ${irqnum} -> ${mask}"
      continue
    fi
    [[ -w "$aff" ]] || continue
    prior="$(cat "$aff" 2>/dev/null || true)"
    if printf '%s' "$mask" > "$aff" 2>/dev/null; then
      state_record "irq" "$irqnum" "$prior"
    fi
  done
  pass "IRQ steering applied (movable IRQs -> ${HOUSEKEEP_CORES})"

  # writeback workqueue cpumask
  if [[ -w "$PERFPREP_WB_CPUMASK" ]]; then
    set_knob "writeback wq cpumask" "$PERFPREP_WB_CPUMASK" "$mask"
  fi
}

enforce_irqbalance() {
  local was=0
  if "$PERFPREP_SYSTEMCTL" is-active irqbalance >/dev/null 2>&1; then was=1; fi
  if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
    note "WOULD stop+mask irqbalance (was_active=${was})"; return 0
  fi
  state_record "irqbalance" "-" "$was"
  "$PERFPREP_SYSTEMCTL" stop irqbalance >/dev/null 2>&1 || true
  "$PERFPREP_SYSTEMCTL" mask irqbalance >/dev/null 2>&1 || true
  pass "irqbalance stopped and masked (was_active=${was})"
}

PERFPREP_NOISY_UNITS=(unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer snapd.refresh.timer man-db.timer)

enforce_services() {
  [[ "$STOP_SERVICES" == "1" ]] || return 0
  note "Phase 2c: stopping opt-in noisy services"
  local unit was
  for unit in "${PERFPREP_NOISY_UNITS[@]}"; do
    was=0
    "$PERFPREP_SYSTEMCTL" is-active "$unit" >/dev/null 2>&1 && was=1
    [[ "$was" == "1" ]] || continue
    if [[ "$PERFPREP_DRYRUN" == "1" ]]; then note "WOULD stop ${unit}"; continue; fi
    state_record "service" "$unit" "$was"
    "$PERFPREP_SYSTEMCTL" stop "$unit" >/dev/null 2>&1 || true
    pass "stopped ${unit}"
  done
}

# --- restore ---------------------------------------------------------------
do_restore() {
  local sf; sf="$(STATE_FILE)"
  [[ -f "$sf" ]] || die "no snapshot at ${sf}; nothing to restore"
  note "restoring from ${sf}"
  # Replay LIFO so later changes are undone before earlier ones.
  local -a lines=()
  mapfile -t lines < "$sf"
  local i type key val aff
  for (( i=${#lines[@]}-1; i>=0; i-- )); do
    IFS=$'\t' read -r type key val <<< "${lines[i]}"
    [[ -n "${type:-}" ]] || continue
    case "$type" in
      knob)
        if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
          note "WOULD restore knob ${key} = ${val}"
        elif [[ -w "$key" ]]; then
          printf '%s' "$val" > "$key" 2>/dev/null || warn "cannot restore ${key}"
        else
          warn "cannot restore ${key} (not writable)"
        fi ;;
      sysctl)
        if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
          note "WOULD restore sysctl ${key} = ${val}"
        else
          sysctl -q -w "${key}=${val}" 2>/dev/null || warn "cannot restore sysctl ${key}"
        fi ;;
      irq)
        aff="${PERFPREP_IRQ_DIR}/${key}/smp_affinity"
        if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
          note "WOULD restore irq ${key} = ${val}"
        elif [[ -w "$aff" ]]; then
          printf '%s' "$val" > "$aff" 2>/dev/null || true
        fi ;;
      service)
        if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
          note "WOULD restart ${key} (was_active=${val})"
        elif [[ "$val" == "1" ]]; then
          "$PERFPREP_SYSTEMCTL" start "$key" >/dev/null 2>&1 || true
        fi ;;
      irqbalance)
        if [[ "$PERFPREP_DRYRUN" == "1" ]]; then
          note "WOULD unmask irqbalance (was_active=${val})"
        else
          "$PERFPREP_SYSTEMCTL" unmask irqbalance >/dev/null 2>&1 || true
          if [[ "$val" == "1" ]]; then "$PERFPREP_SYSTEMCTL" start irqbalance >/dev/null 2>&1 || true; fi
        fi ;;
    esac
  done
  if [[ "$PERFPREP_DRYRUN" != "1" ]]; then
    rm -rf "$PERFPREP_STATE_DIR"
    pass "restore complete; snapshot cleared"
  fi
}

# --- Phase 3: report -------------------------------------------------------
do_report() {
  mkdir -p "$PERFPREP_RESULTS_DIR"
  local stamp; stamp="$(date -u +%Y%m%dT%H%M%SZ)"
  local report_path="${PERFPREP_RESULTS_DIR}/${stamp}.md"
  local rdtsc="(skipped)"
  if [[ "$PERFPREP_SKIP_RDTSC" != "1" ]]; then
    rdtsc="$(bash "${REPO_ROOT}/hyperflux/scripts/check-rdtsc-exiting.sh" 2>&1 | tail -n1 || true)"
  fi
  {
    printf '# perf-prep machine state — %s\n\n' "$stamp"
    printf -- '- Git commit: %s\n' "$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"
    printf -- '- Kernel: %s\n' "$(uname -r)"
    printf -- '- %s\n' "$(lscpu 2>/dev/null | awk '/Model name/ && !n++ {gsub(/  +/, " "); print}')"
    printf -- '- Microcode: %s\n' "$(grep -m1 microcode /proc/cpuinfo 2>/dev/null | awk '{print $3}')"
    printf -- '- governor(cpu0): %s\n' "$(cat "${PERFPREP_CPU_SYSFS}/cpu0/cpufreq/scaling_governor" 2>/dev/null)"
    printf -- '- no_turbo: %s\n' "$(cat "${PERFPREP_CPU_SYSFS}/intel_pstate/no_turbo" 2>/dev/null)"
    printf -- '- SMT: %s\n' "$(cat "${PERFPREP_CPU_SYSFS}/smt/control" 2>/dev/null)"
    printf -- '- NUMA node0: %s | node1: %s\n' "$(cat /sys/devices/system/node/node0/cpulist 2>/dev/null)" "$(cat /sys/devices/system/node/node1/cpulist 2>/dev/null)"
    printf -- '- isolcpus: %s\n' "$(current_isolcpus)"
    printf -- '- THP: %s\n' "$(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null)"
    printf -- '- nmi_watchdog: %s | numa_balancing: %s | perf_event_paranoid: %s\n' \
      "$(sysctl -n kernel.nmi_watchdog 2>/dev/null)" \
      "$(sysctl -n kernel.numa_balancing 2>/dev/null)" \
      "$(sysctl -n kernel.perf_event_paranoid 2>/dev/null)"
    printf -- '- cmdline: %s\n' "$(cat /proc/cmdline 2>/dev/null)"
    printf -- '- RDTSC: %s\n' "$rdtsc"
    printf -- '- measurement cores: %s | housekeeping: %s\n' "$MEASURE_CORES" "$HOUSEKEEP_CORES"
  } | tee "$report_path"
  note "report written to ${report_path}"
}

# --- subcommand drivers ----------------------------------------------------
do_check() {
  ASSERT_FAILS=0
  phase_assert
  do_report >/dev/null
  if [[ "$ASSERT_FAILS" -gt 0 ]]; then die "check FAILED (${ASSERT_FAILS} hard failures)"; fi
  note "check passed (warnings may apply)"
}

do_prepare() {
  if [[ -f "${PERFPREP_STATE_DIR}/meta.env" && "$FORCE" != "1" ]]; then
    die "snapshot already exists at ${PERFPREP_STATE_DIR}; run 'restore' first or pass --force"
  fi
  ASSERT_FAILS=0
  phase_assert
  [[ "$ASSERT_FAILS" -eq 0 ]] || die "boot-invariant FAIL; aborting before mutation"
  if [[ "$PERFPREP_DRYRUN" != "1" && "$ASSUME_YES" != "1" ]]; then
    note "About to apply measurement tuning to cores ${MEASURE_CORES}. Continue? [y/N]"
    local reply=""
    read -r reply || true
    [[ "$reply" =~ ^[Yy] ]] || die "aborted by user"
  fi
  # Only persist a snapshot for a real run; a dry-run must not create state
  # that would later make a real prepare refuse ("snapshot already exists").
  if [[ "$PERFPREP_DRYRUN" != "1" ]]; then
    state_init
    {
      printf 'prepared_at=%s\n' "$(date -u +%Y%m%dT%H%M%SZ)"
      printf 'measurement_cores=%s\n' "$MEASURE_CORES"
      printf 'housekeeping_cores=%s\n' "$HOUSEKEEP_CORES"
      printf 'version=%s\n' "$PERFPREP_VERSION"
    } > "${PERFPREP_STATE_DIR}/meta.env"
  fi
  enforce_scalars
  enforce_irqs
  enforce_irqbalance
  enforce_services
  do_report
  note "prepare complete; restore with: scripts/perf-prep.sh restore"
}

parse_args() {
  while [[ "$#" -gt 0 ]]; do
    case "$1" in
      --cores) MEASURE_CORES="$2"; shift 2 ;;
      --housekeeping-cores) HOUSEKEEP_CORES="$2"; shift 2 ;;
      --no-freq-lock) FREQ_LOCK=0; shift ;;
      --thp) case "$2" in never|madvise) THP_MODE="$2";; *) die "--thp must be never|madvise";; esac; shift 2 ;;
      --stop-services) STOP_SERVICES=1; shift ;;
      --no-cache-drop) DROP_CACHES=0; shift ;;
      --force) FORCE=1; shift ;;
      --yes) ASSUME_YES=1; shift ;;
      -h|--help) usage; exit 0 ;;
      *) die "unknown option '$1' (see --help)" ;;
    esac
  done
}

require_root_or_reexec() {
  [[ "$PERFPREP_DRYRUN" == "1" ]] && return 0
  [[ "$(id -u)" -eq 0 ]] && return 0
  note "re-executing under sudo"
  exec sudo --preserve-env=PERFPREP_DRYRUN,PERFPREP_STATE_DIR,PERFPREP_RESULTS_DIR,PERFPREP_SKIP_RDTSC "$0" "$@"
}

usage() {
  cat <<'EOF'
Usage:
  scripts/perf-prep.sh [prepare] [options]   Apply measurement tuning (default)
  scripts/perf-prep.sh check                 Audit only (read-only); non-zero on FAIL
  scripts/perf-prep.sh restore               Roll back to the prepare snapshot
  scripts/perf-prep.sh report                Emit current-state report only

Options (prepare):
  --cores LIST              Measurement CPU list (default: 0-15,32-47)
  --housekeeping-cores LIST IRQ/writeback CPU list (default: 16-31,48-63)
  --no-freq-lock   Do not pin scaling_min_freq = scaling_max_freq
  --thp MODE       never (default) | madvise
  --stop-services  Stop+snapshot noisy units (restored on `restore`)
  --no-cache-drop  Skip page-cache drop and whole-host memory compaction
  --force          Overwrite an existing prepare snapshot
  --yes            Non-interactive
  -h, --help       Show this help
EOF
}

main() {
  local sub="prepare"
  if [[ "${1:-}" =~ ^(prepare|check|restore|report)$ ]]; then sub="$1"; shift; fi
  case "$sub" in
    check)   parse_args "$@"; do_check ;;
    report)  parse_args "$@"; do_report ;;
    restore) require_root_or_reexec restore "$@"; do_restore ;;
    prepare) parse_args "$@"; require_root_or_reexec prepare "$@"; do_prepare ;;
  esac
}

# Run main only when executed, not when sourced (keeps tests side-effect free).
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  set -e
  main "$@"
fi
