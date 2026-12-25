#!/usr/bin/env bash
# Dependency-free unit/dry-run tests for scripts/perf-prep.sh (no bats).
set -uo pipefail

TEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${TEST_DIR}/../perf-prep.sh"

PASSES=0
FAILS=0

assert_eq() { # desc expected actual
  if [[ "$2" == "$3" ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  expected: %q\n  actual:   %q\n' "$1" "$2" "$3"; fi
}
assert_contains() { # desc haystack needle
  if [[ "$2" == *"$3"* ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  needle: %q\n  not in: %q\n' "$1" "$3" "$2"; fi
}

# Sourcing must NOT run main (guard) and must define functions.
# shellcheck source=/dev/null
source "$SCRIPT"

assert_eq "usage is a function" "function" "$(type -t usage)"
assert_contains "usage mentions prepare" "$(usage 2>&1)" "prepare"
assert_contains "usage mentions restore" "$(usage 2>&1)" "restore"

# --- cpulist parsing + hex mask ---
assert_eq "parse_cpulist range+single" "0 1 2 3 8" "$(parse_cpulist '0-3,8')"
assert_eq "parse_cpulist single"       "0"         "$(parse_cpulist '0')"
assert_eq "hexmask node0" "0000ffff,0000ffff" "$(cpulist_to_hexmask '0-15,32-47')"
assert_eq "hexmask node1" "ffff0000,ffff0000" "$(cpulist_to_hexmask '16-31,48-63')"
assert_eq "hexmask cpu0"  "00000001"          "$(cpulist_to_hexmask '0')"

# --- subset + cmdline token ---
cores_subset "10,42" "0-15,32-47" && r=0 || r=1
assert_eq "subset true"  "0" "$r"
cores_subset "10,42" "0-7" && r=0 || r=1
assert_eq "subset false" "1" "$r"
cores_disjoint "10-11" "0-9,12-55" && r=0 || r=1
assert_eq "disjoint true" "0" "$r"
cores_disjoint "10-11" "0-10,12-55" && r=0 || r=1
assert_eq "disjoint false" "1" "$r"

CMD="BOOT_IMAGE=/x ro quiet processor.max_cstate=1 intel_idle.max_cstate=0 isolcpus=10,42"
cmdline_has_token "intel_idle.max_cstate=0" "$CMD" && r=0 || r=1
assert_eq "cmdline token present" "0" "$r"
cmdline_has_token "nosmt" "$CMD" && r=0 || r=1
assert_eq "cmdline token absent"  "1" "$r"

# --- state layer + set_knob/set_sysctl ---
TMPSTATE="$(mktemp -d)"
SELECTOR="$(mktemp)"
trap 'rm -rf "$TMPSTATE" "$SELECTOR"' EXIT
# Consumed by the sourced script's state_init/STATE_FILE (shellcheck can't trace it).
# shellcheck disable=SC2034
PERFPREP_STATE_DIR="$TMPSTATE"

KNOB="$TMPSTATE/governor"
printf 'schedutil' > "$KNOB"

state_init
PERFPREP_DRYRUN=0 set_knob "governor" "$KNOB" "performance"
assert_eq "knob written"        "performance" "$(cat "$KNOB")"
assert_contains "state recorded prior" "$(cat "$TMPSTATE/state.tsv")" $'knob\t'"$KNOB"$'\tschedutil'

printf 'schedutil' > "$KNOB"
out="$(PERFPREP_DRYRUN=1 set_knob "governor" "$KNOB" "performance" 2>&1)"
assert_eq "dry-run no write" "schedutil" "$(cat "$KNOB")"
assert_contains "dry-run prints intent" "$out" "WOULD set governor"

printf 'always [madvise] never' > "$SELECTOR"
state_init
PERFPREP_DRYRUN=0 set_knob "THP selector" "$SELECTOR" "never"
assert_contains "selector records writable prior" "$(cat "$TMPSTATE/state.tsv")" $'knob\t'"$SELECTOR"$'\tmadvise'
PERFPREP_DRYRUN=0 PERFPREP_SYSTEMCTL=fake_systemctl do_restore >/dev/null 2>&1 || true
assert_eq "selector restores selected token" "madvise" "$(cat "$SELECTOR")"

# --- Phase 1 asserts ---
assert_isolcpus_covered "0-7" "0-15,32-47" && r=0 || r=1
assert_eq "isolcpus not covered -> warn(0 rc)" "0" "$r"   # WARN never fails
ISO="$(assert_isolcpus_covered "0-15,32-47" "0-15" 2>&1)"
assert_contains "isolcpus warn text" "$ISO" "isolcpus"

PERFPREP_CMDLINE="processor.max_cstate=1 intel_idle.max_cstate=0" \
  assert_cstates && r=0 || r=1
assert_eq "cstate present -> pass" "0" "$r"

CPUSYS="$TMPSTATE/cpu"; mkdir -p "$CPUSYS"; printf '0-55' > "$CPUSYS/online"
ASSERT_FAILS=0
PERFPREP_CPU_SYSFS="$CPUSYS" MEASURE_CORES="10-11" HOUSEKEEP_CORES="0-9,12-55" assert_topology
assert_eq "generic topology accepted" "0" "$ASSERT_FAILS"
ASSERT_FAILS=0
PERFPREP_CPU_SYSFS="$CPUSYS" MEASURE_CORES="10-11" HOUSEKEEP_CORES="0-10,12-55" assert_topology
assert_eq "overlapping topology rejected" "1" "$ASSERT_FAILS"

# --- Phase 2 scalar knobs (dry-run) ---
# A made-up CPU folder, because virtual machines have no frequency controls.
mkdir -p "$CPUSYS/cpu0/cpufreq" "$CPUSYS/intel_pstate"
printf 'powersave' > "$CPUSYS/cpu0/cpufreq/scaling_governor"
printf '800000' > "$CPUSYS/cpu0/cpufreq/scaling_min_freq"
printf '3000000' > "$CPUSYS/cpu0/cpufreq/scaling_max_freq"
printf '0' > "$CPUSYS/intel_pstate/no_turbo"
out="$(PERFPREP_CPU_SYSFS="$CPUSYS" PERFPREP_DRYRUN=1 FREQ_LOCK=1 THP_MODE=never enforce_scalars 2>&1)"
assert_contains "enforce governor"   "$out" "scaling_governor = performance"
assert_contains "enforce no_turbo"   "$out" "no_turbo = 1"
assert_contains "enforce freq lock"  "$out" "scaling_min_freq = 3000000"
assert_contains "enforce watchdog"   "$out" "nmi_watchdog = 0"
assert_contains "enforce numa_bal"   "$out" "numa_balancing = 0"
assert_contains "enforce thp never"  "$out" "transparent_hugepage/enabled = never"
assert_contains "enforce paranoid"   "$out" "perf_event_paranoid = 1"
assert_contains "cache maintenance defaults on" "$out" "drop_caches=3 and compact_memory=1"

out="$(PERFPREP_DRYRUN=1 DROP_CACHES=0 enforce_scalars 2>&1)"
assert_contains "cache maintenance can be disabled" "$out" "memory compaction disabled"
assert_eq "disabled cache maintenance has no write intent" "" "$(printf '%s' "$out" | grep 'WOULD drop_caches' || true)"

out="$(PERFPREP_DRYRUN=1 FREQ_LOCK=0 enforce_scalars 2>&1)"
assert_eq "no freq lock when disabled" "" "$(printf '%s' "$out" | grep 'scaling_min_freq' || true)"

out="$(PERFPREP_DRYRUN=1 THP_MODE=madvise enforce_scalars 2>&1)"
assert_contains "thp madvise honored" "$out" "transparent_hugepage/enabled = madvise"

# --- IRQ steering + writeback ---
IRQROOT="$(mktemp -d)"; trap 'rm -rf "$TMPSTATE" "$IRQROOT" "$SELECTOR"' EXIT
mkdir -p "$IRQROOT/24" "$IRQROOT/25"
printf '0000ffff,0000ffff' > "$IRQROOT/24/smp_affinity"
printf '00000000,00000003' > "$IRQROOT/25/smp_affinity"
chmod 0444 "$IRQROOT/25/smp_affinity"
printf '00000000,00000000' > "$IRQROOT/default_smp_affinity"
WB="$IRQROOT/wb_cpumask"; printf '0000ffff,0000ffff' > "$WB"

state_init
PERFPREP_DRYRUN=0 PERFPREP_IRQ_DIR="$IRQROOT" PERFPREP_WB_CPUMASK="$WB" \
  HOUSEKEEP_CORES='16-31,48-63' enforce_irqs >/dev/null 2>&1 || true
assert_eq "irq24 steered to node1" "ffff0000,ffff0000" "$(cat "$IRQROOT/24/smp_affinity")"
assert_eq "writeback steered"      "ffff0000,ffff0000" "$(cat "$WB")"
assert_eq "default steered"        "ffff0000,ffff0000" "$(cat "$IRQROOT/default_smp_affinity")"
assert_contains "irq24 prior recorded" "$(cat "$TMPSTATE/state.tsv")" $'irq\t24\t0000ffff,0000ffff'

# --- opt-in --stop-services ---
SC_LOG="$IRQROOT/sc.log"; : > "$SC_LOG"
fake_systemctl() { printf '%s\n' "$*" >> "$SC_LOG"; case "$1" in is-active) return 0;; esac; }
export -f fake_systemctl

state_init
PERFPREP_DRYRUN=0 PERFPREP_SYSTEMCTL=fake_systemctl STOP_SERVICES=1 enforce_services
assert_contains "service snapshot recorded" "$(cat "$TMPSTATE/state.tsv")" $'service\t'
assert_contains "service stopped via systemctl" "$(cat "$SC_LOG")" "stop"

: > "$SC_LOG"; state_init
PERFPREP_SYSTEMCTL=fake_systemctl STOP_SERVICES=0 enforce_services
assert_eq "no service action when disabled" "" "$(cat "$SC_LOG")"

# --- restore ---
state_init
RK="$IRQROOT/gov2"; printf 'performance' > "$RK"
{
  printf 'knob\t%s\tschedutil\n' "$RK"
  printf 'sysctl\tkernel.nmi_watchdog\t1\n'
  printf 'irq\t99\t0000ffff,0000ffff\n'
  printf 'irqbalance\t-\t0\n'
} >> "$TMPSTATE/state.tsv"

out="$(PERFPREP_DRYRUN=1 PERFPREP_IRQ_DIR="$IRQROOT" do_restore 2>&1)"
assert_contains "restore replays knob"    "$out" "$RK"
assert_contains "restore replays sysctl"  "$out" "kernel.nmi_watchdog"
assert_contains "restore replays irq"     "$out" "irq 99"

state_init
printf 'performance' > "$RK"
printf 'knob\t%s\tschedutil\n' "$RK" >> "$TMPSTATE/state.tsv"
PERFPREP_DRYRUN=0 PERFPREP_SYSTEMCTL=fake_systemctl PERFPREP_IRQ_DIR="$IRQROOT" do_restore >/dev/null 2>&1 || true
assert_eq "restore wrote prior knob" "schedutil" "$(cat "$RK")"

# --- parse_args + report + idempotency ---
parse_args --cores 0-7 --housekeeping-cores 8-15 --no-freq-lock --thp madvise --stop-services --no-cache-drop --force --yes
assert_eq "args cores"   "0-7"     "$MEASURE_CORES"
assert_eq "args housekeeping" "8-15" "$HOUSEKEEP_CORES"
assert_eq "args freq"    "0"       "$FREQ_LOCK"
assert_eq "args thp"     "madvise" "$THP_MODE"
assert_eq "args stopsvc" "1"       "$STOP_SERVICES"
assert_eq "args cache drop" "0"    "$DROP_CACHES"
assert_eq "args force"   "1"       "$FORCE"

( parse_args --thp bogus ) 2>/dev/null && r=0 || r=1
assert_eq "bad thp rejected" "1" "$r"

# Consumed by the sourced script's do_report (shellcheck can't trace it).
# shellcheck disable=SC2034
PERFPREP_RESULTS_DIR="$IRQROOT/res"
rpt="$(PERFPREP_SKIP_RDTSC=1 do_report 2>/dev/null)"
assert_contains "report has CPU model" "$rpt" "Model name"
assert_contains "report has governor"  "$rpt" "governor"
assert_eq "report file exists" "1" "$([[ -n "$(ls "$IRQROOT/res"/*.md 2>/dev/null)" ]] && echo 1 || echo 0)"

state_init; printf 'prepared_at=x\n' > "$TMPSTATE/meta.env"
( FORCE=0 PERFPREP_DRYRUN=1 PERFPREP_SKIP_RDTSC=1 do_prepare ) 2>/dev/null && r=0 || r=1
assert_eq "prepare refuses without --force" "1" "$r"

printf '\n%d passed, %d failed\n' "$PASSES" "$FAILS"
[[ "$FAILS" -eq 0 ]]
