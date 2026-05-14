#!/usr/bin/env bash
# Profile the direct HyperFlux-native memcached benchmark without changing the
# workload path. This wraps run.sh, waits for Fluxion and the driver, then
# captures perf/KVM evidence into the same result directory.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

LOG_PREFIX="[memcached-hyperflux-profile]"
RUN_PID=""

note() {
  echo "${LOG_PREFIX} $*" >&2
}

die() {
  echo "${LOG_PREFIX} ERROR: $*" >&2
  exit 1
}

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo -n "$@"
  fi
}

cleanup() {
  local rc=$?
  if [[ -n "${RUN_PID}" ]] && kill -0 "${RUN_PID}" 2>/dev/null; then
    kill -TERM "${RUN_PID}" 2>/dev/null || true
    wait "${RUN_PID}" 2>/dev/null || true
  fi
  exit "${rc}"
}
trap cleanup EXIT

wait_for_pid() {
  local pattern="$1"
  local label="$2"
  local timeout_s="$3"
  local expected_comm="${4:-}"
  local deadline=$((SECONDS + timeout_s))
  local pid=""
  local candidate=""
  local comm=""

  while (( SECONDS < deadline )); do
    pid=""
    for candidate in $(pgrep -f "${pattern}" || true); do
      if [[ -n "${expected_comm}" ]]; then
        comm="$(cat "/proc/${candidate}/comm" 2>/dev/null || true)"
        [[ "${comm}" == "${expected_comm}" ]] || continue
      fi
      pid="${candidate}"
      break
    done
    if [[ -n "${pid}" ]]; then
      printf '%s\n' "${pid}"
      return 0
    fi
    if [[ -n "${RUN_PID}" ]] && ! kill -0 "${RUN_PID}" 2>/dev/null; then
      die "benchmark exited before ${label} appeared"
    fi
    sleep 0.1
  done

  die "timed out waiting for ${label}"
}

record_thread_snapshot() {
  local pid="$1"
  local out="$2"
  if [[ -e "/proc/${pid}" ]]; then
    ps -T -p "${pid}" -o pid,tid,psr,stat,comm,wchan:32,args >"${out}" || true
  fi
}

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/memcached-hyperflux/profile-deep-$(date -u +%Y%m%dT%H%M%SZ)}"
PROFILE_CAPTURE_SECONDS="${PROFILE_CAPTURE_SECONDS:-8}"
PROFILE_DELAY_SECONDS="${PROFILE_DELAY_SECONDS:-2}"
PERF_FREQ="${PERF_FREQ:-999}"
PERF_STAT_EVENTS="${PERF_STAT_EVENTS:-cycles,instructions,task-clock,context-switches,cpu-migrations,page-faults,kvm:kvm_entry,kvm:kvm_exit,kvm:kvm_pio,kvm:kvm_mmio,syscalls:sys_enter_ioctl,syscalls:sys_enter_sendto,syscalls:sys_enter_sendmsg,net:net_dev_xmit,net:netif_receive_skb}"

export OUT_ROOT
export DURATION="${DURATION:-30}"
export RATE_RPS="${RATE_RPS:-64000}"
export CONNECTIONS="${CONNECTIONS:-8}"
export PIPELINE_WINDOW="${PIPELINE_WINDOW:-1}"
export VM_MAX_CORES="${VM_MAX_CORES:-8}"
export VM_GUARANTEED_CORES="${VM_GUARANTEED_CORES:-8}"
export RUST_LOG="${RUST_LOG:-error}"

mkdir -p "${OUT_ROOT}"

command -v perf >/dev/null || die "perf is required"
run_root perf list "kvm:kvm_entry" >/dev/null 2>&1 \
  || die "sudo perf tracepoint access is required"

note "starting benchmark wrapper in ${OUT_ROOT}"
"${SCRIPT_DIR}/run.sh" >"${OUT_ROOT}/profile-run.stdout" 2>"${OUT_ROOT}/profile-run.stderr" &
RUN_PID=$!
printf '%s\n' "${RUN_PID}" >"${OUT_ROOT}/profile-run.pid"

fluxion_pid="$(wait_for_pid "${OUT_ROOT}/fluxion-telemetry.jsonl" "fluxion" 240 "fluxion")"
printf '%s\n' "${fluxion_pid}" >"${OUT_ROOT}/profile-fluxion.pid"
record_thread_snapshot "${fluxion_pid}" "${OUT_ROOT}/threads-before-driver.txt"

driver_pid="$(wait_for_pid "memcached-driver.*${OUT_ROOT}/driver" "memcached-driver" 240 "memcached-drive")"
printf '%s\n' "${driver_pid}" >"${OUT_ROOT}/profile-driver.pid"
record_thread_snapshot "${fluxion_pid}" "${OUT_ROOT}/threads-at-driver-start.txt"
note "capturing ${PROFILE_CAPTURE_SECONDS}s profile for fluxion=${fluxion_pid}, driver=${driver_pid}"
sleep "${PROFILE_DELAY_SECONDS}"

perf_pids=()

run_root perf stat \
  -a \
  -x, \
  -o "${OUT_ROOT}/perf-stat-system.csv" \
  -e "${PERF_STAT_EVENTS}" \
  -- sleep "${PROFILE_CAPTURE_SECONDS}" \
  >"${OUT_ROOT}/perf-stat-system.stdout" \
  2>"${OUT_ROOT}/perf-stat-system.stderr" &
perf_pids+=("$!")

run_root perf stat \
  -p "${fluxion_pid}" \
  -x, \
  -o "${OUT_ROOT}/perf-stat-fluxion.csv" \
  -e cycles,instructions,task-clock,context-switches,cpu-migrations,page-faults,syscalls:sys_enter_ioctl,syscalls:sys_enter_sendto,syscalls:sys_enter_sendmsg \
  -- sleep "${PROFILE_CAPTURE_SECONDS}" \
  >"${OUT_ROOT}/perf-stat-fluxion.stdout" \
  2>"${OUT_ROOT}/perf-stat-fluxion.stderr" &
perf_pids+=("$!")

run_root perf record \
  -F "${PERF_FREQ}" \
  -g \
  -p "${fluxion_pid}" \
  -o "${OUT_ROOT}/perf-fluxion.data" \
  -- sleep "${PROFILE_CAPTURE_SECONDS}" \
  >"${OUT_ROOT}/perf-record-fluxion.stdout" \
  2>"${OUT_ROOT}/perf-record-fluxion.stderr" &
perf_pids+=("$!")

(
  cd "${OUT_ROOT}"
  run_root perf kvm stat record -a -- sleep "${PROFILE_CAPTURE_SECONDS}" \
    >perf-kvm-record.stdout 2>perf-kvm-record.stderr
) &
perf_pids+=("$!")

for pid in "${perf_pids[@]}"; do
  wait "${pid}" || true
done

record_thread_snapshot "${fluxion_pid}" "${OUT_ROOT}/threads-after-profile.txt"

if [[ -f "${OUT_ROOT}/perf-fluxion.data" ]]; then
  run_root perf report \
    -i "${OUT_ROOT}/perf-fluxion.data" \
    --stdio \
    --sort comm,dso,symbol \
    >"${OUT_ROOT}/perf-fluxion-report.txt" \
    2>"${OUT_ROOT}/perf-fluxion-report.stderr" || true
fi

if [[ -f "${OUT_ROOT}/perf.data.guest" || -f "${OUT_ROOT}/perf.data.kvm" || -f "${OUT_ROOT}/perf.data" ]]; then
  (
    cd "${OUT_ROOT}"
    run_root perf kvm stat report -f --stdio \
      >perf-kvm-stat-report.txt 2>&1 || true
  )
fi

run_root chown -R "$(id -u):$(id -g)" "${OUT_ROOT}" >/dev/null 2>&1 || true

wait "${RUN_PID}"
RUN_PID=""

note "profile result directory: ${OUT_ROOT}"
