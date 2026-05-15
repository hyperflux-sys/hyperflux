#!/usr/bin/env bash
# Measure Cloud Hypervisor CPU hotplug latency through /vm.resize.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC2034 # consumed by sourced hotplug-common.sh helpers
HOTPLUG_LOG_PREFIX="[core-realloc][cloud-hypervisor]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"

CH_PID=""

cleanup() {
  local rc=$?
  if [[ -n "${CH_PID}" ]]; then
    kill "${CH_PID}" >/dev/null 2>&1 || true
    wait "${CH_PID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${API_SOCKET:-}" ]]; then
    rm -f "${API_SOCKET}"
  fi
  exit "${rc}"
}
trap cleanup EXIT

DEFAULT_KERNEL="${REPO_ROOT}/bench/qemu-assets/vmlinuz"
CH_BIN="${CH_BIN:-$(command -v cloud-hypervisor || true)}"
CH_KERNEL="${CH_KERNEL:-${CLOUD_HYPERVISOR_KERNEL:-${DEFAULT_KERNEL}}}"
CH_INITRAMFS="${CH_INITRAMFS:-${SCRIPT_DIR}/target/hotplug-initramfs.cpio.gz}"
CH_REBUILD_INITRAMFS="${CH_REBUILD_INITRAMFS:-1}"

BOOT_VCPUS="${BOOT_VCPUS:-1}"
TARGET_VCPUS="${TARGET_VCPUS:-2}"
MAX_VCPUS="${MAX_VCPUS:-${TARGET_VCPUS}}"
MEMORY_MB="${MEMORY_MB:-256}"
ITERATIONS="${ITERATIONS:-50}"
WARMUP_ITERATIONS="${WARMUP_ITERATIONS:-5}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-30}"
POLL_MS="${POLL_MS:-1}"
GUEST_POLL_US="${GUEST_POLL_US:-1000}"
MEASURE_REMOVE="${MEASURE_REMOVE:-1}"

OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/core-realloc/cloud-hypervisor-$(date -u +%Y%m%dT%H%M%SZ)}"
SERIAL_LOG="${OUT_ROOT}/serial.log"
CH_LOG="${OUT_ROOT}/cloud-hypervisor.log"
CH_STDERR="${OUT_ROOT}/cloud-hypervisor.stderr.log"
API_SOCKET="${OUT_ROOT}/cloud-hypervisor.sock"
SAMPLES_CSV="${OUT_ROOT}/samples.csv"
SUMMARY_CSV="${OUT_ROOT}/summary.csv"

hotplug_require_cmd curl "install curl"
hotplug_require_cmd python3 "install python3"
[[ -n "${CH_BIN}" && -x "${CH_BIN}" ]] || hotplug_die "cloud-hypervisor binary not found; set CH_BIN=/path/to/cloud-hypervisor"
[[ -r "${CH_KERNEL}" ]] || hotplug_die "kernel not readable: ${CH_KERNEL}; set CH_KERNEL to a Linux kernel with ACPI GED CPU hotplug support"
[[ "${BOOT_VCPUS}" =~ ^[0-9]+$ && "${TARGET_VCPUS}" =~ ^[0-9]+$ && "${MAX_VCPUS}" =~ ^[0-9]+$ ]] || hotplug_die "BOOT_VCPUS, TARGET_VCPUS, and MAX_VCPUS must be integers"
(( BOOT_VCPUS >= 1 )) || hotplug_die "BOOT_VCPUS must be >= 1"
(( TARGET_VCPUS >= 1 && TARGET_VCPUS <= MAX_VCPUS )) || hotplug_die "TARGET_VCPUS must be in [1, MAX_VCPUS]"
(( BOOT_VCPUS <= MAX_VCPUS )) || hotplug_die "BOOT_VCPUS must be <= MAX_VCPUS"
(( TARGET_VCPUS != BOOT_VCPUS )) || hotplug_die "TARGET_VCPUS must differ from BOOT_VCPUS"

mkdir -p "${OUT_ROOT}"

if [[ "${CH_REBUILD_INITRAMFS}" == "1" || ! -r "${CH_INITRAMFS}" ]]; then
  hotplug_note "building hotplug observer initramfs"
  CH_INITRAMFS="$("${SCRIPT_DIR}/scripts/build-hotplug-initramfs.sh" "${CH_INITRAMFS}")"
fi
[[ -r "${CH_INITRAMFS}" ]] || hotplug_die "initramfs not readable: ${CH_INITRAMFS}"

write_run_env() {
  {
    printf 'backend=cloud-hypervisor\n'
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'ch_bin=%s\n' "${CH_BIN}"
    printf 'ch_kernel=%s\n' "${CH_KERNEL}"
    printf 'ch_initramfs=%s\n' "${CH_INITRAMFS}"
    printf 'boot_vcpus=%s\n' "${BOOT_VCPUS}"
    printf 'target_vcpus=%s\n' "${TARGET_VCPUS}"
    printf 'max_vcpus=%s\n' "${MAX_VCPUS}"
    printf 'memory_mb=%s\n' "${MEMORY_MB}"
    printf 'iterations=%s\n' "${ITERATIONS}"
    printf 'warmup_iterations=%s\n' "${WARMUP_ITERATIONS}"
    printf 'timeout_seconds=%s\n' "${TIMEOUT_SECONDS}"
    printf 'poll_ms=%s\n' "${POLL_MS}"
    printf 'guest_poll_us=%s\n' "${GUEST_POLL_US}"
    printf 'measure_remove=%s\n' "${MEASURE_REMOVE}"
  } >"${OUT_ROOT}/run.env"
}

api_put_resize() {
  local target="$1"
  curl --silent --show-error --fail \
    --unix-socket "${API_SOCKET}" \
    -X PUT "http://localhost/api/v1/vm.resize" \
    -H "Content-Type: application/json" \
    -d "{\"desired_vcpus\":${target}}" \
    -o /dev/null
}

api_ping_ready() {
  curl --silent --show-error --fail \
    --unix-socket "${API_SOCKET}" \
    -X GET "http://localhost/api/v1/vmm.ping" \
    -o /dev/null
}

wait_for_api() {
  local deadline=$((SECONDS + TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if [[ -S "${API_SOCKET}" ]] && api_ping_ready >/dev/null 2>&1; then
      return 0
    fi
    if [[ -n "${CH_PID}" ]] && ! kill -0 "${CH_PID}" >/dev/null 2>&1; then
      sed 's/^/[cloud-hypervisor-stderr] /' "${CH_STDERR}" >&2 || true
      hotplug_die "cloud-hypervisor exited before API became ready"
    fi
    sleep 0.05
  done
  return 1
}

record_sample() {
  local phase="$1"
  local operation="$2"
  local iteration="$3"
  local from_vcpus="$4"
  local to_vcpus="$5"
  local status="$6"
  local api_ns="${7:-}"
  local guest_visible_ns="${8:-}"
  local total_ns="${9:-}"
  local detail="${10:-}"
  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%q\n' \
    "cloud-hypervisor" "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" \
    "${status}" "${api_ns}" "${guest_visible_ns}" "${total_ns}" "${detail}" >>"${SAMPLES_CSV}"
}

measure_resize() {
  local phase="$1"
  local operation="$2"
  local iteration="$3"
  local from_vcpus="$4"
  local to_vcpus="$5"
  local offset start_ns api_end_ns total_ns guest_visible_ns detail

  offset="$(hotplug_file_size "${SERIAL_LOG}")"
  start_ns="$(hotplug_now_ns)"
  if ! api_put_resize "${to_vcpus}"; then
    total_ns=$(( $(hotplug_now_ns) - start_ns ))
    record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "api_error" "" "" "${total_ns}" "resize failed"
    return 1
  fi
  api_end_ns="$(hotplug_now_ns)"

  if hotplug_wait_for_log_pattern_after_offset "${SERIAL_LOG}" "${offset}" "HF_HOTPLUG_ONLINE count=${to_vcpus}([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}"; then
    guest_visible_ns=$((HOTPLUG_WAIT_FOUND_NS - start_ns))
    total_ns="${guest_visible_ns}"
    detail="${HOTPLUG_WAIT_LINE}"
    record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "ok" "$((api_end_ns - start_ns))" "${guest_visible_ns}" "${total_ns}" "${detail}"
    return 0
  fi

  total_ns=$(( $(hotplug_now_ns) - start_ns ))
  record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "guest_timeout" "$((api_end_ns - start_ns))" "" "${total_ns}" "timed out waiting for guest online count ${to_vcpus}"
  return 1
}

write_run_env
printf 'backend,phase,operation,iteration,from_vcpus,to_vcpus,status,api_ns,guest_visible_ns,total_ns,detail\n' >"${SAMPLES_CSV}"

cmdline="console=ttyS0 panic=1 reboot=k quiet init=/init hf_hotplug_poll_us=${GUEST_POLL_US}"
hotplug_note "starting Cloud Hypervisor (${BOOT_VCPUS}->${TARGET_VCPUS}, max=${MAX_VCPUS})"
"${CH_BIN}" \
  --kernel "${CH_KERNEL}" \
  --initramfs "${CH_INITRAMFS}" \
  --cmdline "${cmdline}" \
  --cpus "boot=${BOOT_VCPUS},max=${MAX_VCPUS}" \
  --memory "size=${MEMORY_MB}M" \
  --serial "file=${SERIAL_LOG}" \
  --console off \
  --rng "src=/dev/urandom" \
  --api-socket "path=${API_SOCKET}" \
  --log-file "${CH_LOG}" \
  >"${OUT_ROOT}/cloud-hypervisor.stdout.log" \
  2>"${CH_STDERR}" &
CH_PID="$!"

wait_for_api || hotplug_die "timed out waiting for Cloud Hypervisor API socket"
hotplug_wait_for_log_pattern_after_offset "${SERIAL_LOG}" 0 "HF_HOTPLUG_READY" "${TIMEOUT_SECONDS}" "${POLL_MS}" || hotplug_die "timed out waiting for guest observer"
hotplug_wait_for_log_pattern_after_offset "${SERIAL_LOG}" 0 "HF_HOTPLUG_ONLINE count=${BOOT_VCPUS}([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}" || hotplug_die "guest did not report initial online CPU count ${BOOT_VCPUS}"

total_iterations=$((WARMUP_ITERATIONS + ITERATIONS))
for iteration in $(seq 1 "${total_iterations}"); do
  phase="measure"
  if (( iteration <= WARMUP_ITERATIONS )); then
    phase="warmup"
  fi

  hotplug_note "${phase} iteration ${iteration}/${total_iterations}: add ${BOOT_VCPUS}->${TARGET_VCPUS}"
  measure_resize "${phase}" "add" "${iteration}" "${BOOT_VCPUS}" "${TARGET_VCPUS}"

  if [[ "${MEASURE_REMOVE}" == "1" ]]; then
    hotplug_note "${phase} iteration ${iteration}/${total_iterations}: remove ${TARGET_VCPUS}->${BOOT_VCPUS}"
    measure_resize "${phase}" "remove" "${iteration}" "${TARGET_VCPUS}" "${BOOT_VCPUS}"
  else
    api_put_resize "${BOOT_VCPUS}" >/dev/null
    hotplug_wait_for_log_pattern_after_offset "${SERIAL_LOG}" "$(hotplug_file_size "${SERIAL_LOG}")" "HF_HOTPLUG_ONLINE count=${BOOT_VCPUS}([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}" >/dev/null || true
  fi
done

python3 "${SCRIPT_DIR}/scripts/summarize-hotplug.py" "${SAMPLES_CSV}" >"${SUMMARY_CSV}"
hotplug_note "samples: ${SAMPLES_CSV}"
hotplug_note "summary: ${SUMMARY_CSV}"
