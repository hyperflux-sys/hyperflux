#!/usr/bin/env bash
# Measure Kata Containers CPU hotplug latency through a container runtime update.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC2034 # consumed by sourced hotplug-common.sh helpers
HOTPLUG_LOG_PREFIX="[core-realloc][kata]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"

LOG_FOLLOW_PID=""
CONTAINER_NAME=""

cleanup() {
  local rc=$?
  stop_observed_container >/dev/null 2>&1 || true
  exit "${rc}"
}
trap cleanup EXIT

KATA_BACKEND_INPUT="${KATA_BACKEND:-}"
KATA_RUNTIME_INPUT="${KATA_RUNTIME:-}"
KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR:-}"
if [[ -z "${KATA_BACKEND_INPUT}" && -n "${KATA_RUNTIME_INPUT}" ]]; then
  case "${KATA_RUNTIME_INPUT}" in
    *kata-rs-qemu.v2)
      KATA_BACKEND_INPUT="qemu"
      KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR_INPUT:-rs}"
      ;;
    *kata-rs-clh.v2|*kata-rs-cloud-hypervisor.v2)
      KATA_BACKEND_INPUT="clh"
      KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR_INPUT:-rs}"
      ;;
    *kata-rs-fc.v2|*kata-rs-firecracker.v2)
      KATA_BACKEND_INPUT="fc"
      KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR_INPUT:-rs}"
      ;;
    *kata-rs-dragonball.v2)
      KATA_BACKEND_INPUT="dragonball"
      KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR_INPUT:-rs}"
      ;;
    *kata-rs-remote.v2)
      KATA_BACKEND_INPUT="remote"
      KATA_RUNTIME_FLAVOR_INPUT="${KATA_RUNTIME_FLAVOR_INPUT:-rs}"
      ;;
    *kata-qemu.v2)
      KATA_BACKEND_INPUT="qemu"
      ;;
    *kata-clh.v2|*kata-cloud-hypervisor.v2)
      KATA_BACKEND_INPUT="clh"
      ;;
    *kata-fc.v2|*kata-firecracker.v2)
      KATA_BACKEND_INPUT="fc"
      ;;
    *kata-stratovirt.v2)
      KATA_BACKEND_INPUT="stratovirt"
      ;;
    *kata-dragonball.v2)
      KATA_BACKEND_INPUT="dragonball"
      ;;
    *kata-remote.v2)
      KATA_BACKEND_INPUT="remote"
      ;;
  esac
fi
KATA_BACKEND_RESOLVED="$(hotplug_kata_normalize_backend "${KATA_BACKEND_INPUT:-qemu}")"
if [[ -z "${KATA_RUNTIME_FLAVOR_INPUT}" ]]; then
  if [[ "${KATA_BACKEND_RESOLVED}" == "dragonball" ]]; then
    KATA_RUNTIME_FLAVOR_INPUT="rs"
  elif [[ "${KATA_RUNTIME_INPUT}" == *kata-rs-* ]]; then
    KATA_RUNTIME_FLAVOR_INPUT="rs"
  else
    KATA_RUNTIME_FLAVOR_INPUT="go"
  fi
fi
KATA_RUNTIME_FLAVOR="$(hotplug_kata_normalize_runtime_flavor "${KATA_RUNTIME_FLAVOR_INPUT}")"
if [[ -z "${KATA_ROOT+x}" ]]; then
  case "${KATA_RUNTIME_FLAVOR}" in
    go)
      KATA_ROOT="/opt/kata"
      ;;
    rs)
      KATA_ROOT="/opt/kata-rs"
      ;;
  esac
fi
KATA_RUNTIME_SUFFIX="$(hotplug_kata_backend_runtime_suffix_for_flavor "${KATA_RUNTIME_FLAVOR}" "${KATA_BACKEND_RESOLVED}")"
KATA_CONFIG_PATH="${KATA_CONFIG_PATH:-${KATA_ROOT}/$(hotplug_kata_backend_config_rel_for_flavor "${KATA_RUNTIME_FLAVOR}" "${KATA_BACKEND_RESOLVED}")}"
KATA_EXPECTED_HYPERVISOR="${KATA_EXPECTED_HYPERVISOR:-$(hotplug_kata_backend_hypervisor "${KATA_BACKEND_RESOLVED}")}"
KATA_RUNTIME="${KATA_RUNTIME:-io.containerd.kata-${KATA_RUNTIME_SUFFIX}.v2}"
KATA_BACKEND_LABEL="$(hotplug_kata_backend_label_for_flavor "${KATA_RUNTIME_FLAVOR}" "${KATA_BACKEND_RESOLVED}")"
KATA_BACKEND_PRETTY="$(hotplug_kata_backend_pretty_for_flavor "${KATA_RUNTIME_FLAVOR}" "${KATA_BACKEND_RESOLVED}")"
case "${KATA_RUNTIME_FLAVOR}" in
  go)
    KATA_SHIM_BIN="${KATA_SHIM_BIN:-${KATA_ROOT}/bin/containerd-shim-kata-v2}"
    ;;
  rs)
    KATA_SHIM_BIN="${KATA_SHIM_BIN:-${KATA_ROOT}/runtime-rs/bin/containerd-shim-kata-v2}"
    ;;
esac
KATA_REQUIRE_DYNAMIC_HOTPLUG="${KATA_REQUIRE_DYNAMIC_HOTPLUG:-1}"
KATA_ALLOW_DRAGONBALL_MOCK_RUNTIME="${KATA_ALLOW_DRAGONBALL_MOCK_RUNTIME:-0}"
KATA_FRONTEND="${KATA_FRONTEND:-auto}"
IMAGE="${IMAGE:-busybox:latest}"
CONTAINER_NAME_BASE="${CONTAINER_NAME:-hf-kata-hotplug-$(id -u)-$$}"
BOOT_CPUS="${BOOT_CPUS:-1}"
TARGET_CPUS="${TARGET_CPUS:-2}"
ITERATIONS="${ITERATIONS:-50}"
WARMUP_ITERATIONS="${WARMUP_ITERATIONS:-5}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-30}"
POLL_MS="${POLL_MS:-1}"
GUEST_POLL_INTERVAL_SECONDS="${GUEST_POLL_INTERVAL_SECONDS:-0.001}"
MEASURE_REMOVE="${MEASURE_REMOVE:-1}"
KATA_GUEST_CPU_OFFSET="${KATA_GUEST_CPU_OFFSET:-auto}"
KATA_SANDBOX_MODE="${KATA_SANDBOX_MODE:-auto}"

case "${KATA_SANDBOX_MODE}" in
  auto)
    if [[ "${KATA_BACKEND_RESOLVED}" == "dragonball" ]]; then
      KATA_SANDBOX_MODE_RESOLVED="fresh"
    else
      KATA_SANDBOX_MODE_RESOLVED="single"
    fi
    ;;
  single|fresh)
    KATA_SANDBOX_MODE_RESOLVED="${KATA_SANDBOX_MODE}"
    ;;
  *)
    hotplug_die "unsupported KATA_SANDBOX_MODE=${KATA_SANDBOX_MODE}; expected auto, single, or fresh"
    ;;
esac

OUT_LABEL="${KATA_BACKEND_LABEL}"
if [[ "${KATA_SANDBOX_MODE_RESOLVED}" == "fresh" ]]; then
  OUT_LABEL="${OUT_LABEL}-fresh"
fi
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/core-realloc/${OUT_LABEL}-$(date -u +%Y%m%dT%H%M%SZ)}"
GUEST_LOG_ROOT="${OUT_ROOT}/guest.log"
RUNTIME_LOG_ROOT="${OUT_ROOT}/runtime.log"
GUEST_LOG="${GUEST_LOG_ROOT}"
RUNTIME_LOG="${RUNTIME_LOG_ROOT}"
SAMPLES_CSV="${OUT_ROOT}/samples.csv"
SUMMARY_CSV="${OUT_ROOT}/summary.csv"
CHILD_RUNS="${OUT_ROOT}/child-runs.txt"

hotplug_require_cmd python3 "install python3"
[[ "${BOOT_CPUS}" =~ ^[0-9]+$ && "${TARGET_CPUS}" =~ ^[0-9]+$ ]] || hotplug_die "BOOT_CPUS and TARGET_CPUS must be integers"
(( BOOT_CPUS >= 1 && TARGET_CPUS >= 1 )) || hotplug_die "BOOT_CPUS and TARGET_CPUS must be >= 1"
(( BOOT_CPUS != TARGET_CPUS )) || hotplug_die "TARGET_CPUS must differ from BOOT_CPUS"
[[ -f "${KATA_CONFIG_PATH}" ]] || hotplug_die "${KATA_BACKEND_PRETTY} config not found at ${KATA_CONFIG_PATH}; run KATA_FULL_ABLATION=1 just bench install-kata, KATA_REFRESH_SHIMS_ONLY=1 just bench install-kata, or install a Kata package with this backend"

KATA_CONFIG_RESOLVED="$(readlink -f "${KATA_CONFIG_PATH}" 2>/dev/null || printf '%s\n' "${KATA_CONFIG_PATH}")"
KATA_CONFIG_HYPERVISOR="$(hotplug_kata_parse_config_hypervisor "${KATA_CONFIG_PATH}")"
[[ "${KATA_CONFIG_HYPERVISOR}" == "${KATA_EXPECTED_HYPERVISOR}" ]] || hotplug_die "Kata config ${KATA_CONFIG_PATH} selects [hypervisor.${KATA_CONFIG_HYPERVISOR:-unknown}], expected [hypervisor.${KATA_EXPECTED_HYPERVISOR}] for backend ${KATA_BACKEND_RESOLVED}"
KATA_STATIC_RESOURCE_MGMT="$(hotplug_kata_parse_static_sandbox_resource_mgmt "${KATA_CONFIG_PATH}")"
if [[ "${KATA_REQUIRE_DYNAMIC_HOTPLUG}" == "1" && "${KATA_STATIC_RESOURCE_MGMT}" != "false" ]]; then
  hotplug_die "Kata backend ${KATA_BACKEND_RESOLVED} is not configured for dynamic CPU hotplug: static_sandbox_resource_mgmt=${KATA_STATIC_RESOURCE_MGMT}. Use qemu/clh or provide a backend config with static_sandbox_resource_mgmt=false."
fi
if [[ "${KATA_BACKEND_RESOLVED}" == "dragonball" && "${KATA_ALLOW_DRAGONBALL_MOCK_RUNTIME}" != "1" ]]; then
  if [[ -f "${KATA_SHIM_BIN}" ]] && grep -a -q "kata-mock-hybrid-vsock.socket" "${KATA_SHIM_BIN}"; then
    hotplug_die "installed Kata shim maps Dragonball to the Go mock hypervisor, not the real Rust-runtime Dragonball VMM. Install a Kata runtime-rs/Dragonball build before running KATA_BACKEND=dragonball."
  fi
fi

case "${KATA_FRONTEND}" in
  auto)
    if command -v docker >/dev/null 2>&1; then
      KATA_FRONTEND_RESOLVED="docker"
    elif command -v nerdctl >/dev/null 2>&1; then
      KATA_FRONTEND_RESOLVED="nerdctl"
    else
      hotplug_die "no supported frontend found; install docker or nerdctl, or set KATA_FRONTEND"
    fi
    ;;
  docker|nerdctl)
    KATA_FRONTEND_RESOLVED="${KATA_FRONTEND}"
    ;;
  *)
    hotplug_die "unsupported KATA_FRONTEND=${KATA_FRONTEND}; expected auto, docker, or nerdctl"
    ;;
esac
hotplug_require_cmd "${KATA_FRONTEND_RESOLVED}" "install ${KATA_FRONTEND_RESOLVED}"

mkdir -p "${OUT_ROOT}"

observer_script="$(cat <<'EOF'
set -eu
count_cpu_list() {
  list="$1"
  count=0
  old_ifs="${IFS}"
  IFS=,
  for part in ${list}; do
    case "${part}" in
      *-*)
        lo="${part%-*}"
        hi="${part#*-}"
        count=$((count + hi - lo + 1))
        ;;
      "")
        ;;
      *)
        count=$((count + 1))
        ;;
    esac
  done
  IFS="${old_ifs}"
  printf '%s\n' "${count}"
}

echo "HF_KATA_READY"
last_online=""
while :; do
  online="$(cat /sys/devices/system/cpu/online 2>/dev/null || printf '0')"
  if [ "${online}" != "${last_online}" ]; then
    count="$(count_cpu_list "${online}")"
    echo "HF_KATA_ONLINE count=${count} online=${online}"
    last_online="${online}"
  fi
  sleep "${HF_KATA_POLL_INTERVAL}" 2>/dev/null || sleep 1
done
EOF
)"

write_run_env() {
  {
    printf 'backend=%s\n' "${KATA_BACKEND_LABEL}"
    printf 'kata_backend=%s\n' "${KATA_BACKEND_RESOLVED}"
    printf 'kata_backend_pretty=%s\n' "${KATA_BACKEND_PRETTY}"
    printf 'kata_runtime_flavor=%s\n' "${KATA_RUNTIME_FLAVOR}"
    printf 'kata_root=%s\n' "${KATA_ROOT}"
    printf 'kata_shim_bin=%s\n' "${KATA_SHIM_BIN}"
    printf 'out_root=%s\n' "${OUT_ROOT}"
    printf 'kata_sandbox_mode=%s\n' "${KATA_SANDBOX_MODE_RESOLVED}"
    printf 'kata_sandbox_mode_input=%s\n' "${KATA_SANDBOX_MODE}"
    printf 'frontend=%s\n' "${KATA_FRONTEND_RESOLVED}"
    printf 'runtime=%s\n' "${KATA_RUNTIME}"
    printf 'runtime_suffix=%s\n' "${KATA_RUNTIME_SUFFIX}"
    printf 'kata_expected_hypervisor=%s\n' "${KATA_EXPECTED_HYPERVISOR}"
    printf 'kata_config_path=%s\n' "${KATA_CONFIG_PATH}"
    printf 'kata_config_resolved=%s\n' "${KATA_CONFIG_RESOLVED}"
    printf 'kata_config_hypervisor=%s\n' "${KATA_CONFIG_HYPERVISOR}"
    printf 'kata_static_sandbox_resource_mgmt=%s\n' "${KATA_STATIC_RESOURCE_MGMT}"
    printf 'kata_require_dynamic_hotplug=%s\n' "${KATA_REQUIRE_DYNAMIC_HOTPLUG}"
    printf 'kata_allow_dragonball_mock_runtime=%s\n' "${KATA_ALLOW_DRAGONBALL_MOCK_RUNTIME}"
    printf 'image=%s\n' "${IMAGE}"
    printf 'container_name_base=%s\n' "${CONTAINER_NAME_BASE}"
    printf 'boot_cpus=%s\n' "${BOOT_CPUS}"
    printf 'target_cpus=%s\n' "${TARGET_CPUS}"
    printf 'iterations=%s\n' "${ITERATIONS}"
    printf 'warmup_iterations=%s\n' "${WARMUP_ITERATIONS}"
    printf 'timeout_seconds=%s\n' "${TIMEOUT_SECONDS}"
    printf 'poll_ms=%s\n' "${POLL_MS}"
    printf 'guest_poll_interval_seconds=%s\n' "${GUEST_POLL_INTERVAL_SECONDS}"
    printf 'measure_remove=%s\n' "${MEASURE_REMOVE}"
    printf 'kata_guest_cpu_offset=%s\n' "${KATA_GUEST_CPU_OFFSET}"
  } >"${OUT_ROOT}/run.env"
}

append_guest_mapping() {
  {
    printf 'initial_guest_online_count=%s\n' "${KATA_INITIAL_GUEST_ONLINE_COUNT}"
    printf 'initial_guest_online_line=%q\n' "${KATA_INITIAL_GUEST_ONLINE_LINE}"
    printf 'kata_guest_cpu_offset_resolved=%s\n' "${KATA_GUEST_CPU_OFFSET_RESOLVED}"
  } >>"${OUT_ROOT}/run.env"
}

write_child_run_env() {
  local child_dir="$1"
  local iteration="$2"
  local phase="$3"

  {
    printf 'parent_out_root=%s\n' "${OUT_ROOT}"
    printf 'iteration=%s\n' "${iteration}"
    printf 'phase=%s\n' "${phase}"
    printf 'container_name=%s\n' "${CONTAINER_NAME}"
    printf 'guest_log=%s\n' "${GUEST_LOG}"
    printf 'runtime_log=%s\n' "${RUNTIME_LOG}"
    printf 'initial_guest_online_count=%s\n' "${KATA_INITIAL_GUEST_ONLINE_COUNT}"
    printf 'initial_guest_online_line=%q\n' "${KATA_INITIAL_GUEST_ONLINE_LINE}"
    printf 'kata_guest_cpu_offset_resolved=%s\n' "${KATA_GUEST_CPU_OFFSET_RESOLVED}"
  } >"${child_dir}/run.env"
}

runtime_start() {
  case "${KATA_FRONTEND_RESOLVED}" in
    docker)
      docker run -d \
        --runtime "${KATA_RUNTIME}" \
        --name "${CONTAINER_NAME}" \
        --cpus "${BOOT_CPUS}" \
        --env "HF_KATA_POLL_INTERVAL=${GUEST_POLL_INTERVAL_SECONDS}" \
        "${IMAGE}" sh -c "${observer_script}" >>"${RUNTIME_LOG}" 2>&1
      ;;
    nerdctl)
      nerdctl run -d \
        --runtime "${KATA_RUNTIME}" \
        --name "${CONTAINER_NAME}" \
        --cpus "${BOOT_CPUS}" \
        --env "HF_KATA_POLL_INTERVAL=${GUEST_POLL_INTERVAL_SECONDS}" \
        "${IMAGE}" sh -c "${observer_script}" >>"${RUNTIME_LOG}" 2>&1
      ;;
  esac
}

runtime_logs_follow() {
  case "${KATA_FRONTEND_RESOLVED}" in
    docker)
      docker logs -f "${CONTAINER_NAME}"
      ;;
    nerdctl)
      nerdctl logs -f "${CONTAINER_NAME}"
      ;;
  esac
}

runtime_update_cpus() {
  local target="$1"
  if [[ -n "${KATA_UPDATE_CMD:-}" ]]; then
    env TARGET_CPUS="${target}" CONTAINER_NAME="${CONTAINER_NAME}" bash -c "${KATA_UPDATE_CMD}" >>"${RUNTIME_LOG}" 2>&1
    return
  fi

  case "${KATA_FRONTEND_RESOLVED}" in
    docker)
      docker update --cpus "${target}" "${CONTAINER_NAME}" >>"${RUNTIME_LOG}" 2>&1
      ;;
    nerdctl)
      nerdctl update --cpus "${target}" "${CONTAINER_NAME}" >>"${RUNTIME_LOG}" 2>&1
      ;;
  esac
}

stop_log_follow() {
  if [[ -n "${LOG_FOLLOW_PID}" ]]; then
    kill "${LOG_FOLLOW_PID}" >/dev/null 2>&1 || true
    wait "${LOG_FOLLOW_PID}" >/dev/null 2>&1 || true
    LOG_FOLLOW_PID=""
  fi
}

runtime_remove_container() {
  [[ -n "${CONTAINER_NAME:-}" ]] || return 0
  case "${KATA_FRONTEND_RESOLVED:-}" in
    docker)
      docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
      ;;
    nerdctl)
      nerdctl rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
      ;;
  esac
  CONTAINER_NAME=""
}

stop_observed_container() {
  stop_log_follow
  runtime_remove_container
}

resolve_guest_mapping() {
  local current_offset

  hotplug_wait_for_log_pattern_after_offset "${GUEST_LOG}" 0 "HF_KATA_READY" "${TIMEOUT_SECONDS}" "${POLL_MS}" || hotplug_die "timed out waiting for Kata guest observer"
  hotplug_wait_for_log_pattern_after_offset "${GUEST_LOG}" 0 "HF_KATA_ONLINE count=[0-9]+([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}" || hotplug_die "guest did not report initial online CPU count"
  KATA_INITIAL_GUEST_ONLINE_LINE="${HOTPLUG_WAIT_LINE}"
  KATA_INITIAL_GUEST_ONLINE_COUNT="$(printf '%s\n' "${KATA_INITIAL_GUEST_ONLINE_LINE}" | sed -E 's/.*count=([0-9]+).*/\1/')"
  [[ "${KATA_INITIAL_GUEST_ONLINE_COUNT}" =~ ^[0-9]+$ ]] || hotplug_die "could not parse initial guest online CPU count from: ${KATA_INITIAL_GUEST_ONLINE_LINE}"

  if [[ "${KATA_GUEST_CPU_OFFSET}" == "auto" ]]; then
    current_offset=$((KATA_INITIAL_GUEST_ONLINE_COUNT - BOOT_CPUS))
    if [[ -n "${KATA_GUEST_CPU_OFFSET_RESOLVED+x}" && "${KATA_GUEST_CPU_OFFSET_RESOLVED}" != "${current_offset}" ]]; then
      hotplug_die "guest online count offset changed from ${KATA_GUEST_CPU_OFFSET_RESOLVED} to ${current_offset}"
    fi
    KATA_GUEST_CPU_OFFSET_RESOLVED="${current_offset}"
  else
    [[ "${KATA_GUEST_CPU_OFFSET}" =~ ^-?[0-9]+$ ]] || hotplug_die "KATA_GUEST_CPU_OFFSET must be an integer or auto"
    KATA_GUEST_CPU_OFFSET_RESOLVED="${KATA_GUEST_CPU_OFFSET}"
  fi

  (( KATA_GUEST_CPU_OFFSET_RESOLVED >= 0 )) || hotplug_die "guest online count ${KATA_INITIAL_GUEST_ONLINE_COUNT} is below requested BOOT_CPUS=${BOOT_CPUS}"
  if (( BOOT_CPUS + KATA_GUEST_CPU_OFFSET_RESOLVED != KATA_INITIAL_GUEST_ONLINE_COUNT )); then
    hotplug_die "initial guest online count ${KATA_INITIAL_GUEST_ONLINE_COUNT} does not match BOOT_CPUS=${BOOT_CPUS} plus KATA_GUEST_CPU_OFFSET=${KATA_GUEST_CPU_OFFSET_RESOLVED}"
  fi
}

start_observed_container() {
  : >"${GUEST_LOG}"
  : >"${RUNTIME_LOG}"
  hotplug_note "starting ${KATA_BACKEND_PRETTY} container via ${KATA_FRONTEND_RESOLVED} runtime=${KATA_RUNTIME} config=${KATA_CONFIG_PATH}"
  runtime_start
  runtime_logs_follow >"${GUEST_LOG}" 2>&1 &
  LOG_FOLLOW_PID="$!"
  resolve_guest_mapping
  if [[ "${KATA_GUEST_MAPPING_RECORDED:-0}" != "1" ]]; then
    append_guest_mapping
    KATA_GUEST_MAPPING_RECORDED=1
    hotplug_note "Kata guest online count maps to requested CPUs + ${KATA_GUEST_CPU_OFFSET_RESOLVED}"
  fi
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
    "${KATA_BACKEND_LABEL}" "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" \
    "${status}" "${api_ns}" "${guest_visible_ns}" "${total_ns}" "${detail}" >>"${SAMPLES_CSV}"
}

measure_update() {
  local phase="$1"
  local operation="$2"
  local iteration="$3"
  local from_vcpus="$4"
  local to_vcpus="$5"
  local offset start_ns api_end_ns total_ns guest_visible_ns detail expected_guest_count

  offset="$(hotplug_file_size "${GUEST_LOG}")"
  expected_guest_count=$((to_vcpus + KATA_GUEST_CPU_OFFSET_RESOLVED))
  start_ns="$(hotplug_now_ns)"
  if ! runtime_update_cpus "${to_vcpus}"; then
    total_ns=$(( $(hotplug_now_ns) - start_ns ))
    record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "update_error" "" "" "${total_ns}" "runtime update failed"
    return 1
  fi
  api_end_ns="$(hotplug_now_ns)"

  if hotplug_wait_for_log_pattern_after_offset "${GUEST_LOG}" "${offset}" "HF_KATA_ONLINE count=${expected_guest_count}([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}"; then
    guest_visible_ns=$((HOTPLUG_WAIT_FOUND_NS - start_ns))
    total_ns="${guest_visible_ns}"
    detail="${HOTPLUG_WAIT_LINE}"
    record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "ok" "$((api_end_ns - start_ns))" "${guest_visible_ns}" "${total_ns}" "${detail}"
    return 0
  fi

  total_ns=$(( $(hotplug_now_ns) - start_ns ))
  record_sample "${phase}" "${operation}" "${iteration}" "${from_vcpus}" "${to_vcpus}" "guest_timeout" "$((api_end_ns - start_ns))" "" "${total_ns}" "timed out waiting for guest online count ${expected_guest_count}"
  return 1
}

total_iterations=$((WARMUP_ITERATIONS + ITERATIONS))

run_iteration() {
  local iteration="$1"
  local phase="$2"

  hotplug_note "${phase} iteration ${iteration}/${total_iterations}: add ${BOOT_CPUS}->${TARGET_CPUS}"
  measure_update "${phase}" "add" "${iteration}" "${BOOT_CPUS}" "${TARGET_CPUS}"

  if [[ "${MEASURE_REMOVE}" == "1" ]]; then
    hotplug_note "${phase} iteration ${iteration}/${total_iterations}: remove ${TARGET_CPUS}->${BOOT_CPUS}"
    measure_update "${phase}" "remove" "${iteration}" "${TARGET_CPUS}" "${BOOT_CPUS}"
  elif [[ "${KATA_SANDBOX_MODE_RESOLVED}" == "single" ]]; then
    runtime_update_cpus "${BOOT_CPUS}" >/dev/null || true
    hotplug_wait_for_log_pattern_after_offset "${GUEST_LOG}" "$(hotplug_file_size "${GUEST_LOG}")" "HF_KATA_ONLINE count=$((BOOT_CPUS + KATA_GUEST_CPU_OFFSET_RESOLVED))([[:space:]]|$)" "${TIMEOUT_SECONDS}" "${POLL_MS}" >/dev/null || true
  fi
}

run_single_sandbox() {
  local iteration phase

  CONTAINER_NAME="${CONTAINER_NAME_BASE}"
  GUEST_LOG="${GUEST_LOG_ROOT}"
  RUNTIME_LOG="${RUNTIME_LOG_ROOT}"
  start_observed_container
  for iteration in $(seq 1 "${total_iterations}"); do
    phase="measure"
    if (( iteration <= WARMUP_ITERATIONS )); then
      phase="warmup"
    fi
    run_iteration "${iteration}" "${phase}"
  done
}

run_fresh_sandbox_per_iteration() {
  local iteration phase child_dir iter_label

  mkdir -p "${OUT_ROOT}/children"
  printf 'iteration,phase,container_name,child_dir\n' >"${CHILD_RUNS}"
  for iteration in $(seq 1 "${total_iterations}"); do
    phase="measure"
    if (( iteration <= WARMUP_ITERATIONS )); then
      phase="warmup"
    fi
    iter_label="$(printf '%04d' "${iteration}")"
    child_dir="${OUT_ROOT}/children/iter-${iter_label}"
    mkdir -p "${child_dir}"
    CONTAINER_NAME="${CONTAINER_NAME_BASE}-${iter_label}"
    GUEST_LOG="${child_dir}/guest.log"
    RUNTIME_LOG="${child_dir}/runtime.log"
    printf '%s,%s,%s,%s\n' "${iteration}" "${phase}" "${CONTAINER_NAME}" "${child_dir}" >>"${CHILD_RUNS}"
    hotplug_note "${phase} iteration ${iteration}/${total_iterations}: fresh sandbox ${CONTAINER_NAME}"
    start_observed_container
    write_child_run_env "${child_dir}" "${iteration}" "${phase}"
    run_iteration "${iteration}" "${phase}"
    stop_observed_container
  done
}

write_run_env
printf 'backend,phase,operation,iteration,from_vcpus,to_vcpus,status,api_ns,guest_visible_ns,total_ns,detail\n' >"${SAMPLES_CSV}"
: >"${GUEST_LOG_ROOT}"
: >"${RUNTIME_LOG_ROOT}"

case "${KATA_SANDBOX_MODE_RESOLVED}" in
  single)
    run_single_sandbox
    ;;
  fresh)
    run_fresh_sandbox_per_iteration
    ;;
esac

python3 "${SCRIPT_DIR}/scripts/summarize-hotplug.py" "${SAMPLES_CSV}" >"${SUMMARY_CSV}"
hotplug_note "samples: ${SAMPLES_CSV}"
hotplug_note "summary: ${SUMMARY_CSV}"
