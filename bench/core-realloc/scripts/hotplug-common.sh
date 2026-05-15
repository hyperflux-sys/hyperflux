#!/usr/bin/env bash
# Shared helpers for the core hotplug and reallocation benchmarks.

hotplug_repo_root() {
  cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd
}

HOTPLUG_REPO_ROOT="${HOTPLUG_REPO_ROOT:-$(hotplug_repo_root)}"

hotplug_note() {
  local prefix="${HOTPLUG_LOG_PREFIX:-[core-realloc]}"
  printf '%s %s\n' "${prefix}" "$*" >&2
}

hotplug_die() {
  local prefix="${HOTPLUG_LOG_PREFIX:-[core-realloc]}"
  printf '%s ERROR: %s\n' "${prefix}" "$*" >&2
  exit 1
}

hotplug_require_cmd() {
  local cmd="$1"
  local hint="${2:-install ${cmd}}"
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    hotplug_die "missing required command '${cmd}' (${hint})"
  fi
}

hotplug_now_ns() {
  date +%s%N
}

hotplug_file_size() {
  local file="$1"
  if [[ -f "${file}" ]]; then
    wc -c <"${file}" | tr -d '[:space:]'
  else
    printf '0\n'
  fi
}

hotplug_count_cpu_list() {
  local cpu_list="$1"
  python3 - "${cpu_list}" <<'PY'
import sys

count = 0
for part in sys.argv[1].split(","):
    part = part.strip()
    if not part:
        continue
    if "-" in part:
        lo, hi = part.split("-", 1)
        count += int(hi) - int(lo) + 1
    else:
        count += 1
print(count)
PY
}

hotplug_kata_normalize_backend() {
  local backend="$1"
  case "${backend}" in
    qemu)
      printf 'qemu\n'
      ;;
    clh|cloud-hypervisor|cloudhypervisor)
      printf 'clh\n'
      ;;
    fc|firecracker)
      printf 'fc\n'
      ;;
    stratovirt)
      printf 'stratovirt\n'
      ;;
    dragonball|db)
      printf 'dragonball\n'
      ;;
    remote)
      printf 'remote\n'
      ;;
    *)
      hotplug_die "unsupported Kata backend '${backend}'; expected qemu, clh/cloud-hypervisor, fc/firecracker, stratovirt, dragonball, or remote"
      ;;
  esac
}

hotplug_kata_backend_runtime_suffix() {
  hotplug_kata_normalize_backend "$1"
}

hotplug_kata_normalize_runtime_flavor() {
  local flavor="$1"
  case "${flavor}" in
    go|runtime-go)
      printf 'go\n'
      ;;
    rs|rust|runtime-rs)
      printf 'rs\n'
      ;;
    *)
      hotplug_die "unsupported Kata runtime flavor '${flavor}'; expected go or rs/runtime-rs"
      ;;
  esac
}

hotplug_kata_backend_runtime_suffix_for_flavor() {
  local flavor="$1"
  local backend="$2"
  flavor="$(hotplug_kata_normalize_runtime_flavor "${flavor}")"
  backend="$(hotplug_kata_backend_runtime_suffix "${backend}")"
  case "${flavor}" in
    go)
      printf '%s\n' "${backend}"
      ;;
    rs)
      printf 'rs-%s\n' "${backend}"
      ;;
  esac
}

hotplug_kata_backend_config_rel() {
  local backend
  backend="$(hotplug_kata_normalize_backend "$1")"
  case "${backend}" in
    qemu)
      printf 'share/defaults/kata-containers/configuration-qemu.toml\n'
      ;;
    clh)
      printf 'share/defaults/kata-containers/configuration-clh.toml\n'
      ;;
    fc)
      printf 'share/defaults/kata-containers/configuration-fc.toml\n'
      ;;
    stratovirt)
      printf 'share/defaults/kata-containers/configuration-stratovirt.toml\n'
      ;;
    dragonball)
      printf 'share/defaults/kata-containers/configuration-dragonball.toml\n'
      ;;
    remote)
      printf 'share/defaults/kata-containers/configuration-remote.toml\n'
      ;;
  esac
}

hotplug_kata_backend_config_rel_for_flavor() {
  local flavor="$1"
  local backend="$2"
  flavor="$(hotplug_kata_normalize_runtime_flavor "${flavor}")"
  backend="$(hotplug_kata_normalize_backend "${backend}")"
  case "${flavor}" in
    go)
      hotplug_kata_backend_config_rel "${backend}"
      ;;
    rs)
      case "${backend}" in
        qemu)
          printf 'share/defaults/kata-containers/runtime-rs/configuration-qemu-runtime-rs.toml\n'
          ;;
        clh)
          printf 'share/defaults/kata-containers/runtime-rs/configuration-clh-runtime-rs.toml\n'
          ;;
        fc)
          printf 'share/defaults/kata-containers/runtime-rs/configuration-rs-fc.toml\n'
          ;;
        dragonball)
          printf 'share/defaults/kata-containers/runtime-rs/configuration-dragonball.toml\n'
          ;;
        remote)
          printf 'share/defaults/kata-containers/runtime-rs/configuration-remote.toml\n'
          ;;
        stratovirt)
          hotplug_die "Kata runtime-rs does not provide a StratoVirt backend config"
          ;;
      esac
      ;;
  esac
}

hotplug_kata_backend_hypervisor() {
  local backend
  backend="$(hotplug_kata_normalize_backend "$1")"
  case "${backend}" in
    qemu)
      printf 'qemu\n'
      ;;
    clh)
      printf 'clh\n'
      ;;
    fc)
      printf 'firecracker\n'
      ;;
    stratovirt)
      printf 'stratovirt\n'
      ;;
    dragonball)
      printf 'dragonball\n'
      ;;
    remote)
      printf 'remote\n'
      ;;
  esac
}

hotplug_kata_backend_label() {
  local backend
  backend="$(hotplug_kata_normalize_backend "$1")"
  printf 'kata-%s\n' "${backend}"
}

hotplug_kata_backend_label_for_flavor() {
  local flavor="$1"
  local backend="$2"
  flavor="$(hotplug_kata_normalize_runtime_flavor "${flavor}")"
  backend="$(hotplug_kata_normalize_backend "${backend}")"
  case "${flavor}" in
    go)
      printf 'kata-%s\n' "${backend}"
      ;;
    rs)
      printf 'kata-rs-%s\n' "${backend}"
      ;;
  esac
}

hotplug_kata_backend_pretty() {
  local backend
  backend="$(hotplug_kata_normalize_backend "$1")"
  case "${backend}" in
    qemu)
      printf 'Kata/QEMU\n'
      ;;
    clh)
      printf 'Kata/Cloud Hypervisor\n'
      ;;
    fc)
      printf 'Kata/Firecracker\n'
      ;;
    stratovirt)
      printf 'Kata/StratoVirt\n'
      ;;
    dragonball)
      printf 'Kata/Dragonball\n'
      ;;
    remote)
      printf 'Kata/remote\n'
      ;;
  esac
}

hotplug_kata_backend_pretty_for_flavor() {
  local flavor="$1"
  local backend="$2"
  flavor="$(hotplug_kata_normalize_runtime_flavor "${flavor}")"
  backend="$(hotplug_kata_normalize_backend "${backend}")"
  if [[ "${flavor}" == "go" ]]; then
    hotplug_kata_backend_pretty "${backend}"
  else
    printf 'Kata runtime-rs/%s\n' "$(hotplug_kata_backend_pretty "${backend}" | sed 's/^Kata\\///')"
  fi
}

hotplug_kata_parse_config_hypervisor() {
  local config_path="$1"
  python3 - "${config_path}" <<'PY'
import re
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    for line in handle:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = re.match(r"\[hypervisor\.([A-Za-z0-9_-]+)\]", stripped)
        if match:
            print(match.group(1))
            break
PY
}

hotplug_kata_parse_static_sandbox_resource_mgmt() {
  local config_path="$1"
  python3 - "${config_path}" <<'PY'
import re
import sys

value = "unset"
with open(sys.argv[1], encoding="utf-8") as handle:
    for line in handle:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = re.match(r"static_sandbox_resource_mgmt\s*=\s*(true|false)\b", stripped, re.IGNORECASE)
        if match:
            value = match.group(1).lower()
print(value)
PY
}

# hotplug_wait_for_log_pattern_after_offset FILE OFFSET ERE TIMEOUT_SECONDS [POLL_MS]
#
# Sets HOTPLUG_WAIT_LINE and HOTPLUG_WAIT_FOUND_NS on success.
hotplug_wait_for_log_pattern_after_offset() {
  local file="$1"
  local offset="$2"
  local pattern="$3"
  local timeout_seconds="$4"
  local poll_ms="${5:-1}"
  local start_ns deadline_ns sleep_seconds line

  start_ns="$(hotplug_now_ns)"
  deadline_ns=$((start_ns + timeout_seconds * 1000000000))
  sleep_seconds="$(awk -v ms="${poll_ms}" 'BEGIN { printf "%.6f", ms / 1000 }')"
  # shellcheck disable=SC2034 # output variables read by callers after return.
  HOTPLUG_WAIT_LINE=""
  # shellcheck disable=SC2034 # output variables read by callers after return.
  HOTPLUG_WAIT_FOUND_NS=""

  while :; do
    if [[ -f "${file}" ]]; then
      line="$(tail -c +"$((offset + 1))" "${file}" 2>/dev/null | grep -E -m1 "${pattern}" || true)"
      if [[ -n "${line}" ]]; then
        # shellcheck disable=SC2034 # output variables read by callers after return.
        HOTPLUG_WAIT_LINE="${line}"
        # shellcheck disable=SC2034 # output variables read by callers after return.
        HOTPLUG_WAIT_FOUND_NS="$(hotplug_now_ns)"
        return 0
      fi
    fi

    if (( $(hotplug_now_ns) >= deadline_ns )); then
      return 1
    fi
    sleep "${sleep_seconds}"
  done
}
