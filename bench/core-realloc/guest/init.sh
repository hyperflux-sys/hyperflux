#!/bin/sh
# Minimal guest observer for CPU hotplug latency measurements.

set -eu

mount -t devtmpfs devtmpfs /dev 2>/dev/null || true
mount -t proc proc /proc 2>/dev/null || true
mount -t sysfs sysfs /sys 2>/dev/null || true

exec >/dev/console 2>&1

cmdline="$(cat /proc/cmdline 2>/dev/null || true)"

cmdline_param() {
  key="$1"
  for token in ${cmdline}; do
    case "${token}" in
      "${key}="*)
        printf '%s\n' "${token#*=}"
        return 0
        ;;
    esac
  done
  return 1
}

poll_us="$(cmdline_param hf_hotplug_poll_us || printf '1000')"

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

online_hotplugged_cpus() {
  for cpu_dir in /sys/devices/system/cpu/cpu[0-9]*; do
    online_file="${cpu_dir}/online"
    if [ -w "${online_file}" ] && [ "$(cat "${online_file}" 2>/dev/null || printf '1')" = "0" ]; then
      echo 1 >"${online_file}" 2>/dev/null || true
    fi
  done
}

pause_poll() {
  usleep "${poll_us}" 2>/dev/null || sleep 0.001 2>/dev/null || sleep 1
}

echo "HF_HOTPLUG_READY cmdline='${cmdline}'"

last_online=""
while :; do
  online_hotplugged_cpus
  online="$(cat /sys/devices/system/cpu/online 2>/dev/null || printf '0')"
  if [ "${online}" != "${last_online}" ]; then
    count="$(count_cpu_list "${online}")"
    echo "HF_HOTPLUG_ONLINE count=${count} online=${online}"
    last_online="${online}"
  fi
  pause_poll
done
