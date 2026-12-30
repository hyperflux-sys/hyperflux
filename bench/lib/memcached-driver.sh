# shellcheck shell=bash
# Learn when the memcached driver starts its workload.
#
# The driver first stores every key, one request at a time. That takes 5 to 15
# seconds, depending on the VM's round-trip time. Its rate phases start after
# that, so work that must line up with a phase has to be timed from the line that
# the driver prints then, and not from the launch of the driver.

MEMCACHED_WORKLOAD_STARTED="memcached-driver: workload started"

# Copy the driver's stderr from stdin to stderr. When the workload starts, write
# STARTED_FILE. Arguments: STARTED_FILE (may be empty), START_FILE (recorded only).
memcached_watch_workload_start() {
  local started_file="$1" start_file="$2" line
  while IFS= read -r line || [[ -n "${line}" ]]; do
    if [[ "${line}" == "${MEMCACHED_WORKLOAD_STARTED}" && -n "${started_file}" ]]; then
      mkdir -p "$(dirname "${started_file}")"
      {
        printf 'started_at_epoch=%s\n' "$(date +%s.%N)"
        printf 'start_file=%s\n' "${start_file}"
      } >"${started_file}.tmp"
      # Readers only test that the file exists, so it must appear complete.
      mv "${started_file}.tmp" "${started_file}"
    fi
    printf '%s\n' "${line}" >&2
  done
}

# Wait until STARTED_FILE exists. Fails when process PID ends first.
# Arguments: STARTED_FILE, PID, TIMEOUT_SECONDS.
memcached_wait_workload_start() {
  local started_file="$1" pid="$2" deadline=$((SECONDS + $3))
  until [[ -e "${started_file}" ]]; do
    if ! kill -0 "${pid}" 2>/dev/null; then
      # It may have written the file just before it ended.
      [[ -e "${started_file}" ]] && return 0
      echo "error: the memcached run ended before its workload started" >&2
      return 1
    fi
    if (( SECONDS >= deadline )); then
      echo "error: the memcached workload did not start within $3 seconds" >&2
      return 1
    fi
    sleep 0.01
  done
}
