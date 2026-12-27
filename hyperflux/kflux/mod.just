# For live tests: the TEST_MODE build skips the module's privilege checks, so
# that they run without root. Loading needs sudo without a password.

# Build kFlux with TEST_MODE=1 and load it
load:
  #!/usr/bin/env bash
  set -euo pipefail
  make clean
  make TEST_MODE=1
  if lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    echo "[kflux load] unloading the module that is there..."
    sudo -n rmmod kflux
    sleep 0.2
  fi
  sudo -n insmod kflux.ko
  sleep 0.1
  # Grant the current user's group rw access to /dev/kflux.
  # Use the numeric GID: passing the name lets chgrp resolve it again, and a
  # local group sharing the name of a directory account's group wins that
  # second lookup, leaving the device owned by a group the user is not in.
  sudo -n chgrp "$(id -g)" /dev/kflux
  sudo -n chmod 660 /dev/kflux
  echo "[kflux load] /dev/kflux ready (TEST_MODE)"

# Unload kFlux if it is loaded
unload:
  #!/usr/bin/env bash
  set -euo pipefail
  if ! lsmod | awk '$1 == "kflux" { found = 1 } END { exit found ? 0 : 1 }'; then
    echo "[kflux unload] not loaded, nothing to do"
    exit 0
  fi
  for attempt in {1..20}; do
    if error="$(sudo -n rmmod kflux 2>&1)"; then
      echo "[kflux unload] done"
      exit 0
    fi
    sleep 0.1
  done
  echo "${error}" >&2
  exit 1
