# shellcheck shell=bash
# Check the huge pages for Cloud Hypervisor VMs with a vhost-user network.

# Fail unless MB megabytes of 2 MiB pages are free. Cloud Hypervisor starts without
# them; the VM's network backend then stops when the guest touches a missing page.
ch_require_hugepages() {
  local mb="$1" free
  free="$(awk '/^HugePages_Free:/ { print $2 }' /proc/meminfo)"
  if (( ${free:-0} * 2 < mb )); then
    echo "error: CH_VHOST_HUGEPAGES=1 needs $((mb / 2)) free 2 MiB pages, and this host has ${free:-0}." \
      "Reserve more with 'sysctl vm.nr_hugepages=N', or set CH_VHOST_HUGEPAGES=0." >&2
    return 1
  fi
}
