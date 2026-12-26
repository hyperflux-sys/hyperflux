#!/usr/bin/env bash
# scripts/testbed-host.sh — prepare this machine for its part in a two-host
# testbed. Everything comes from the profile (eval/common/testbeds/<name>.env);
# run it on each host, and it picks the server or client part by hostname.
#
#   HF_TESTBED=<name> scripts/testbed-host.sh install   once per machine: isolate
#                                                       the profile's CPUs at boot
#                                                       (GRUB, systemd), then reboot
#   HF_TESTBED=<name> scripts/testbed-host.sh check     list what is missing, as
#                                                       commands; changes nothing
#   HF_TESTBED=<name> scripts/testbed-host.sh apply     after every boot: run those
#                                                       commands
#   HF_TESTBED=<name> scripts/testbed-host.sh restore   undo what apply ran
#   HF_TESTBED=<name> scripts/testbed-host.sh uninstall undo install, then reboot
#   scripts/testbed-host.sh inspect                     NICs and CPUs, to fill in
#                                                       a new profile
#
# apply covers the experiment interface (offloads and interrupt coalescing off,
# addresses or bridge), hugepages, and CPU tuning through scripts/perf-prep.sh.
# Existing addresses are never removed or changed. apply records the undo of
# each command in HF_TESTBED_STATE_DIR (default /run/hf-testbed-<name>), which a
# reboot clears together with the settings.

set -euo pipefail

LOG_PREFIX="[testbed-host]"
note() { printf '%s %s\n' "${LOG_PREFIX}" "$*" >&2; }
die() { printf '%s ERROR: %s\n' "${LOG_PREFIX}" "$*" >&2; exit 1; }

# shellcheck source=scripts/testbed.sh
source "$(dirname "${BASH_SOURCE[0]}")/testbed.sh"

MODE=""      # check or apply
PENDING=0    # steps that were needed

undo_log() {
  printf '%s/undo.log\n' "${HF_TESTBED_STATE_DIR:-/run/hf-testbed-${TESTBED_NAME}}"
}

# step UNDO... -- COMMAND...   One needed change: print it, or run it as root
# and record how to undo it.
step() {
  local -a undo=()
  while [[ "$1" != "--" ]]; do undo+=("$1"); shift; done
  shift
  PENDING=$((PENDING + 1))
  printf 'sudo%s\n' "$(printf ' %q' "$@")"
  [[ "${MODE}" == "apply" ]] || return 0
  testbed_root "$@" || die "command failed; scripts/testbed-host.sh restore undoes the steps before it"
  printf '%s\n' "$(printf '%q ' "${undo[@]}")" | testbed_root tee -a "$(undo_log)" >/dev/null
}

# ── steps both hosts share ─────────────────────────────────────────────

# Refuse an interface this machine is managed through.
require_experiment_iface() {
  local iface="$1" ssh_ip
  [[ -e "/sys/class/net/${iface}" ]] \
    || die "no interface ${iface} on $(hostname -s); see: scripts/testbed-host.sh inspect"
  [[ "$(cat "/sys/class/net/${iface}/type")" == "1" ]] || die "${iface} is not an Ethernet interface"
  ! hf_packet_iface_is_default_route "${iface}" || die "${iface} carries the default route; use a dedicated interface"
  ssh_ip="$(awk '{print $3}' <<<"${SSH_CONNECTION:-}")"
  [[ -z "${ssh_ip}" ]] || ! ip -4 -o addr show dev "${iface}" | awk '{print $4}' | cut -d/ -f1 | grep -Fx "${ssh_ip}" >/dev/null \
    || die "${iface} carries this SSH session; use a dedicated interface"
}

# systemd-networkd (netplan on Ubuntu) reconfigures the interfaces it manages
# whenever it restarts, for example during a package upgrade, which drops the
# bridge port and the experiment addresses. Take the interface from it until
# reboot; the file lives in /run, so a reboot hands it back.
release_from_networkd() {
  local iface="$1" setup file
  systemctl is-active -q systemd-networkd 2>/dev/null || return 0
  setup="$(networkctl list --no-legend "${iface}" 2>/dev/null | awk '{print $5}' || true)"
  [[ -n "${setup}" && "${setup}" != "unmanaged" ]] || return 0
  file="/run/systemd/network/00-hf-testbed-${iface}.network"
  step sh -c "rm -f ${file} && networkctl reload" \
    -- sh -c "printf '[Match]\\nName=${iface}\\n\\n[Link]\\nUnmanaged=yes\\n' > ${file} && networkctl reload"
}

# Up, at the testbed MTU, sending wire-sized frames, an interrupt per frame.
prepare_iface() {
  local iface="$1" mtu flags feature state rest name wanted current
  release_from_networkd "${iface}"
  flags="$(cat "/sys/class/net/${iface}/flags")"
  ((flags & 1)) || step ip link set "${iface}" down -- ip link set "${iface}" up
  mtu="$(cat "/sys/class/net/${iface}/mtu")"
  [[ "${mtu}" == "${TESTBED_SERVER_DPDK_MTU}" ]] \
    || step ip link set "${iface}" mtu "${mtu}" -- ip link set "${iface}" mtu "${TESTBED_SERVER_DPDK_MTU}"

  local -A short=([rx-checksumming]=rx [tx-checksumming]=tx [tcp-segmentation-offload]=tso
    [generic-segmentation-offload]=gso [generic-receive-offload]=gro)
  local -a on=() off=()
  while read -r feature state rest; do
    feature="${feature%:}"
    [[ -n "${short[${feature}]:-}" && "${state}" == "on" && "${rest}" != *"[fixed]"* ]] || continue
    on+=("${short[${feature}]}" on)
    off+=("${short[${feature}]}" off)
  done < <(ethtool -k "${iface}" 2>/dev/null)
  ((${#off[@]} == 0)) || step ethtool -K "${iface}" "${on[@]}" -- ethtool -K "${iface}" "${off[@]}"

  local -a current_args=() wanted_args=()
  while read -r name wanted current; do
    current_args+=("${name}" "${current}")
    wanted_args+=("${name}" "${wanted}")
  done < <(ethtool -c "${iface}" 2>/dev/null | testbed_coalescing_changes)
  ((${#wanted_args[@]} == 0)) \
    || step ethtool -C "${iface}" "${current_args[@]}" -- ethtool -C "${iface}" "${wanted_args[@]}"
}

# CPU tuning for this boot with scripts/perf-prep.sh: performance governor,
# turbo off, IRQs and kernel threads on the housekeeping CPUs, noisy services
# stopped. Arguments: measurement CPUs, housekeeping CPUs, and whether to skip
# the RDTSC probe (only hosts that run guests need it).
prepare_cpus() {
  local cores="$1" housekeeping="$2" skip_rdtsc="$3" dir perfprep prepared
  [[ -n "${cores}" && -n "${housekeeping}" ]] || return 0
  dir="/run/hf-perfprep-${TESTBED_NAME}"
  perfprep="${TESTBED_REPO_ROOT}/scripts/perf-prep.sh"
  if [[ -e "${dir}/meta.env" ]]; then
    prepared="$(sed -n 's/^measurement_cores=//p' "${dir}/meta.env")"
    [[ "${prepared}" == "${cores}" ]] \
      || die "${dir} tuned CPUs ${prepared}, not ${cores}; undo it first: sudo env PERFPREP_STATE_DIR=${dir} ${perfprep} restore"
    return 0
  fi
  step env "PERFPREP_STATE_DIR=${dir}" "${perfprep}" restore \
    -- env "PERFPREP_STATE_DIR=${dir}" "PERFPREP_SKIP_RDTSC=${skip_rdtsc}" "${perfprep}" prepare \
    --cores "${cores}" --housekeeping-cores "${housekeeping}" --stop-services --yes
}

# ── boot-time isolation (install, uninstall) ───────────────────────────
#
# The measurement CPUs lose the timer tick, RCU callbacks and IRQs at boot.
# The scheduler still balances them: the Firecracker and Cloud Hypervisor
# baselines pin a VM's threads to a CPU set and let Linux spread them, which
# isolcpus' "domain" flag would stop (every thread then stays on the CPU it
# started on). Other work stays off them because systemd starts every
# process on the housekeeping CPUs; harness processes pin themselves.

GRUB_DROPIN=/etc/default/grub.d/99-hf-testbed.cfg
SYSTEMD_DROPIN=/etc/systemd/system.conf.d/99-hf-testbed.conf
BOOT_PENDING=""

# cpu_set LIST: LIST sorted, with ranges, to compare two lists.
cpu_set() {
  testbed_cpu_list "$1" | tr , '\n' | testbed_cpu_compress
}

# testbed_cpu_minus A B: CPUs in list A and not in list B, compressed.
testbed_cpu_minus() {
  testbed_cpu_list "$1" | tr , '\n' | grep -vxF -f <(testbed_cpu_list "$2" | tr , '\n') | testbed_cpu_compress || true
}

# Kernel arguments for measurement CPUs $1 and housekeeping CPUs $2; nothing
# without them. The boot CPU keeps the timekeeping tick, and the kernel ignores
# a nohz_full that differs from isolcpus, so the boot CPU's core is left out
# of both, even where it is a measurement CPU.
kernel_args() {
  local isolated housekeeping
  [[ -n "$1" && -n "$2" ]] || return 0
  isolated="$(testbed_cpu_minus "$1" "$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)")"
  housekeeping="$(cpu_set "$2")"
  if [[ -n "${isolated}" ]]; then
    printf 'isolcpus=managed_irq,%s nohz_full=%s rcu_nocbs=%s ' "${isolated}" "${isolated}" "${isolated}"
  fi
  printf 'irqaffinity=%s processor.max_cstate=1 intel_idle.max_cstate=0\n' "${housekeeping}"
}

role_cpus() {
  if [[ "${ROLE}" == server ]]; then
    printf '%s\n%s\n' "${TESTBED_SERVER_CORES:-}" "${TESTBED_SERVER_HOUSEKEEPING_CORES:-}"
  else
    printf '%s\n%s\n' "${TESTBED_CLIENT_CORES}" "${TESTBED_CLIENT_HOUSEKEEPING_CORES:-}"
  fi
}

# Whether this boot has the arguments and the systemd CPU affinity; sets
# BOOT_PENDING if not.
check_boot() {
  local cores housekeeping args arg cmdline missing="" running
  { read -r cores; read -r housekeeping; } < <(role_cpus)
  args="$(kernel_args "${cores}" "${housekeeping}")"
  [[ -n "${args}" ]] || return 0
  cmdline=" $(cat /proc/cmdline) "
  for arg in ${args}; do
    [[ "${cmdline}" == *" ${arg} "* ]] || { missing="kernel argument ${arg}"; break; }
  done
  running="$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/1/status)"
  [[ -n "${missing}" || "$(cpu_set "${running}")" == "$(cpu_set "${housekeeping}")" ]] \
    || missing="systemd CPUAffinity (PID 1 runs on ${running})"
  [[ -n "${missing}" ]] || return 0
  if grep -qF "${args}" "${GRUB_DROPIN}" 2>/dev/null && [[ -e "${SYSTEMD_DROPIN}" ]]; then
    BOOT_PENDING="installed; reboot to apply: sudo reboot"
  else
    BOOT_PENDING="run: HF_TESTBED=${HF_TESTBED} scripts/testbed-host.sh install, then reboot"
  fi
  note "this boot lacks ${missing} (and maybe more): ${BOOT_PENDING}"
}

install_boot() {
  local cores housekeeping args others
  { read -r cores; read -r housekeeping; } < <(role_cpus)
  args="$(kernel_args "${cores}" "${housekeeping}")"
  [[ -n "${args}" ]] || die "${TESTBED_PROFILE_PATH} has no measurement and housekeeping CPUs for the ${ROLE}"
  command -v update-grub >/dev/null \
    || die "no update-grub here; add these to the kernel command line by hand: ${args}"
  others="$(grep -lE '^[^#]*(isolcpus|nohz_full|rcu_nocbs|irqaffinity)=' /etc/default/grub /etc/default/grub.d/*.cfg 2>/dev/null \
    | grep -vxF "${GRUB_DROPIN}" || true)"
  [[ -z "${others}" ]] || die "${others//$'\n'/, } already set CPU isolation; remove it there first"
  # shellcheck disable=SC2016  # GRUB expands it
  printf '# Written by scripts/testbed-host.sh install (%s of %s); undo with its uninstall.\nGRUB_CMDLINE_LINUX="${GRUB_CMDLINE_LINUX} %s"\n' \
    "${ROLE}" "${TESTBED_NAME}" "${args}" | testbed_root tee "${GRUB_DROPIN}" >/dev/null
  testbed_root mkdir -p "$(dirname "${SYSTEMD_DROPIN}")"
  printf '# Written by scripts/testbed-host.sh install (%s of %s); undo with its uninstall.\n[Manager]\nCPUAffinity=%s\n' \
    "${ROLE}" "${TESTBED_NAME}" "$(testbed_cpu_list "${housekeeping}" | tr , ' ')" | testbed_root tee "${SYSTEMD_DROPIN}" >/dev/null
  testbed_root update-grub
  note "$(hostname -s) boots next with: ${args}"
  note "and systemd starts every process on CPUs ${housekeeping}"
  note "reboot to apply (sudo reboot), then run: HF_TESTBED=${HF_TESTBED} scripts/testbed-host.sh apply"
}

uninstall_boot() {
  [[ -e "${GRUB_DROPIN}" || -e "${SYSTEMD_DROPIN}" ]] || { note "nothing to uninstall"; return 0; }
  testbed_root rm -f "${GRUB_DROPIN}" "${SYSTEMD_DROPIN}"
  testbed_root update-grub
  note "removed ${GRUB_DROPIN} and ${SYSTEMD_DROPIN}; reboot to apply"
}

# ── client ─────────────────────────────────────────────────────────────

# The interface other than IFACE that already routes part of CIDR, if any.
conflicting_route() {
  local cidr="$1" iface="$2"
  ip -4 route show | awk '$1 != "default"' \
    | while read -r dest rest; do
        [[ "${dest}" == */* ]] || dest="${dest}/32"
        [[ "${dest}" =~ ^[0-9.]+/[0-9]+$ && " ${rest} " != *" dev ${iface} "* ]] || continue
        if testbed_cidr_contains "${cidr}" "${dest%/*}" || testbed_cidr_contains "${dest}" "${cidr%/*}"; then
          printf '%s %s; ' "${dest}" "${rest}"
        fi
      done
}

prepare_client() {
  local iface="${TESTBED_CLIENT_IFACE}" cidr conflict
  require_experiment_iface "${iface}"
  for cidr in "${TESTBED_HOST_CIDRS[@]}"; do
    conflict="$(conflicting_route "${cidr}" "${iface}")"
    [[ -z "${conflict}" ]] || die "${cidr} overlaps an existing route here: ${conflict}"
  done
  prepare_iface "${iface}"
  for cidr in "${TESTBED_HOST_CIDRS[@]}"; do
    hf_packet_iface_has_cidr "${iface}" "${cidr}" \
      || step ip addr del "${cidr}" dev "${iface}" -- ip addr add "${cidr}" dev "${iface}"
  done
  prepare_cpus "${TESTBED_CLIENT_CORES}" "${TESTBED_CLIENT_HOUSEKEEPING_CORES:-}" 1
}

# ── server ─────────────────────────────────────────────────────────────

prepare_server() {
  local bridge="${TESTBED_SERVER_BRIDGE}" iface cidr master
  testbed_require_server_port
  iface="$(hf_packet_pci_netdevs "${TESTBED_SERVER_DPDK_PCI}" | head -1)"
  require_experiment_iface "${iface}"
  for cidr in "${TESTBED_HOST_CIDRS[@]}"; do
    testbed_require_no_server_address_in "${cidr}"
  done
  prepare_iface "${iface}"

  if [[ -n "${bridge}" ]]; then
    if [[ ! -e "/sys/class/net/${bridge}" ]]; then
      step ip link del "${bridge}" -- ip link add "${bridge}" type bridge forward_delay 0 stp_state 0
      step true -- sysctl -qw "net.ipv6.conf.${bridge}.disable_ipv6=1"
      step true -- ip link set "${bridge}" mtu "${TESTBED_SERVER_DPDK_MTU}" up
    fi
    master="$(basename "$(readlink "/sys/class/net/${iface}/master" 2>/dev/null)" 2>/dev/null || true)"
    [[ -z "${master}" || "${master}" == "${bridge}" ]] || die "${iface} already belongs to ${master}"
    [[ "${master}" == "${bridge}" ]] || step ip link set "${iface}" nomaster -- ip link set "${iface}" master "${bridge}"
  fi
  prepare_hugepages
  prepare_cpus "${TESTBED_SERVER_CORES:-}" "${TESTBED_SERVER_HOUSEKEEPING_CORES:-}" 0
}

prepare_hugepages() {
  local dir=/sys/kernel/mm/hugepages/hugepages-2048kB total free need="${TESTBED_SERVER_HUGEPAGES}"
  total="$(cat "${dir}/nr_hugepages")"
  free="$(cat "${dir}/free_hugepages")"
  ((free >= need)) || step sh -c "echo ${total} > ${dir}/nr_hugepages" \
    -- sh -c "echo $((total - free + need)) > ${dir}/nr_hugepages"
}

# ── commands ───────────────────────────────────────────────────────────

ROLE=""

set_role() {
  local host
  host="$(hostname -s)"
  if [[ "${host}" == "${TESTBED_SERVER_HOST}" ]]; then ROLE=server
  elif [[ "${host}" == "${TESTBED_CLIENT_HOST}" ]]; then ROLE=client
  else die "${host} is neither the server (${TESTBED_SERVER_HOST}) nor the client (${TESTBED_CLIENT_HOST}) of ${TESTBED_NAME}"
  fi
}

prepare() {
  MODE="$1"
  local host
  host="$(hostname -s)"
  if [[ "${MODE}" == "apply" ]]; then
    testbed_root mkdir -p -m 700 "$(dirname "$(undo_log)")"
  fi
  "prepare_${ROLE}"
  check_boot
  if ((PENDING == 0)) && [[ -z "${BOOT_PENDING}" ]]; then
    note "${host} is ready as the ${ROLE} of ${TESTBED_NAME}"
  elif [[ "${MODE}" == "check" ]]; then
    ((PENDING == 0)) \
      || note "${host} (${ROLE} of ${TESTBED_NAME}) needs the ${PENDING} commands above; run them by hand or with: apply"
    return 1
  else
    note "${host} prepared as the ${ROLE} of ${TESTBED_NAME}; ${PENDING} commands run, undo with: restore"
  fi
}

# Undo in reverse order. Commands that fail stay in the log for another try.
restore() {
  local log line failed=""
  log="$(undo_log)"
  testbed_root test -e "${log}" || { note "nothing to restore for ${TESTBED_NAME}"; return 0; }
  while IFS= read -r line; do
    [[ "${line}" == "true " ]] && continue
    printf 'sudo %s\n' "${line}"
    # The log is root-owned and holds only words step() quoted.
    eval "testbed_root ${line}" </dev/null || failed="${line}"$'\n'"${failed}"
  done < <(testbed_root tac "${log}")
  if [[ -n "${failed}" ]]; then
    printf '%s' "${failed}" | testbed_root tee "${log}" >/dev/null
    die "some commands failed and stay in ${log}"
  fi
  testbed_root rm -r "$(dirname "${log}")"
  note "restored"
}

inspect() {
  local path name pci
  printf 'host: %s\n' "$(hostname -s)"
  lscpu | grep -E '^(Model name|On-line CPU|Thread|Core|Socket|NUMA node[0-9])'
  printf 'isolated: %s\n\nNetwork interfaces:\n' "$(cat /sys/devices/system/cpu/isolated)"
  for path in /sys/class/net/*/device; do
    name="$(basename "$(dirname "${path}")")"
    printf '  %s pci=%s driver=%s type=%s state=%s numa=%s ipv4=%s%s\n' "${name}" \
      "$(basename "$(readlink -f "${path}")")" "$(basename "$(readlink -f "${path}/driver")")" \
      "$(case "$(cat "/sys/class/net/${name}/type")" in 1) echo ethernet ;; 32) echo infiniband ;; *) echo other ;; esac)" \
      "$(cat "/sys/class/net/${name}/operstate")" "$(cat "${path}/numa_node" 2>/dev/null || echo -)" \
      "$(ip -4 -o addr show dev "${name}" | awk '{printf "%s%s", sep, $4; sep=","} END {if (!NR) printf "none"}')" \
      "$(if hf_packet_iface_is_default_route "${name}"; then echo ' (default route: not usable)'; fi)"
  done
  for path in /sys/bus/pci/drivers/mlx5_core/*:*; do
    pci="$(basename "${path}")"
    [[ ! -e "${path}" || -n "$(hf_packet_pci_netdevs "${pci}")" ]] \
      || printf '  %s is an mlx5 device without an interface; check dmesg\n' "${pci}"
  done
}

usage() { sed -n '2,/^$/s/^# \{0,1\}//p' "${BASH_SOURCE[0]}" >&2; }

main() {
  case "${1:-}" in
    inspect) inspect ;;
    check | apply | restore | install | uninstall)
      testbed_load
      testbed_is_two_host || die "set HF_TESTBED to a profile in eval/common/testbeds/"
      set_role
      case "$1" in
        restore) restore ;;
        install) install_boot ;;
        uninstall) uninstall_boot ;;
        *) prepare "$1" ;;
      esac
      ;;
    *) usage; exit 2 ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  main "$@"
fi
