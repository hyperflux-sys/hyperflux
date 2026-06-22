#!/usr/bin/env bash

# Shared helpers for physical mlx5 Packet live/benchmark wrappers.
# The caller must provide note(), die(), and run_root().

hf_packet_first_iface_ipv4() {
  ip -4 -o addr show dev "$1" scope global | awk 'NR == 1 { split($4, a, "/"); print a[1] }'
}

hf_packet_normalize_pci_addr() {
  local value="$1"
  if [[ "${value}" =~ ^[[:xdigit:]]{2}:[[:xdigit:]]{2}\.[[:xdigit:]]$ ]]; then
    printf '0000:%s\n' "${value}"
  else
    printf '%s\n' "${value}"
  fi
}

hf_packet_pci_netdevs() {
  local pci="$1"
  local net_dir="/sys/bus/pci/devices/${pci}/net"
  [[ -d "${net_dir}" ]] || return 0
  find "${net_dir}" -mindepth 1 -maxdepth 1 -printf '%f\n' | sort
}

hf_packet_default_route_ifaces() {
  ip route show default | awk '
    {
      for (i = 1; i <= NF; i++) {
        if ($i == "dev") {
          print $(i + 1)
        }
      }
    }
  ' | sort -u
}

hf_packet_iface_has_ipv4() {
  ip -4 -o addr show dev "$1" scope global | grep -q .
}

hf_packet_iface_has_cidr() {
  ip -4 -o addr show dev "$1" | awk '{ print $4 }' | grep -Fxq "$2"
}

hf_packet_iface_is_default_route() {
  local iface="$1"
  hf_packet_default_route_ifaces | grep -Fxq "${iface}"
}

hf_packet_can_run_root_noninteractive() {
  if [[ "${EUID}" -eq 0 ]]; then
    return 0
  fi
  command -v sudo >/dev/null 2>&1 && sudo -n true >/dev/null 2>&1
}

hf_packet_dpdk_workspace_dir() {
  [[ -n "${DPDK_BUILD_SCRIPT:-}" ]] || die "DPDK_BUILD_SCRIPT is not set"
  (cd "$(dirname "${DPDK_BUILD_SCRIPT}")/.." && pwd)
}

hf_packet_dpdk_build_dir() {
  printf '%s/deps/dpdk/build\n' "$(hf_packet_dpdk_workspace_dir)"
}

hf_packet_resolve_dpdk_pkg_config_path() {
  [[ -x "${DPDK_BUILD_SCRIPT:-}" ]] || die "DPDK build script is missing or not executable: ${DPDK_BUILD_SCRIPT:-unset}"
  if ! "${DPDK_BUILD_SCRIPT}" --check --drivers all >/dev/null 2>&1; then
    note "repo-local DPDK with mlx5 is missing; building it now"
    "${DPDK_BUILD_SCRIPT}" --build --drivers all
  fi
  "${DPDK_BUILD_SCRIPT}" --print-pkg-config-path --drivers all
}

hf_packet_check_dpdk_build_no_mutation() {
  local build_dir pc path
  [[ -x "${DPDK_BUILD_SCRIPT:-}" ]] || die "DPDK build script is missing or not executable: ${DPDK_BUILD_SCRIPT:-unset}"
  build_dir="$(hf_packet_dpdk_build_dir)"
  pc="$(find "${build_dir}" -path '*/pkgconfig/libdpdk.pc' -type f -print -quit 2>/dev/null || true)"
  [[ -n "${pc}" ]] || die "repo-local DPDK with mlx5 is missing; run: just dpdk-build-mlx5"
  path="$(dirname "${pc}")"
  PKG_CONFIG_PATH="${path}" pkg-config --exists libdpdk \
    || die "pkg-config cannot load libdpdk from ${path}"
  find "${build_dir}" -name 'librte_net_af_packet.a' -type f -print -quit | grep -q . \
    || die "local DPDK build is missing net/af_packet; rerun: just dpdk-build-mlx5"
  find "${build_dir}" -name 'librte_net_mlx5.a' -type f -print -quit | grep -q . \
    || die "local DPDK build is missing net/mlx5; rerun: just dpdk-build-mlx5"
  note "repo-local DPDK with AF_PACKET and mlx5 PMDs is present: ${path}"
}

HF_PACKET_HUGEPAGE_NR_FILE="${HF_PACKET_HUGEPAGE_NR_FILE:-/sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages}"
HF_PACKET_HUGEPAGE_FREE_FILE="${HF_PACKET_HUGEPAGE_FREE_FILE:-/sys/kernel/mm/hugepages/hugepages-2048kB/free_hugepages}"
HF_PACKET_ORIGINAL_HUGEPAGES=""
HF_PACKET_RESTORE_HUGEPAGES=0

hf_packet_dpdk_uses_hugepages() {
  [[ " ${HF_PACKET_DPDK_EAL_ARGS:-} " != *" --no-huge "* ]]
}

hf_packet_validate_hugepage_count() {
  local required="${HF_PACKET_HUGEPAGES:-128}"
  [[ "${required}" =~ ^[0-9]+$ ]] \
    || die "HF_PACKET_HUGEPAGES must be a non-negative integer"
  if [[ "${required}" == "0" ]] && hf_packet_dpdk_uses_hugepages; then
    die "HF_PACKET_HUGEPAGES=0 requires HF_PACKET_DPDK_EAL_ARGS='--no-huge'"
  fi
  printf '%s\n' "${required}"
}

hf_packet_read_hugepage_file() {
  local path="$1"
  [[ -r "${path}" ]] || die "cannot read ${path}; 2MiB hugepages are unavailable"
  cat "${path}"
}

hf_packet_check_hugetlbfs_mount() {
  if ! grep -qw hugetlbfs /proc/mounts; then
    die "no hugetlbfs mount found; mount hugetlbfs before using the PCI DPDK PMD"
  fi
}

hf_packet_check_hugepages_no_mutation() {
  if ! hf_packet_dpdk_uses_hugepages; then
    note "skipping hugepage preflight because HF_PACKET_DPDK_EAL_ARGS contains --no-huge"
    return
  fi
  hf_packet_check_hugetlbfs_mount
  local required free
  required="$(hf_packet_validate_hugepage_count)"
  free="$(hf_packet_read_hugepage_file "${HF_PACKET_HUGEPAGE_FREE_FILE}")"
  if (( free >= required )); then
    note "2MiB hugepage preflight passed: free=${free}, required=${required}"
    return
  fi
  if [[ "${HF_PACKET_MANAGE_HUGEPAGES:-0}" == "1" ]]; then
    note "2MiB hugepage preflight: free=${free}, required=${required}; full run will try temporary provisioning"
    return
  fi
  die "only ${free} free 2MiB hugepages; reserve at least ${required} or set HF_PACKET_MANAGE_HUGEPAGES=1 for a full run"
}

hf_packet_ensure_hugepages() {
  if ! hf_packet_dpdk_uses_hugepages; then
    note "skipping hugepage provisioning because HF_PACKET_DPDK_EAL_ARGS contains --no-huge"
    return
  fi
  hf_packet_check_hugetlbfs_mount
  local required total free used target
  required="$(hf_packet_validate_hugepage_count)"
  total="$(hf_packet_read_hugepage_file "${HF_PACKET_HUGEPAGE_NR_FILE}")"
  free="$(hf_packet_read_hugepage_file "${HF_PACKET_HUGEPAGE_FREE_FILE}")"
  if (( free >= required )); then
    note "using existing 2MiB hugepages: free=${free}, required=${required}"
    return
  fi
  [[ "${HF_PACKET_MANAGE_HUGEPAGES:-0}" == "1" ]] \
    || die "only ${free} free 2MiB hugepages; reserve at least ${required} or set HF_PACKET_MANAGE_HUGEPAGES=1"

  used=$((total - free))
  target=$((used + required))
  HF_PACKET_ORIGINAL_HUGEPAGES="${total}"
  HF_PACKET_RESTORE_HUGEPAGES=1
  note "allocating temporary 2MiB hugepages: total=${total}, free=${free}, target_total=${target}"
  run_root sh -c "printf '%s\n' '${target}' > '${HF_PACKET_HUGEPAGE_NR_FILE}'"
  free="$(hf_packet_read_hugepage_file "${HF_PACKET_HUGEPAGE_FREE_FILE}")"
  (( free >= required )) \
    || die "hugepage provisioning left only ${free} free 2MiB hugepages; required=${required}"
  note "temporary 2MiB hugepages ready: free=${free}, required=${required}"
}

hf_packet_restore_hugepages() {
  if [[ "${HF_PACKET_RESTORE_HUGEPAGES}" != "1" || -z "${HF_PACKET_ORIGINAL_HUGEPAGES}" ]]; then
    return
  fi
  note "restoring 2MiB hugepage total to ${HF_PACKET_ORIGINAL_HUGEPAGES}"
  run_root sh -c "printf '%s\n' '${HF_PACKET_ORIGINAL_HUGEPAGES}' > '${HF_PACKET_HUGEPAGE_NR_FILE}'" >/dev/null 2>&1 || true
  HF_PACKET_RESTORE_HUGEPAGES=0
}

hf_packet_probe_peer_l2_to_pci() {
  local host_iface="$1"
  shift
  local pci_netdevs=("$@")

  if [[ "${HF_PACKET_SKIP_L2_PROBE:-0}" == "1" ]]; then
    note "skipping raw ARP L2 probe"
    return
  fi
  if ! command -v python3 >/dev/null 2>&1; then
    note "python3 not found; skipping raw ARP L2 probe"
    return
  fi

  local host_ip target_netdev target_ip
  host_ip="$(hf_packet_first_iface_ipv4 "${host_iface}")"
  if [[ -z "${host_ip}" ]]; then
    note "skipping raw ARP L2 probe: ${host_iface} has no IPv4 address"
    return
  fi

  for target_netdev in "${pci_netdevs[@]}"; do
    target_ip="$(hf_packet_first_iface_ipv4 "${target_netdev}")"
    if [[ -z "${target_ip}" ]]; then
      note "skipping raw ARP L2 probe for ${target_netdev}: PCI netdev has no IPv4 address"
      continue
    fi
    if ! hf_packet_can_run_root_noninteractive; then
      note "skipping raw ARP L2 probe for ${target_netdev}: sudo -n is unavailable"
      continue
    fi

    if run_root python3 - "${host_iface}" "${host_ip}" "${target_ip}" <<'PY'
import fcntl
import select
import socket
import struct
import sys
import time

iface, source_ip, target_ip = sys.argv[1:4]
ioctl_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
ifreq = struct.pack("256s", iface.encode()[:15])
source_mac = fcntl.ioctl(ioctl_sock.fileno(), 0x8927, ifreq)[18:24]
frame = (
    b"\xff" * 6
    + source_mac
    + struct.pack("!H", 0x0806)
    + struct.pack("!HHBBH", 1, 0x0800, 6, 4, 1)
    + source_mac
    + socket.inet_aton(source_ip)
    + b"\x00" * 6
    + socket.inet_aton(target_ip)
)
raw = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(0x0806))
raw.bind((iface, 0))
raw.setblocking(False)
raw.send(frame)
deadline = time.time() + 2.0
while time.time() < deadline:
    readable, _, _ = select.select([raw], [], [], deadline - time.time())
    if not readable:
        break
    data = raw.recv(2048)
    if len(data) < 42 or data[12:14] != b"\x08\x06":
        continue
    op = struct.unpack("!H", data[20:22])[0]
    sender_ip = socket.inet_ntoa(data[28:32])
    if op == 2 and sender_ip == target_ip:
        sys.exit(0)
sys.exit(1)
PY
    then
      note "raw ARP L2 probe passed: ${host_iface} can reach ${target_netdev} (${target_ip})"
    else
      die "raw ARP L2 probe failed: ${host_iface} did not receive an ARP reply from ${target_netdev} (${target_ip}); verify physical L2/VLAN wiring or set HF_PACKET_SKIP_L2_PROBE=1"
    fi
  done
}
