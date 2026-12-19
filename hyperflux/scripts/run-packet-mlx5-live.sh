#!/usr/bin/env bash
set -euo pipefail

# Runs ignored Packet live tests against a physical Mellanox/NVIDIA mlx5 NIC
# through DPDK's PCI PMD.
#
# Topology:
#   Linux TCP peer:   HF_PACKET_HOST_IFACE with 10.77.0.1/24
#   DPDK mlx5 PMD:    HF_PACKET_DPDK_PCI_ADDR, one RX/TX queue
#   Packet VMs:       02:00:00:00:77:02+ / 10.77.0.2+
#
# The Linux peer interface must be on the same physical L2 as the DPDK NIC.
# A local two-port setup works when the two ports are connected through the
# same switch/VLAN, or directly with an appropriate cable.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DPDK_BUILD_SCRIPT="${ROOT_DIR}/scripts/build-dpdk.sh"
MLX5_COMMON_SCRIPT="${ROOT_DIR}/scripts/packet-mlx5-common.sh"
HOST_IFACE="${HF_PACKET_HOST_IFACE:-}"
REMOTE_PEER="${HF_PACKET_REMOTE_PEER:-}"
REMOTE_IFACE="${HF_PACKET_REMOTE_IFACE:-ens1np0}"
if [[ -n "${REMOTE_PEER}" && "${REMOTE_PEER}" != *@* ]]; then
  REMOTE_PEER="$(id -un)@${REMOTE_PEER}"
fi
REMOTE_SSH_KEY="${HF_PACKET_REMOTE_SSH_KEY:-}"
if [[ -n "${REMOTE_PEER}" && -z "${REMOTE_SSH_KEY}" ]]; then
  for key in "${HOME}/.ssh/id_rsa" "${HOME}/.ssh/id_ed25519"; do
    if [[ -r "${key}" ]]; then
      REMOTE_SSH_KEY="${key}"
      break
    fi
  done
fi
# The sudo-run binary checks the peer against the caller's known hosts, not root's.
REMOTE_KNOWN_HOSTS="${HF_PACKET_REMOTE_KNOWN_HOSTS:-}"
if [[ -n "${REMOTE_PEER}" && -z "${REMOTE_KNOWN_HOSTS}" && -r "${HOME}/.ssh/known_hosts" ]]; then
  REMOTE_KNOWN_HOSTS="${HOME}/.ssh/known_hosts"
fi
PCI_ADDR_RAW="${HF_PACKET_DPDK_PCI_ADDR:-}"
HOST_CIDR="${HF_PACKET_HOST_CIDR:-10.77.0.1/24}"
HOST_IP="${HOST_CIDR%%/*}"
GUEST_IP="${HF_PACKET_GUEST_IP:-10.77.0.2}"
PACKET_NET_CIDR="${HF_PACKET_NET_CIDR:-10.77.0.0/24}"
DPDK_MTU="${HF_PACKET_DPDK_MTU:-1500}"
TEST_FILTER="${HF_PACKET_PCI_TEST_FILTER:-all}"
PREFLIGHT_ONLY="${HF_PACKET_PREFLIGHT_ONLY:-0}"
ADDED_HOST_CIDR=0
ADDED_REMOTE_HOST_CIDR=0
NFT_RULE_COMMENT=""
HOST_OFFLOAD_RESTORE_ARGS=()
HOST_ORIGINAL_MTU=""
REMOTE_ORIGINAL_MTU=""
PCI_MTU_RESTORE_ARGS=()

usage() {
  cat >&2 <<EOF
Usage: HF_PACKET_DPDK_PCI_ADDR=0000:9b:00.0 HF_PACKET_HOST_IFACE=enpXsY $(basename "$0") [--preflight-only]

Runs Packet VMs over a physical mlx5 DPDK PCI backend.

Required environment:
  HF_PACKET_DPDK_PCI_ADDR    PCI address of the mlx5 Ethernet function
  HF_PACKET_HOST_IFACE       Local Linux peer interface on the same physical L2

Remote peer alternative:
  HF_PACKET_REMOTE_PEER      SSH target for a remote Linux peer on the same physical L2
  HF_PACKET_REMOTE_IFACE     Remote peer interface (default: ens1np0)
  HF_PACKET_REMOTE_SSH_KEY   SSH identity file passed through to the sudo-run test
  HF_PACKET_REMOTE_KNOWN_HOSTS  known_hosts file for that SSH (default: the caller's)

Optional environment:
  HF_PACKET_HOST_CIDR        Temporary Linux peer CIDR (default: 10.77.0.1/24)
  HF_PACKET_NET_CIDR         Guest subnet for temporary firewall allow rule (default: 10.77.0.0/24)
  HF_PACKET_GUEST_IP         Guest IP used by the test fixture (default: 10.77.0.2)
  HF_PACKET_PCI_TEST_FILTER  Rust test filter (default: one-VM smoke, then multi-VM live)
  HF_PACKET_ALLOWED_CORES    Optional Fluxion --allowed-cores value
  HF_PACKET_CONTROL_CORE     Optional Fluxion --control-core value
  HF_PACKET_DATAPLANE_CORE   Optional Fluxion --dataplane-core value
  HF_PACKET_NET_CORE         Optional Fluxion --net-core value
  HF_PACKET_DPDK_PORT_ID     Optional Fluxion --dpdk-port-id value
  HF_PACKET_DPDK_RX_DESC     Optional Fluxion --dpdk-rx-desc value
  HF_PACKET_DPDK_TX_DESC     Optional Fluxion --dpdk-tx-desc value
  HF_PACKET_DPDK_MTU         Optional Fluxion --dpdk-mtu and peer link MTU (default: 1500)
  HF_PACKET_VM_MTU           Optional Packet VM requested MTU (default: 1500)
  HF_PACKET_VM_JUMBO_FRAME   Optional Packet VM jumbo policy: auto|enabled|disabled
  HF_PACKET_DPDK_EAL_ARGS    Extra PCI EAL args, split on shell whitespace
  HF_PACKET_PREFLIGHT_ONLY   1 to verify topology/build prerequisites without mutating host state
  HF_PACKET_HUGEPAGES        Required free 2MiB hugepages for PCI PMD (default: 128)
  HF_PACKET_SKIP_L2_PROBE    1 to skip raw ARP peer-to-PCI L2 probing

Safety overrides:
  HF_PACKET_ALLOW_DEFAULT_ROUTE_IFACE=1   Allow HOST_IFACE to carry a default route
  HF_PACKET_ALLOW_DEFAULT_ROUTE_PCI=1     Allow PCI netdev to carry a default route
  HF_PACKET_ALLOW_CONFIGURED_HOST_IFACE=1 Allow HOST_IFACE with existing IPv4 addresses
  HF_PACKET_ALLOW_CONFIGURED_PCI=1        Allow PCI netdev with existing IPv4 addresses
  HF_PACKET_MANAGE_HUGEPAGES=1            Temporarily raise nr_hugepages for a full run
EOF
}

note() {
  echo "[packet-mlx5-live] $*" >&2
}

die() {
  echo "[packet-mlx5-live] error: $*" >&2
  exit 1
}

run_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo "$@"
  fi
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is required"
}

source "${MLX5_COMMON_SCRIPT}"

cleanup() {
  cleanup_firewall
  restore_host_offloads
  cleanup_remote_peer
  restore_host_mtu
  restore_pci_mtu
  if [[ "${ADDED_HOST_CIDR}" == "1" ]]; then
    run_root ip addr del "${HOST_CIDR}" dev "${HOST_IFACE}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${HOST_IFACE}" ]]; then
    local octet
    for octet in {2..10}; do
      run_root ip neigh del "10.77.0.${octet}" dev "${HOST_IFACE}" >/dev/null 2>&1 || true
    done
  fi
  hf_packet_restore_hugepages
}

set_host_mtu() {
  [[ -n "${HOST_IFACE}" ]] || return 0
  HOST_ORIGINAL_MTU="$(cat "/sys/class/net/${HOST_IFACE}/mtu" 2>/dev/null || true)"
  if [[ -n "${HOST_ORIGINAL_MTU}" && "${HOST_ORIGINAL_MTU}" != "${DPDK_MTU}" ]]; then
    note "setting ${HOST_IFACE} MTU ${DPDK_MTU} for DPDK peer path"
    run_root ip link set "${HOST_IFACE}" mtu "${DPDK_MTU}"
  fi
}

restore_host_mtu() {
  if [[ -z "${HOST_IFACE}" || -z "${HOST_ORIGINAL_MTU}" ]]; then
    return
  fi
  ip link show "${HOST_IFACE}" >/dev/null 2>&1 || return
  run_root ip link set "${HOST_IFACE}" mtu "${HOST_ORIGINAL_MTU}" >/dev/null 2>&1 || true
  HOST_ORIGINAL_MTU=""
}

snapshot_pci_mtu() {
  PCI_MTU_RESTORE_ARGS=()
  local netdev mtu
  for netdev in "${PCI_NETDEVS[@]}"; do
    mtu="$(cat "/sys/class/net/${netdev}/mtu" 2>/dev/null || true)"
    [[ -n "${mtu}" ]] || continue
    PCI_MTU_RESTORE_ARGS+=("${netdev}:${mtu}")
  done
}

restore_pci_mtu() {
  local entry netdev mtu
  for entry in "${PCI_MTU_RESTORE_ARGS[@]}"; do
    netdev="${entry%%:*}"
    mtu="${entry#*:}"
    ip link show "${netdev}" >/dev/null 2>&1 || continue
    run_root ip link set "${netdev}" mtu "${mtu}" >/dev/null 2>&1 || true
  done
  PCI_MTU_RESTORE_ARGS=()
}

remote_run() {
  local args=(-o BatchMode=yes -o ConnectTimeout=8)
  if [[ -n "${REMOTE_SSH_KEY}" ]]; then
    args+=(-i "${REMOTE_SSH_KEY}" -o IdentitiesOnly=yes)
  fi
  ssh "${args[@]}" "${REMOTE_PEER}" "$@"
}

remote_run_root() {
  remote_run sudo -n "$@"
}

remote_iface_has_cidr() {
  remote_run ip -4 -o addr show dev "${REMOTE_IFACE}" \
    | awk '{ print $4 }' \
    | grep -Fxq "$1"
}

remote_first_iface_ipv4() {
  remote_run ip -4 -o addr show dev "${REMOTE_IFACE}" scope global \
    | awk 'NR == 1 { split($4, a, "/"); print a[1] }'
}

check_remote_peer() {
  [[ -n "${REMOTE_PEER}" ]] || return 0
  remote_run true >/dev/null
  remote_run_root true >/dev/null
  remote_run ip link show "${REMOTE_IFACE}" >/dev/null \
    || die "remote peer ${REMOTE_PEER} has no interface ${REMOTE_IFACE}"
  note "remote peer ${REMOTE_PEER}:${REMOTE_IFACE} is reachable with passwordless sudo"
}

probe_remote_peer_l2_to_pci() {
  [[ -n "${REMOTE_PEER}" ]] || return 0
  local target_netdev target_ip remote_ip
  target_netdev="${PCI_NETDEVS[0]}"
  target_ip="$(hf_packet_first_iface_ipv4 "${target_netdev}")"
  remote_ip="$(remote_first_iface_ipv4 || true)"
  if [[ -z "${target_ip}" || -z "${remote_ip}" ]]; then
    note "skipping remote L2 probe: ${target_netdev} or ${REMOTE_PEER}:${REMOTE_IFACE} has no IPv4 address"
    return
  fi
  if remote_run ping -c 2 -W 1 -I "${REMOTE_IFACE}" "${target_ip}" >/dev/null; then
    note "remote L2/IP probe passed: ${REMOTE_PEER}:${REMOTE_IFACE} (${remote_ip}) can reach ${target_netdev} (${target_ip})"
  else
    die "remote L2/IP probe failed: ${REMOTE_PEER}:${REMOTE_IFACE} did not reach ${target_netdev} (${target_ip})"
  fi
}

setup_remote_peer() {
  [[ -n "${REMOTE_PEER}" ]] || return 0
  REMOTE_ORIGINAL_MTU="$(remote_run cat "/sys/class/net/${REMOTE_IFACE}/mtu" 2>/dev/null || true)"
  remote_run_root ip link set "${REMOTE_IFACE}" mtu "${DPDK_MTU}" up
  if remote_iface_has_cidr "${HOST_CIDR}"; then
    note "${REMOTE_PEER}:${REMOTE_IFACE} already has ${HOST_CIDR}; leaving it in place after the test"
  else
    note "adding temporary ${HOST_CIDR} to ${REMOTE_PEER}:${REMOTE_IFACE}"
    remote_run_root ip addr add "${HOST_CIDR}" dev "${REMOTE_IFACE}"
    ADDED_REMOTE_HOST_CIDR=1
  fi

  local route_dev
  route_dev="$(remote_run ip route get "${GUEST_IP}" 2>/dev/null \
    | awk '{ for (i = 1; i <= NF; i++) if ($i == "dev") { print $(i + 1); exit } }' || true)"
  [[ "${route_dev}" == "${REMOTE_IFACE}" ]] \
    || die "${GUEST_IP} routes through ${route_dev:-unknown} on ${REMOTE_PEER}, not ${REMOTE_IFACE}"
}

cleanup_remote_peer() {
  if [[ -n "${REMOTE_ORIGINAL_MTU}" && -n "${REMOTE_PEER}" ]]; then
    remote_run_root ip link set "${REMOTE_IFACE}" mtu "${REMOTE_ORIGINAL_MTU}" >/dev/null 2>&1 || true
    REMOTE_ORIGINAL_MTU=""
  fi
  if [[ "${ADDED_REMOTE_HOST_CIDR}" == "1" && -n "${REMOTE_PEER}" ]]; then
    remote_run_root ip addr del "${HOST_CIDR}" dev "${REMOTE_IFACE}" >/dev/null 2>&1 || true
    ADDED_REMOTE_HOST_CIDR=0
  fi
}

cleanup_firewall() {
  if [[ -z "${NFT_RULE_COMMENT}" ]] || ! command -v nft >/dev/null; then
    return
  fi

  while read -r handle; do
    [[ -n "${handle}" ]] || continue
    run_root nft delete rule ip filter INPUT handle "${handle}" >/dev/null 2>&1 || true
  done < <(
    run_root nft -a list chain ip filter INPUT 2>/dev/null \
      | awk -v comment="${NFT_RULE_COMMENT}" '
          index($0, comment) {
            for (i = 1; i <= NF; i++) {
              if ($i == "handle") {
                print $(i + 1)
              }
            }
          }
        '
  )
  NFT_RULE_COMMENT=""
}

install_firewall_allow() {
  if [[ "${HF_PACKET_SKIP_FIREWALL:-0}" == "1" ]]; then
    note "skipping temporary firewall allow rule"
    return
  fi
  if ! command -v nft >/dev/null; then
    note "nft not found; continuing without temporary firewall allow rule"
    return
  fi
  if ! run_root nft list chain ip filter INPUT >/dev/null 2>&1; then
    return
  fi

  NFT_RULE_COMMENT="hyperflux-packet-mlx5-live-$$"
  if run_root nft insert rule ip filter INPUT \
    iifname "${HOST_IFACE}" \
    ip saddr "${PACKET_NET_CIDR}" \
    ip daddr "${HOST_IP}" \
    tcp dport 34001 \
    counter accept \
    comment "${NFT_RULE_COMMENT}" >/dev/null 2>&1; then
    note "installed temporary nftables allow rule for ${PACKET_NET_CIDR} -> ${HOST_IP}:34001/tcp on ${HOST_IFACE}"
  else
    NFT_RULE_COMMENT=""
    note "could not install temporary nftables allow rule; host firewall may block guest-to-host TCP"
  fi
}

snapshot_host_offloads() {
  HOST_OFFLOAD_RESTORE_ARGS=()
  command -v ethtool >/dev/null || return

  local feature value restore_name
  while read -r feature value _; do
    case "${feature}" in
      rx-checksumming:) restore_name="rx" ;;
      tx-checksumming:) restore_name="tx" ;;
      tcp-segmentation-offload:) restore_name="tso" ;;
      generic-segmentation-offload:) restore_name="gso" ;;
      generic-receive-offload:) restore_name="gro" ;;
      *) continue ;;
    esac
    if [[ "${value}" == "on" || "${value}" == "off" ]]; then
      HOST_OFFLOAD_RESTORE_ARGS+=("${restore_name}" "${value}")
    fi
  done < <(ethtool -k "${HOST_IFACE}" 2>/dev/null || true)
}

restore_host_offloads() {
  if [[ "${#HOST_OFFLOAD_RESTORE_ARGS[@]}" -eq 0 ]] || ! command -v ethtool >/dev/null; then
    return
  fi
  ip link show "${HOST_IFACE}" >/dev/null 2>&1 || return
  run_root ethtool -K "${HOST_IFACE}" "${HOST_OFFLOAD_RESTORE_ARGS[@]}" >/dev/null 2>&1 || true
}

route_probe_without_mutation() {
  if hf_packet_iface_has_cidr "${HOST_IFACE}" "${HOST_CIDR}"; then
    local route_dev
    route_dev="$(ip route get "${GUEST_IP}" 2>/dev/null | awk '{ for (i = 1; i <= NF; i++) if ($i == "dev") { print $(i + 1); exit } }' || true)"
    [[ "${route_dev}" == "${HOST_IFACE}" ]] || die "${GUEST_IP} routes through ${route_dev:-unknown}, not ${HOST_IFACE}"
    note "${GUEST_IP} already routes through ${HOST_IFACE}"
  else
    note "skipping route probe: ${HOST_CIDR} is not configured; the full run adds it temporarily"
  fi
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi
if [[ "${1:-}" == "--preflight-only" ]]; then
  PREFLIGHT_ONLY=1
  shift
fi
if [[ "$#" -ne 0 ]]; then
  usage
  exit 2
fi

require_cmd ip
require_cmd cargo
require_cmd find
require_cmd sort
require_cmd awk
require_cmd pkg-config
if [[ -n "${REMOTE_PEER}" ]]; then
  require_cmd ssh
fi

[[ -n "${PCI_ADDR_RAW}" ]] || die "HF_PACKET_DPDK_PCI_ADDR is required"
if [[ -z "${REMOTE_PEER}" ]]; then
  [[ -n "${HOST_IFACE}" ]] || die "HF_PACKET_HOST_IFACE is required unless HF_PACKET_REMOTE_PEER is set"
fi

PCI_ADDR="$(hf_packet_normalize_pci_addr "${PCI_ADDR_RAW}")"
[[ -e "/sys/bus/pci/devices/${PCI_ADDR}" ]] || die "PCI device ${PCI_ADDR} does not exist"
if [[ -z "${REMOTE_PEER}" ]]; then
  ip link show "${HOST_IFACE}" >/dev/null 2>&1 || die "host peer interface ${HOST_IFACE} does not exist"
else
  check_remote_peer
fi

if [[ ! "${HOST_CIDR}" =~ ^10\.77\.0\.1/ ]]; then
  die "HF_PACKET_HOST_CIDR=${HOST_CIDR} is unsupported; guest fixtures currently target host IP 10.77.0.1"
fi
if [[ "${GUEST_IP}" != "10.77.0.2" ]]; then
  die "HF_PACKET_GUEST_IP=${GUEST_IP} is unsupported; guest fixtures currently target 10.77.0.2"
fi
if [[ ! "${PACKET_NET_CIDR}" =~ ^10\.77\.0\.0/ ]]; then
  die "HF_PACKET_NET_CIDR=${PACKET_NET_CIDR} is unsupported; guest fixtures currently target 10.77.0.0/24"
fi
if [[ ! -e /dev/kvm ]]; then
  die "/dev/kvm is missing; Packet physical validation needs KVM"
fi

mapfile -t PCI_NETDEVS < <(hf_packet_pci_netdevs "${PCI_ADDR}")
if [[ "${#PCI_NETDEVS[@]}" -eq 0 ]]; then
  die "PCI device ${PCI_ADDR} exposes no Linux netdev; verify this is an Ethernet mlx5 function"
fi

for netdev in "${PCI_NETDEVS[@]}"; do
  if [[ -n "${HOST_IFACE}" && "${netdev}" == "${HOST_IFACE}" ]]; then
    die "HF_PACKET_HOST_IFACE must be a separate peer interface, not ${netdev} from ${PCI_ADDR}"
  fi
  if hf_packet_iface_is_default_route "${netdev}" && [[ "${HF_PACKET_ALLOW_DEFAULT_ROUTE_PCI:-0}" != "1" ]]; then
    die "PCI netdev ${netdev} carries a default route; set HF_PACKET_ALLOW_DEFAULT_ROUTE_PCI=1 only if this is intentional"
  fi
  if hf_packet_iface_has_ipv4 "${netdev}" && [[ "${HF_PACKET_ALLOW_CONFIGURED_PCI:-0}" != "1" ]]; then
    die "PCI netdev ${netdev} has IPv4 addresses; remove them or set HF_PACKET_ALLOW_CONFIGURED_PCI=1"
  fi
done

if [[ -z "${REMOTE_PEER}" ]]; then
  if hf_packet_iface_is_default_route "${HOST_IFACE}" && [[ "${HF_PACKET_ALLOW_DEFAULT_ROUTE_IFACE:-0}" != "1" ]]; then
    die "host peer ${HOST_IFACE} carries a default route; set HF_PACKET_ALLOW_DEFAULT_ROUTE_IFACE=1 only if this is intentional"
  fi
  if hf_packet_iface_has_ipv4 "${HOST_IFACE}" && ! hf_packet_iface_has_cidr "${HOST_IFACE}" "${HOST_CIDR}" \
    && [[ "${HF_PACKET_ALLOW_CONFIGURED_HOST_IFACE:-0}" != "1" ]]; then
    die "host peer ${HOST_IFACE} already has IPv4 addresses; choose a test peer or set HF_PACKET_ALLOW_CONFIGURED_HOST_IFACE=1"
  fi
fi

if [[ "${PREFLIGHT_ONLY}" == "1" ]]; then
  hf_packet_check_dpdk_build_no_mutation
  hf_packet_check_hugepages_no_mutation
  if [[ -n "${REMOTE_PEER}" ]]; then
    probe_remote_peer_l2_to_pci
    note "preflight passed for PCI ${PCI_ADDR} (${PCI_NETDEVS[*]}) and remote peer ${REMOTE_PEER}:${REMOTE_IFACE}; no host state was changed"
  else
    hf_packet_probe_peer_l2_to_pci "${HOST_IFACE}" "${PCI_NETDEVS[@]}"
    route_probe_without_mutation
    note "preflight passed for PCI ${PCI_ADDR} (${PCI_NETDEVS[*]}) and host peer ${HOST_IFACE}; no host state was changed"
  fi
  exit 0
fi

if [[ "${EUID}" -ne 0 ]]; then
  require_cmd sudo
  if ! sudo -n ip link show >/dev/null 2>&1 || ! sudo -n env true >/dev/null 2>&1; then
    sudo -v || die "sudo is required for physical interface setup and DPDK access"
  fi
elif [[ -n "${SUDO_USER:-}" ]]; then
  note "running the whole script as root; Cargo artifacts may become root-owned. Prefer running this script as a normal user."
fi

if [[ -n "${REMOTE_PEER}" ]]; then
  probe_remote_peer_l2_to_pci
else
  hf_packet_probe_peer_l2_to_pci "${HOST_IFACE}" "${PCI_NETDEVS[@]}"
fi

trap 'set +e; cleanup' EXIT
snapshot_pci_mtu
hf_packet_ensure_hugepages
if [[ -n "${REMOTE_PEER}" ]]; then
  setup_remote_peer
else
  set_host_mtu
  run_root ip link set "${HOST_IFACE}" up
  if hf_packet_iface_has_cidr "${HOST_IFACE}" "${HOST_CIDR}"; then
    note "${HOST_IFACE} already has ${HOST_CIDR}; leaving it in place after the test"
  else
    note "adding temporary ${HOST_CIDR} to ${HOST_IFACE}"
    run_root ip addr add "${HOST_CIDR}" dev "${HOST_IFACE}"
    ADDED_HOST_CIDR=1
  fi
  install_firewall_allow

  note "verifying ${GUEST_IP} routes through ${HOST_IFACE}"
  route_dev="$(ip route get "${GUEST_IP}" | awk '{ for (i = 1; i <= NF; i++) if ($i == "dev") { print $(i + 1); exit } }')"
  [[ "${route_dev}" == "${HOST_IFACE}" ]] || die "${GUEST_IP} routes through ${route_dev:-unknown}, not ${HOST_IFACE}"

  if command -v ethtool >/dev/null; then
    note "disabling software offloads on ${HOST_IFACE}"
    snapshot_host_offloads
    run_root ethtool -K "${HOST_IFACE}" tx off rx off tso off gso off gro off >/dev/null 2>&1 || true
  fi
fi

PKG_CONFIG_PATH="$(hf_packet_resolve_dpdk_pkg_config_path)"
export PKG_CONFIG_PATH
export HF_PACKET_DPDK_PCI_ADDR="${PCI_ADDR}"
export HF_PACKET_DPDK_EXPECT_DRIVER="${HF_PACKET_DPDK_EXPECT_DRIVER:-mlx5}"

cd "${ROOT_DIR}"
note "building packet_pci_live with dpdk-net/testing"
cargo test -p fluxion \
  --features "dpdk-net testing" \
  --test packet_pci_live \
  --no-run

TEST_BIN="$(
  find target/debug/deps -maxdepth 1 -type f -perm /111 -name 'packet_pci_live-*' \
    -printf '%T@ %p\n' \
    | sort -n \
    | tail -n 1 \
    | awk '{print $2}'
)"

if [[ -z "${TEST_BIN}" ]]; then
  die "failed to locate compiled packet_pci_live test binary"
fi

TEST_ENV=(
  "HF_PACKET_DPDK_PCI_ADDR=${HF_PACKET_DPDK_PCI_ADDR}"
  "HF_PACKET_DPDK_EXPECT_DRIVER=${HF_PACKET_DPDK_EXPECT_DRIVER}"
  "HF_PACKET_DPDK_PORT_ID=${HF_PACKET_DPDK_PORT_ID:-}"
  "HF_PACKET_DPDK_RX_DESC=${HF_PACKET_DPDK_RX_DESC:-}"
  "HF_PACKET_DPDK_TX_DESC=${HF_PACKET_DPDK_TX_DESC:-}"
  "HF_PACKET_DPDK_MTU=${HF_PACKET_DPDK_MTU:-}"
  "HF_PACKET_VM_MTU=${HF_PACKET_VM_MTU:-}"
  "HF_PACKET_VM_JUMBO_FRAME=${HF_PACKET_VM_JUMBO_FRAME:-}"
  "HF_PACKET_DPDK_EAL_ARGS=${HF_PACKET_DPDK_EAL_ARGS:-}"
  "HF_PACKET_ALLOWED_CORES=${HF_PACKET_ALLOWED_CORES:-}"
  "HF_PACKET_CONTROL_CORE=${HF_PACKET_CONTROL_CORE:-}"
  "HF_PACKET_DATAPLANE_CORE=${HF_PACKET_DATAPLANE_CORE:-}"
  "HF_PACKET_NET_CORE=${HF_PACKET_NET_CORE:-}"
  "HF_PACKET_REMOTE_PEER=${REMOTE_PEER}"
  "HF_PACKET_REMOTE_SSH_KEY=${REMOTE_SSH_KEY}"
  "HF_PACKET_REMOTE_KNOWN_HOSTS=${REMOTE_KNOWN_HOSTS}"
)

run_packet_pci_test() {
  local filter="$1"
  note "running ${TEST_BIN} under sudo with HF_PACKET_DPDK_PCI_ADDR=${PCI_ADDR} filter=${filter}"
  run_root env "${TEST_ENV[@]}" \
    "${TEST_BIN}" "${filter}" --ignored --nocapture --test-threads=1
}

if [[ "${TEST_FILTER}" == "all" ]]; then
  for filter in packet_pci_guest_host_live packet_pci_multi_vm_live; do
    run_packet_pci_test "${filter}"
  done
else
  run_packet_pci_test "${TEST_FILTER}"
fi
