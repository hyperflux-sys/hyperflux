# shellcheck shell=bash
#
# scripts/testbed.sh — where an experiment's load generators run relative to
# the server under test. Shared by every networked harness:
#
#   scripts/run-colocation-scenario.sh   HyperFlux (Fluxion + Packet)
#   bench/memcached-hyperflux/run.sh     HyperFlux, direct memcached
#   bench/{fc,ch}-{memcached,x264}/run.sh, bench/fc-{webserver,tpch}/run.sh
#                                        Firecracker / Cloud Hypervisor baselines
#   eval/resource-efficiency/run.py      HyperFlux, native peer (via `testbed_query`)
#
# Sourced, not executed. Callers may define note() and die() first.
#
# HF_TESTBED selects the testbed:
#
#   same-host (default)  Load generators share the server. HyperFlux uses a
#                        veth pair; baselines put the host address on each
#                        TAP. This is the historical path and is unchanged.
#   <name> | <path>      A two-host profile, eval/common/testbeds/<name>.env or
#                        an explicit .env path. The VMs run on the server (the
#                        host running the harness), load generators run on the
#                        client host over SSH, and traffic crosses one physical
#                        link: Fluxion drives the server port with the DPDK mlx5
#                        PMD; baseline TAPs join a bridge on the same port.
#
# Everything machine-specific lives in the profile. The experiment subnets
# (TESTBED_HOST_CIDRS below) are private to the experiments and the same on
# every testbed, so a new pair of servers needs a new profile and nothing else.
#
# Host preparation (addresses, bridge, hugepages) is an explicit, separate
# step: scripts/testbed-host.sh derives it from the profile, and
# eval/common/testbeds/README.md documents it. This file only checks it. The
# objects a harness always created per run (TAPs, the Fluxion process, the
# clock responder) are still created per run.

_TESTBED_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TESTBED_REPO_ROOT="$(cd "${_TESTBED_DIR}/.." && pwd)"
DPDK_BUILD_SCRIPT="${DPDK_BUILD_SCRIPT:-${TESTBED_REPO_ROOT}/hyperflux/scripts/build-dpdk.sh}"
# shellcheck source=hyperflux/scripts/packet-mlx5-common.sh
source "${TESTBED_REPO_ROOT}/hyperflux/scripts/packet-mlx5-common.sh"

declare -F note >/dev/null || note() { printf '[testbed] %s\n' "$*" >&2; }
declare -F die >/dev/null || die() { printf '[testbed] ERROR: %s\n' "$*" >&2; exit 1; }

HF_TESTBED="${HF_TESTBED:-same-host}"
TESTBED_TOPOLOGY="same-host"
TESTBED_PROFILE_PATH=""
TESTBED_CLOCK_PID=0
TESTBED_DRIVER_PID=""
TESTBED_DRIVER_MARKER="hf-testbed-driver-exec"
TESTBED_SSH_OPTS=(-n -o BatchMode=yes -o ConnectTimeout=10)
# Load-generator addresses the runners expect, one per experiment subnet: the
# HyperFlux Packet peer, then the HOST_IP defaults of fc-memcached,
# fc-webserver, ch-memcached (and fc-tpch), fc-x264 and ch-x264. Same-host
# runs put them on veths and TAPs; two-host clients hold them on the NIC.
# shellcheck disable=SC2034  # read by testbed-host.sh
TESTBED_HOST_CIDRS=(10.77.0.1/24 172.31.250.1/30 172.31.251.1/30
  172.31.252.1/30 172.31.253.1/30 172.31.254.1/30)

# ── profile ────────────────────────────────────────────────────────────

testbed_load() {
  if [[ "${HF_TESTBED}" == "same-host" ]]; then
    return
  fi
  local profile="${HF_TESTBED}"
  if [[ "${profile}" != */* && "${profile}" != *.env ]]; then
    profile="${TESTBED_REPO_ROOT}/eval/common/testbeds/${profile}.env"
  fi
  [[ -r "${profile}" ]] || die "HF_TESTBED=${HF_TESTBED}: profile ${profile} not found"
  # shellcheck source=/dev/null
  source "${profile}"
  TESTBED_PROFILE_PATH="${profile}"
  [[ "${TESTBED_TOPOLOGY}" == "two-host" ]] \
    || die "${profile}: TESTBED_TOPOLOGY must be two-host (same-host needs no profile)"

  local var
  for var in TESTBED_NAME TESTBED_SERVER_HOST TESTBED_CLIENT_SSH TESTBED_CLIENT_IFACE \
      TESTBED_CLIENT_CORES TESTBED_CLOCK_BIND; do
    [[ -n "${!var:-}" ]] || die "${profile}: ${var} is required"
  done
  if [[ -n "${TESTBED_SERVER_DPDK_PCI:-}" ]]; then
    TESTBED_SERVER_DPDK_PCI="$(hf_packet_normalize_pci_addr "${TESTBED_SERVER_DPDK_PCI}")"
  fi
  TESTBED_SERVER_BRIDGE="${TESTBED_SERVER_BRIDGE:-}"
  TESTBED_SERVER_HUGEPAGES="${TESTBED_SERVER_HUGEPAGES:-128}"
  TESTBED_SERVER_DPDK_MTU="${TESTBED_SERVER_DPDK_MTU:-1500}"
  TESTBED_SERVER_CPUS="${TESTBED_SERVER_CPUS:-}"
  local cpus
  cpus="$(testbed_cpu_list "${TESTBED_SERVER_CPUS}")" || exit 1
  IFS=, read -r -a TESTBED_SERVER_CPU_MAP <<<"${cpus}"
  TESTBED_CLOCK_MAX_ERROR_US="${TESTBED_CLOCK_MAX_ERROR_US:-50}"
  TESTBED_CLOCK_CORE="${TESTBED_CLOCK_CORE:-}"
  # Short hostname of the client, from [user@]host[.domain] unless set.
  TESTBED_CLIENT_HOST="${TESTBED_CLIENT_HOST:-${TESTBED_CLIENT_SSH##*@}}"
  TESTBED_CLIENT_HOST="${TESTBED_CLIENT_HOST%%.*}"
  # Per-run override of the client CPU set; the profile holds the default.
  TESTBED_CLIENT_CORES="${HF_TESTBED_CLIENT_CORES:-${TESTBED_CLIENT_CORES}}"
  note "testbed ${TESTBED_NAME} (${profile}): server=${TESTBED_SERVER_HOST} client=${TESTBED_CLIENT_SSH}:${TESTBED_CLIENT_IFACE} client_cores=${TESTBED_CLIENT_CORES}"
}

# ── server CPU numbering ───────────────────────────────────────────────
#
# Harnesses number server CPUs from 0 (defaults such as FC_CORES=0-7 and
# resource efficiency's 0-12, and the core knobs an orchestrator or a user
# sets). A profile's TESTBED_SERVER_CPUS lists the server CPUs those numbers
# stand for, in order: harness CPU n is its n-th entry, counted from 0. That
# moves every runner onto the CPUs the profile picks, such as one NUMA node,
# without changing a default. Without the key, harness CPU n is CPU n, as on
# one host. Load-generator and housekeeping CPUs are not renumbered.

TESTBED_SERVER_CPU_MAP=()

# testbed_cpu_list LIST: "0-3,8" with ranges expanded, in order: "0,1,2,3,8".
testbed_cpu_list() {
  local part lo hi cpu
  local -a parts expanded=()
  IFS=, read -r -a parts <<<"$1"
  for part in "${parts[@]}"; do
    lo="${part%-*}" hi="${part#*-}"
    [[ "${lo}" =~ ^[0-9]+$ && "${hi}" =~ ^[0-9]+$ ]] || die "CPU list '$1' is not of the form 0-3,8"
    for ((cpu = lo; cpu <= hi; cpu++)); do expanded+=("${cpu}"); done
  done
  (IFS=,; printf '%s\n' "${expanded[*]}")
}

# CPUs on stdin, one per line, as a sorted list with ranges: "0-3,8".
testbed_cpu_compress() {
  sort -n -u | awk '
    function flush() { out = out sep (lo == hi ? lo : lo "-" hi); sep = "," }
    NR == 1 { lo = hi = $1; next }
    $1 == hi + 1 { hi = $1; next }
    { flush(); lo = hi = $1 }
    END { if (NR) { flush(); print out } }'
}

testbed_has_server_cpus() {
  ((${#TESTBED_SERVER_CPU_MAP[@]} > 0))
}

# testbed_server_cpus LIST: the server CPUs that harness CPUs LIST stand for.
testbed_server_cpus() {
  testbed_has_server_cpus || { printf '%s\n' "$1"; return 0; }
  local list cpu n="${#TESTBED_SERVER_CPU_MAP[@]}"
  local -a mapped=()
  list="$(testbed_cpu_list "$1")" || exit 1
  for cpu in ${list//,/ }; do
    ((cpu < n)) || die "harness CPU ${cpu} is past the ${n} CPUs of TESTBED_SERVER_CPUS (${TESTBED_PROFILE_PATH})"
    mapped+=("${TESTBED_SERVER_CPU_MAP[cpu]}")
  done
  (IFS=,; printf '%s\n' "${mapped[*]}")
}

# testbed_map_server_cpus VAR...: renumber each set variable, a list of
# harness CPUs, to the server CPUs it stands for. Call once per variable.
testbed_map_server_cpus() {
  testbed_has_server_cpus || return 0
  local _var _cpus
  for _var in "$@"; do
    [[ -n "${!_var:-}" ]] || continue
    _cpus="$(testbed_server_cpus "${!_var}")" || exit 1
    note "${_var}=${!_var}: server CPUs ${_cpus}"
    printf -v "${_var}" '%s' "${_cpus}"
  done
}

testbed_is_two_host() {
  [[ "${TESTBED_TOPOLOGY}" == "two-host" ]]
}

testbed_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo "$@"
  fi
}

# ── read-only checks of the manual setup ───────────────────────────────

testbed_ipv4_to_int() {
  local a b c d
  IFS=. read -r a b c d <<<"$1"
  printf '%s\n' "$(((a << 24) | (b << 16) | (c << 8) | d))"
}

# testbed_cidr_contains CIDR IP
testbed_cidr_contains() {
  local prefix="${1#*/}" mask
  mask=$(((0xffffffff << (32 - prefix)) & 0xffffffff))
  (((($(testbed_ipv4_to_int "${1%/*}") ^ $(testbed_ipv4_to_int "$2")) & mask) == 0))
}

# Only the guests may answer for an experiment subnet. Addresses outside it,
# such as the site's own address on the experiment port, can stay.
testbed_require_no_server_address_in() {
  local cidr="$1" iface addr
  while read -r iface addr; do
    ! testbed_cidr_contains "${cidr}" "${addr%/*}" \
      || die "server interface ${iface} has ${addr}, inside the experiment subnet ${cidr}; remove it so only the guests answer there"
  done < <(ip -4 -o addr show | awk '{print $2, $4}')
}

# Interrupt coalescing that holds packets back, from `ethtool -c` output on
# stdin, as "NAME WANTED CURRENT" lines in `ethtool -C` terms: adaptive
# moderation off, no wait in microseconds, an interrupt from the first frame.
# Settings the driver lacks (n/a) are skipped. Adaptive moderation doubled to
# tripled p99 latency on another testbed; a static wait adds to every packet.
testbed_coalescing_changes() {
  awk '
    /^Adaptive RX:/ { if ($3 == "on") print "adaptive-rx off on"; if ($5 == "on") print "adaptive-tx off on" }
    /^(rx|tx)-usecs:/ && $2 ~ /^[0-9]+$/ && $2 + 0 != 0 { print substr($1, 1, length($1) - 1), 0, $2 }
    /^(rx|tx)-frames:/ && $2 ~ /^[0-9]+$/ && $2 + 0 > 1 { print substr($1, 1, length($1) - 1), 1, $2 }'
}

# The server's experiment port: an Ethernet mlx5 function.
testbed_require_server_port() {
  [[ -n "${TESTBED_SERVER_DPDK_PCI:-}" ]] \
    || die "${TESTBED_PROFILE_PATH}: TESTBED_SERVER_DPDK_PCI is empty; set it to the server's Ethernet mlx5 PCI function (see eval/common/testbeds/README.md)"
  [[ -d "/sys/bus/pci/devices/${TESTBED_SERVER_DPDK_PCI}" ]] \
    || die "server PCI function ${TESTBED_SERVER_DPDK_PCI} does not exist"
  local driver link_layer
  driver="$(basename "$(readlink "/sys/bus/pci/devices/${TESTBED_SERVER_DPDK_PCI}/driver" 2>/dev/null)" 2>/dev/null || true)"
  [[ "${driver}" == "mlx5_core" ]] \
    || die "server PCI function ${TESTBED_SERVER_DPDK_PCI} uses driver '${driver:-none}', expected mlx5_core"
  link_layer="$(cat "/sys/bus/pci/devices/${TESTBED_SERVER_DPDK_PCI}"/infiniband/*/ports/1/link_layer 2>/dev/null | head -1 || true)"
  [[ "${link_layer}" != "InfiniBand" ]] \
    || die "server PCI function ${TESTBED_SERVER_DPDK_PCI} is an InfiniBand port; the experiment link must be Ethernet"
  [[ -n "$(hf_packet_pci_netdevs "${TESTBED_SERVER_DPDK_PCI}")" ]] \
    || die "server PCI function ${TESTBED_SERVER_DPDK_PCI} has no network interface; check dmesg for a failed device"
}
