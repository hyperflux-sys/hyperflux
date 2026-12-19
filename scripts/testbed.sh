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

# Arguments are a command for the client's shell, which expands them there.
testbed_client() {
  # shellcheck disable=SC2029
  ssh "${TESTBED_SSH_OPTS[@]}" "${TESTBED_CLIENT_SSH}" "$@"
}

testbed_root() {
  if [[ "${EUID}" -eq 0 ]]; then
    "$@"
  else
    sudo "$@"
  fi
}

# Resolved profile values as KEY=VALUE lines, for callers in other languages.
testbed_query() {
  printf 'topology=%s\n' "${TESTBED_TOPOLOGY}"
  testbed_is_two_host || return 0
  local var
  for var in TESTBED_NAME TESTBED_PROFILE_PATH TESTBED_SERVER_HOST TESTBED_SERVER_DPDK_PCI \
      TESTBED_SERVER_DPDK_MTU TESTBED_SERVER_BRIDGE TESTBED_SERVER_CPUS TESTBED_CLIENT_SSH \
      TESTBED_CLIENT_IFACE TESTBED_CLIENT_CORES TESTBED_CLOCK_BIND TESTBED_CLOCK_CORE \
      TESTBED_CLOCK_MAX_ERROR_US; do
    printf '%s=%s\n' "${var}" "${!var}"
  done
}

testbed_metadata() {
  printf 'testbed=%s\n' "${HF_TESTBED}"
  printf 'testbed_topology=%s\n' "${TESTBED_TOPOLOGY}"
  testbed_is_two_host || return 0
  printf 'testbed_profile=%s\n' "${TESTBED_PROFILE_PATH}"
  printf 'testbed_server_host=%s\n' "$(hostname -s)"
  printf 'testbed_server_kernel=%s\n' "$(uname -r)"
  printf 'testbed_server_dpdk_pci=%s\n' "${TESTBED_SERVER_DPDK_PCI}"
  printf 'testbed_server_dpdk_mtu=%s\n' "${TESTBED_SERVER_DPDK_MTU}"
  printf 'testbed_server_bridge=%s\n' "${TESTBED_SERVER_BRIDGE}"
  printf 'testbed_server_cpus=%s\n' "${TESTBED_SERVER_CPUS}"
  printf 'testbed_client_ssh=%s\n' "${TESTBED_CLIENT_SSH}"
  printf 'testbed_client_host=%s\n' "$(testbed_client hostname -s 2>/dev/null || true)"
  printf 'testbed_client_kernel=%s\n' "$(testbed_client uname -r 2>/dev/null || true)"
  printf 'testbed_client_iface=%s\n' "${TESTBED_CLIENT_IFACE}"
  printf 'testbed_client_cores=%s\n' "${TESTBED_CLIENT_CORES}"
  # shellcheck disable=SC2153  # set by the profile
  printf 'testbed_clock_bind=%s\n' "${TESTBED_CLOCK_BIND}"
  printf 'testbed_clock_max_error_us=%s\n' "${TESTBED_CLOCK_MAX_ERROR_US}"
}

# ── read-only checks of the manual setup ───────────────────────────────

testbed_check_server_host() {
  [[ "$(hostname -s)" == "${TESTBED_SERVER_HOST}" ]] \
    || die "testbed ${TESTBED_NAME} runs its harness on the server ${TESTBED_SERVER_HOST}, not $(hostname -s)"
  testbed_client true \
    || die "cannot reach client ${TESTBED_CLIENT_SSH} with non-interactive SSH"
}

# The client writes into server-side directories (snapshots, driver output)
# and runs binaries the server built, so each must be one shared mount.
testbed_require_shared_path() {
  local dir marker shared=0
  # Absolute, because the client resolves the marker from its own home.
  dir="$(cd "$1" && pwd)" || die "no directory $1 to share with the client"
  marker="$(mktemp -p "${dir}" .testbed-shared.XXXXXX)" \
    || die "cannot create a marker in ${dir}"
  testbed_client test -e "$(printf '%q' "${marker}")" && shared=1
  rm -f "${marker}"
  [[ "${shared}" -eq 1 ]] \
    || die "client ${TESTBED_CLIENT_SSH} does not see ${dir} at the same path; see eval/common/testbeds/README.md (requirements)"
}

testbed_client_has_cidr() {
  testbed_client ip -4 -o addr show dev "${TESTBED_CLIENT_IFACE}" | awk '{print $4}' | grep -Fxq "$1"
}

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

testbed_require_client_iface() {
  testbed_client test -e "/sys/class/net/${TESTBED_CLIENT_IFACE}" \
    || die "client ${TESTBED_CLIENT_SSH} has no interface ${TESTBED_CLIENT_IFACE}; check the NIC there (scripts/testbed-host.sh inspect)"
  [[ -z "$(testbed_client ethtool -c "${TESTBED_CLIENT_IFACE}" 2>/dev/null | testbed_coalescing_changes)" ]] \
    || die "client ${TESTBED_CLIENT_IFACE} coalesces interrupts; run scripts/testbed-host.sh check on ${TESTBED_CLIENT_HOST}"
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

# HyperFlux: Fluxion owns the port through DPDK, hugepages are free, only the
# guests answer for the Packet subnet, and the client owns the Packet peer
# address on its NIC. Arguments: the client's CIDR, a guest IP, and directories
# the client must share.
testbed_preflight_fluxion() {
  testbed_is_two_host || return 0
  local host_cidr="$1" probe_ip="$2" route_dev mtu dir
  shift 2
  testbed_check_server_host
  testbed_require_server_port
  testbed_require_no_server_address_in "${host_cidr}"
  HF_PACKET_HUGEPAGES="${TESTBED_SERVER_HUGEPAGES}" \
    hf_packet_check_hugepages_no_mutation
  testbed_require_shared_path "${TESTBED_REPO_ROOT}"
  for dir in "$@"; do
    testbed_require_shared_path "${dir}"
  done

  testbed_require_client_iface
  testbed_client_has_cidr "${host_cidr}" \
    || die "client ${TESTBED_CLIENT_IFACE} lacks ${host_cidr}; run scripts/testbed-host.sh check on ${TESTBED_CLIENT_HOST}"
  route_dev="$(testbed_client ip route get "${probe_ip}" | awk '{for (i = 1; i <= NF; i++) if ($i == "dev") {print $(i + 1); exit}}')"
  [[ "${route_dev}" == "${TESTBED_CLIENT_IFACE}" ]] \
    || die "client routes ${probe_ip} via ${route_dev:-nothing}, not ${TESTBED_CLIENT_IFACE}"
  mtu="$(testbed_client cat "/sys/class/net/${TESTBED_CLIENT_IFACE}/mtu")"
  [[ "${mtu}" == "${TESTBED_SERVER_DPDK_MTU}" ]] \
    || die "client ${TESTBED_CLIENT_IFACE} MTU is ${mtu}; the server DPDK MTU is ${TESTBED_SERVER_DPDK_MTU}"
  note "testbed preflight passed: client ${TESTBED_CLIENT_SSH}:${TESTBED_CLIENT_IFACE} has ${host_cidr}, server port ${TESTBED_SERVER_DPDK_PCI}"
}

# Firecracker / Cloud Hypervisor: each run's TAP joins the server bridge that
# holds the same physical port, and the client owns the TAP subnet's host
# address. Arguments: host IP, prefix length, and directories the client
# must share (driver output).
testbed_preflight_kernel_net() {
  testbed_is_two_host || return 0
  local host_ip="$1" prefix="$2"
  shift 2
  testbed_check_server_host
  testbed_require_server_port
  local bridge="${TESTBED_SERVER_BRIDGE}" netdev master
  [[ -n "${bridge}" ]] \
    || die "${TESTBED_PROFILE_PATH}: TESTBED_SERVER_BRIDGE is empty; the Firecracker/Cloud Hypervisor runners need it"
  [[ -d "/sys/class/net/${bridge}/bridge" ]] || die "server bridge ${bridge} does not exist; run scripts/testbed-host.sh check here"
  testbed_require_no_server_address_in "${host_ip}/${prefix}"
  while read -r netdev; do
    [[ -n "${netdev}" ]] || continue
    master="$(basename "$(readlink "/sys/class/net/${netdev}/master" 2>/dev/null)" 2>/dev/null || true)"
    [[ "${master}" == "${bridge}" ]] \
      || die "server netdev ${netdev} (${TESTBED_SERVER_DPDK_PCI}) is not a port of ${bridge}"
    [[ -z "$(ethtool -c "${netdev}" 2>/dev/null | testbed_coalescing_changes)" ]] \
      || die "server ${netdev} coalesces interrupts; run scripts/testbed-host.sh check here"
  done < <(hf_packet_pci_netdevs "${TESTBED_SERVER_DPDK_PCI}")
  testbed_require_shared_path "${TESTBED_REPO_ROOT}"
  testbed_require_shared_path "${PWD}"
  local dir
  for dir in "$@"; do
    testbed_require_shared_path "${dir}"
  done
  testbed_require_client_iface
  testbed_client_has_cidr "${host_ip}/${prefix}" \
    || die "client ${TESTBED_CLIENT_IFACE} lacks ${host_ip}/${prefix}; run scripts/testbed-host.sh check on ${TESTBED_CLIENT_HOST}"
  note "testbed preflight passed: TAP joins ${bridge}; client ${TESTBED_CLIENT_SSH}:${TESTBED_CLIENT_IFACE} has ${host_ip}/${prefix}"
}

# ── HyperFlux (Fluxion) ────────────────────────────────────────────────

# DPDK pkg-config path for a two-host Fluxion build: AF_PACKET plus the mlx5
# PCI PMD. Builds the repo-local DPDK if it is missing.
testbed_dpdk_pkg_config_path() {
  hf_packet_resolve_dpdk_pkg_config_path
}

# The repo-local DPDK library directory for running a two-host Fluxion,
# without building anything (for harnesses that never install software).
testbed_dpdk_lib_dir() {
  hf_packet_check_dpdk_build_no_mutation >&2
  local pc
  pc="$(find "$(hf_packet_dpdk_build_dir)" -path '*/pkgconfig/libdpdk.pc' -type f -print -quit)"
  PKG_CONFIG_PATH="$(dirname "${pc}")" pkg-config --variable=libdir libdpdk
}

# Fluxion's Packet backend arguments. Argument: the same-host AF_PACKET iface.
testbed_fluxion_net_args() {
  if testbed_is_two_host; then
    printf '%s\n' --dpdk-pci-addr "${TESTBED_SERVER_DPDK_PCI}" --dpdk-mtu "${TESTBED_SERVER_DPDK_MTU}"
  else
    printf '%s\n' --dpdk-af-packet-iface "$1"
  fi
}

# ── client clock ───────────────────────────────────────────────────────

TESTBED_CLOCK_BIN="${TESTBED_REPO_ROOT}/eval/common/tsc-sync/target/release/tsc-sync"

testbed_build_clock() {
  testbed_is_two_host || return 0
  cargo build --release --manifest-path "${TESTBED_REPO_ROOT}/eval/common/tsc-sync/Cargo.toml" >&2 \
    || die "failed to build tsc-sync"
}

# Answer client clock probes on TESTBED_CLOCK_BIND until testbed_stop_clock,
# pinned to a housekeeping CPU. Argument: directory for the responder log.
testbed_start_clock() {
  testbed_is_two_host || return 0
  local log="$1/tsc-sync.log"
  local -a cmd=("${TESTBED_CLOCK_BIN}" serve --bind "${TESTBED_CLOCK_BIND}")
  [[ -x "${TESTBED_CLOCK_BIN}" ]] || testbed_build_clock
  if [[ -n "${TESTBED_CLOCK_CORE}" ]]; then
    cmd=(taskset -c "${TESTBED_CLOCK_CORE}" "${cmd[@]}")
  fi
  "${cmd[@]}" >"${log}" 2>&1 &
  TESTBED_CLOCK_PID=$!
  sleep 0.2
  kill -0 "${TESTBED_CLOCK_PID}" 2>/dev/null \
    || die "tsc-sync serve failed on ${TESTBED_CLOCK_BIND}: $(cat "${log}")"
  note "tsc-sync serving on ${TESTBED_CLOCK_BIND} (PID ${TESTBED_CLOCK_PID})"
}

testbed_stop_clock() {
  if [[ "${TESTBED_CLOCK_PID}" -gt 0 ]]; then
    kill "${TESTBED_CLOCK_PID}" 2>/dev/null || true
    wait "${TESTBED_CLOCK_PID}" 2>/dev/null || true
    TESTBED_CLOCK_PID=0
  fi
}

# ── Firecracker / Cloud Hypervisor ─────────────────────────────────────

# Replaces the host address a runner put on its TAP. Same-host: the address
# goes on the TAP, as before. Two-host: the TAP joins the bridge; the address
# lives on the client (checked by testbed_preflight_kernel_net).
testbed_attach_tap() {
  local tap="$1" host_ip="$2" prefix="$3"
  if testbed_is_two_host; then
    testbed_root ip link set dev "${tap}" master "${TESTBED_SERVER_BRIDGE}"
    note "TAP ${tap} joined ${TESTBED_SERVER_BRIDGE}; ${host_ip}/${prefix} is on ${TESTBED_CLIENT_SSH}"
  else
    testbed_root ip addr add "${host_ip}/${prefix}" dev "${tap}"
  fi
}

# Two-host only. Cloud Hypervisor's vhost_user_net backend always assigns an
# address to the TAP it opens; remove it so the server does not answer for
# the client's address. Call after the backend has started.
testbed_release_tap_address() {
  testbed_is_two_host || return 0
  local tap="$1" i
  for ((i = 0; i < 50; i++)); do
    hf_packet_iface_has_ipv4 "${tap}" && break
    sleep 0.1
  done
  testbed_root ip -4 addr flush dev "${tap}"
}

# TCP reachability of a guest from where its load generator runs.
testbed_tcp_open() {
  local host="$1" port="$2"
  # shellcheck disable=SC2016
  local probe='exec 3<>"/dev/tcp/${1}/${2}"'
  if testbed_is_two_host; then
    # ssh hands the client's shell one string; quote each word for it.
    testbed_client "timeout 0.5 bash -c $(printf '%q' "${probe}") _ $(printf '%q' "${host}") $(printf '%q' "${port}")" >/dev/null 2>&1
  else
    timeout 0.2 bash -c "${probe}" _ "${host}" "${port}" >/dev/null 2>&1
  fi
}

# Load-generator CPUs: the runner's choice on one host, the client set on two.
testbed_driver_cores() {
  if testbed_is_two_host; then
    printf '%s\n' "${TESTBED_CLIENT_CORES}"
  else
    printf '%s\n' "$1"
  fi
}

# Start a load driver in the background, pinned to DRIVER_AFFINITY_CORES when
# set, and leave its PID in TESTBED_DRIVER_PID. The caller's redirections
# apply to the driver's output, which carries nothing else. Two-host: the driver
# runs on the client, and this returns only once the client is about to exec it,
# so a "driver started" signal written next has the same meaning as on one host.
testbed_spawn_driver() {
  if ! testbed_is_two_host; then
    if [[ -n "${DRIVER_AFFINITY_CORES:-}" ]]; then
      taskset -c "${DRIVER_AFFINITY_CORES}" "$@" &
    else
      "$@" &
    fi
    TESTBED_DRIVER_PID=$!
    return 0
  fi

  local remote fifo fd marker=""
  remote="cd $(printf '%q' "${PWD}") && printf '%s\n' ${TESTBED_DRIVER_MARKER} >&2 && exec taskset -c $(printf '%q' "${DRIVER_AFFINITY_CORES}")$(printf ' %q' "$@")"
  fifo="$(mktemp -u "${TMPDIR:-/tmp}/hf-testbed-driver.XXXXXX")"
  mkfifo -m 600 "${fifo}"
  # shellcheck disable=SC2029  # ${remote} is quoted above for the client
  ssh "${TESTBED_SSH_OPTS[@]}" "${TESTBED_CLIENT_SSH}" "${remote}" 2>"${fifo}" &
  # shellcheck disable=SC2034  # read by the caller
  TESTBED_DRIVER_PID=$!
  exec {fd}<"${fifo}"
  rm -f "${fifo}"
  IFS= read -r -t 60 -u "${fd}" marker || true
  if [[ "${marker}" != "${TESTBED_DRIVER_MARKER}" ]]; then
    [[ -z "${marker}" ]] || printf '%s\n' "${marker}" >&2
    cat <&"${fd}" >&2
    exec {fd}<&-
    die "driver did not start on ${TESTBED_CLIENT_SSH}: $1"
  fi
  # The rest is the driver's own stderr, under the caller's redirection.
  cat <&"${fd}" >&2 &
  exec {fd}<&-
}

# ── colocation runner ──────────────────────────────────────────────────

# Environment the runner reads (scenario knobs, guest ELF overrides, TSC
# frequency for LC calibration, dataset location), forwarded to the client.
testbed_runner_env() {
  local name
  while read -r name; do
    printf '%s=%s\n' "${name}" "${!name}"
  done < <(compgen -e | grep -E '^(COLOCATION_|HF_|HYPERFLUX_|TPCH_|X264_|ADVERSARIAL_|RUST_LOG$|RUST_BACKTRACE$)')
}

# Run the colocation runner on the client. The server's Fluxion socket is
# forwarded to a client-local socket for the runner's control commands;
# Packet traffic stays on the experiment NIC. Arguments: the server socket
# path, a run tag, the server TSC frequency, then the runner command.
testbed_run_client_runner() {
  local server_socket="$1" run_tag="$2" server_tsc_hz="$3"
  shift 3
  local client_socket
  client_socket="/tmp/hf-colocation-$(hostname -s)-$$-${run_tag}.sock"
  local -a runner_args=("$@")
  local i
  for i in "${!runner_args[@]}"; do
    if [[ "${runner_args[$i]}" == "--fluxion-socket" ]]; then
      runner_args[i + 1]="${client_socket}"
    fi
  done
  runner_args+=(
    --server-clock "${TESTBED_CLOCK_BIND}"
    --server-tsc-freq-hz "${server_tsc_hz}"
    --server-clock-max-error-us "${TESTBED_CLOCK_MAX_ERROR_US}"
  )

  local -a remote=(env)
  local entry
  while IFS= read -r entry; do
    remote+=("${entry}")
  done < <(testbed_runner_env)
  remote+=("TPCH_DATASET_DIR=${TPCH_DATASET_DIR:-eval/tpch/dataset/sf-0.01}")
  if [[ -n "${COLOCATION_TIMEOUT_SECONDS:-}" ]]; then
    remote+=(timeout "${COLOCATION_TIMEOUT_SECONDS}")
  fi
  remote+=(taskset -c "${TESTBED_CLIENT_CORES}" "${runner_args[@]}")

  local quoted
  quoted="$(printf '%q ' "${remote[@]}")"
  note "running colocation-runner on ${TESTBED_CLIENT_SSH} (cores ${TESTBED_CLIENT_CORES}); control socket forwarded to ${client_socket}"
  local rc=0
  ssh "${TESTBED_SSH_OPTS[@]}" -o ExitOnForwardFailure=yes -o StreamLocalBindUnlink=yes \
    -R "${client_socket}:${server_socket}" "${TESTBED_CLIENT_SSH}" \
    "cd $(printf '%q' "${PWD}") && exec ${quoted}" || rc=$?
  testbed_client rm -f "${client_socket}" >/dev/null 2>&1 || true
  return "${rc}"
}
