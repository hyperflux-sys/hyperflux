#!/usr/bin/env bash
# Tests for scripts/testbed-host.sh and the address helpers in
# scripts/testbed.sh. Needs root in a private network namespace, so the real
# interfaces are never visible to it:
#   sudo unshare --net --mount bash scripts/tests/testbed-host.test.sh
# shellcheck disable=SC2030,SC2031,SC2034,SC2317
set -uo pipefail

[[ "${EUID}" -eq 0 && "$(readlink /proc/self/ns/net)" != "$(readlink /proc/1/ns/net)" ]] \
  || { echo "run as: sudo unshare --net --mount bash $0" >&2; exit 2; }
mount -t sysfs sysfs /sys

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
PASSES=0
FAILS=0

assert_eq() { # desc expected actual
  if [[ "$2" == "$3" ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  expected: %q\n  actual:   %q\n' "$1" "$2" "$3"; fi
}
assert_contains() { # desc haystack needle
  if [[ "$2" == *"$3"* ]]; then PASSES=$((PASSES+1)); printf 'ok   %s\n' "$1"
  else FAILS=$((FAILS+1)); printf 'FAIL %s\n  needle: %q\n  not in: %q\n' "$1" "$3" "$2"; fi
}

me="$(hostname -s)"
profile() { # role
  local server=other client=other
  if [[ "$1" == server ]]; then server="${me}"; else client="${me}"; fi
  cat >"${WORK}/$1.env" <<PROFILE
TESTBED_NAME=test TESTBED_TOPOLOGY=two-host
TESTBED_SERVER_HOST=${server} TESTBED_SERVER_DPDK_PCI=0000:00:00.0
TESTBED_SERVER_BRIDGE=tbr0 TESTBED_SERVER_HUGEPAGES=0
TESTBED_CLIENT_SSH=user@${client}.example TESTBED_CLIENT_IFACE=exp0
TESTBED_CLIENT_CORES=1 TESTBED_CLOCK_BIND=127.0.0.1:1
PROFILE
}
profile client
profile server

# host ROLE COMMAND: run the tool with exp0 standing in for the mlx5 port.
host() {
  ( export HF_TESTBED="${WORK}/$1.env" HF_TESTBED_STATE_DIR="${WORK}/state"
    unset SSH_CONNECTION
    source "${ROOT}/scripts/testbed-host.sh"
    testbed_require_server_port() { :; }
    hf_packet_pci_netdevs() { echo exp0; }
    main "$2" ) 2>&1
}
state() { # everything the tool may change on exp0
  ip -o addr show dev exp0 scope global
  ip -o link show dev exp0 | sed 's/ state .*//; s/<[^>]*>//'
  ethtool -k exp0 | grep -E '^(rx-checksumming|tx-checksumming|tcp-seg|generic-seg|generic-rec)'
  ip -br link show type bridge
}

ip link set lo up
ip link add exp0 mtu 1400 type veth peer name peer0
ip link set peer0 up
ip link set exp0 up
ip addr add 10.10.3.1/24 dev exp0   # the site's own address
before="$(state)"

# --- helpers ---
( source "${ROOT}/scripts/testbed.sh"
  testbed_cidr_contains 10.77.0.1/24 10.77.0.40 && ! testbed_cidr_contains 10.77.0.1/24 10.77.1.1 \
    && testbed_cidr_contains 172.31.250.1/30 172.31.250.2 && ! testbed_cidr_contains 172.31.250.1/30 172.31.250.4 )
assert_eq "cidr_contains" 0 $?
coalescing() { ( source "${ROOT}/scripts/testbed.sh"; testbed_coalescing_changes | tr '\n' ';' ); }
mlx5='Coalesce parameters for x:\nAdaptive RX: on  TX: off\nrx-usecs:\t3\nrx-frames:\t32\nrx-usecs-irq:\tn/a\n\ntx-usecs:\t16\ntx-frames:\t1\n'
assert_eq "coalescing: adaptive, waits and frame counts" "adaptive-rx off on;rx-usecs 0 3;rx-frames 1 32;tx-usecs 0 16;" "$(printf '%b' "${mlx5}" | coalescing)"
assert_eq "coalescing: already off" "" "$(printf 'Adaptive RX: off  TX: off\nrx-usecs: 0\nrx-frames: 1\ntx-usecs: 0\ntx-frames: 0\n' | coalescing)"
assert_eq "coalescing: unsupported" "" "$(printf 'Adaptive RX: n/a  TX: n/a\nrx-usecs: n/a\nrx-frames: n/a\n' | coalescing)"
# Server CPU numbering.
cpus() { ( source "${ROOT}/scripts/testbed.sh"; read -r -a TESTBED_SERVER_CPU_MAP <<<"$2"; "$1" "${@:3}" ) 2>&1; }
assert_eq "cpu_list expands ranges in order" "8,0,1,2" "$(cpus testbed_cpu_list "" 8,0-2)"
assert_eq "cpu_compress" "0-3,8,10-11" "$(printf '10\n8\n3\n0\n1\n2\n11\n2\n' | cpus testbed_cpu_compress "")"
assert_eq "server_cpus without a map" "0-7" "$(cpus testbed_server_cpus "" 0-7)"
assert_eq "server_cpus with a map" "4,8,6" "$(cpus testbed_server_cpus "2 4 6 8" 1,3,2)"
assert_contains "server_cpus past the map" "$(cpus testbed_server_cpus "2 4" 0-2)" "harness CPU 2 is past the 2 CPUs"
assert_eq "map_server_cpus renames set variables only" "6,8|" "$( ( source "${ROOT}/scripts/testbed.sh"; TESTBED_SERVER_CPU_MAP=(2 4 6 8); A=2-3 B=""; testbed_map_server_cpus A B 2>/dev/null; printf '%s|%s' "$A" "$B" ) )"
kargs() { ( source "${ROOT}/scripts/testbed-host.sh"; kernel_args "$@" ) 2>&1; }
# No machine here has CPUs 1002 and 1003, so neither is a sibling of the boot CPU.
assert_contains "kernel_args isolates the measurement CPUs but the boot CPU" "$(kargs 1002-1003,0 1)" "isolcpus=managed_irq,1002-1003 nohz_full=1002-1003 rcu_nocbs=1002-1003 "
nohz="$(kargs 0-3 4 | sed -nE 's/.* nohz_full=([^ ]*) .*/\1/p')"
siblings="$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)" # "0,32" or "0-1"
assert_eq "kernel_args keeps the boot CPU and its sibling ticking (cpu0 siblings: ${siblings})" \
  "$( ( source "${ROOT}/scripts/testbed-host.sh"; testbed_cpu_minus 0-3 "${siblings}" ) )" "${nohz}"
assert_contains "kernel_args steers IRQs to housekeeping" "$(kargs 2-3 0-1,4)" "irqaffinity=0-1,4 processor.max_cstate=1 intel_idle.max_cstate=0"
assert_eq "kernel_args without CPU sets" "" "$(kargs "" "")"
assert_eq "kernel_args keeps scheduler balancing (no domain flag)" "" "$(kargs 0-3 4 | grep -o domain)"
assert_eq "kernel_args with only the boot CPU measured" "irqaffinity=1 processor.max_cstate=1 intel_idle.max_cstate=0" "$(kargs 0 1)"
# Every runner's default load-generator address is one testbed-host.sh adds.
cidrs="$(source "${ROOT}/scripts/testbed.sh"; printf ' %s' "${TESTBED_HOST_CIDRS[@]}") "
for f in "${ROOT}"/bench/{fc,ch}-*/run.sh; do
  ip="$(sed -nE 's/^HOST_IP="\$\{HOST_IP:-([0-9.]+)\}"/\1/p' "${f}")"
  assert_contains "$(basename "$(dirname "${f}")") address ${ip} is covered" "${cidrs}" " ${ip}/30 "
done

for role in client server; do
  out="$(host "${role}" check)"; rc=$?
  assert_eq "${role}: check fails before apply" 1 "${rc}"
  assert_eq "${role}: check changes nothing" "${before}" "$(state)"
  out="$(host "${role}" apply)"; rc=$?
  assert_eq "${role}: apply succeeds" 0 "${rc}"
  [[ "${rc}" -eq 0 ]] || printf '%s\n' "${out}"
  assert_contains "${role}: site address stays" "$(state)" "10.10.3.1/24"
  assert_eq "${role}: mtu" 1500 "$(cat /sys/class/net/exp0/mtu)"
  out="$(host "${role}" check)"; rc=$?
  assert_eq "${role}: check passes after apply" 0 "${rc}"
  [[ "${rc}" -eq 0 ]] || printf '%s\n' "${out}"
  if [[ "${role}" == client ]]; then
    assert_eq "client: addresses added" 7 "$(ip -4 -o addr show dev exp0 | wc -l)"
  else
    assert_eq "server: port in bridge" tbr0 "$(basename "$(readlink /sys/class/net/exp0/master)")"
    assert_eq "server: bridge has no IPv6" 1 "$(cat /proc/sys/net/ipv6/conf/tbr0/disable_ipv6)"
  fi
  host "${role}" restore >/dev/null
  assert_eq "${role}: restore returns the original state" "${before}" "$(state)"
  assert_contains "${role}: second restore is a no-op" "$(host "${role}" restore)" "nothing to restore"
done

# --- refusals ---
ip link add other0 type dummy
ip link set other0 up
ip addr add 172.31.0.1/16 dev other0
assert_contains "client: overlapping route refused" "$(host client apply)" "overlaps an existing route"
ip addr flush dev other0
ip addr add 10.77.0.9/24 dev other0
assert_contains "server: address in an experiment subnet refused" "$(host server apply)" "inside the experiment subnet"
ip link del other0
ip route add default via 10.10.3.2 dev exp0
assert_contains "client: default-route interface refused" "$(host client apply)" "default route"
ip route del default
ip link set exp0 name gone0
assert_contains "client: missing interface named" "$(host client apply)" "no interface exp0"

printf '%d passed, %d failed\n' "${PASSES}" "${FAILS}"
[[ "${FAILS}" -eq 0 ]]
