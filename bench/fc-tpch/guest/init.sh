#!/bin/sh
# Minimal Firecracker guest init for the TPC-H Q1 Firecracker baseline.

set -eu

mount -t proc proc /proc 2>/dev/null || true
mount -t sysfs sysfs /sys 2>/dev/null || true
mount -t devtmpfs devtmpfs /dev 2>/dev/null || true

cmdline="$(cat /proc/cmdline 2>/dev/null || true)"

cmd_arg() {
    key="$1"
    default="$2"
    for token in ${cmdline}; do
        case "${token}" in
            "${key}="*) printf '%s\n' "${token#*=}"; return 0 ;;
        esac
    done
    printf '%s\n' "${default}"
}

guest_ip="$(cmd_arg fc_tpch_guest_ip 172.31.252.2)"
prefix="$(cmd_arg fc_tpch_prefix 30)"
port="$(cmd_arg fc_tpch_port 9091)"
workers="$(cmd_arg fc_tpch_workers 8)"
server_cpus="$(cmd_arg fc_tpch_server_cpus 0-7)"

echo "[fc-tpch][guest] cmdline=${cmdline}"

ip link set lo up 2>/dev/null || true

tries=100
while ! ip link show eth0 >/dev/null 2>&1; do
    tries=$((tries - 1))
    if [ "${tries}" -le 0 ]; then
        echo "[fc-tpch][guest][error] eth0 did not appear" >&2
        poweroff -f
        exit 1
    fi
    sleep 0.05
done

ip addr add "${guest_ip}/${prefix}" dev eth0 2>/dev/null || true
ip link set eth0 up

echo "[fc-tpch][guest] eth0=${guest_ip}/${prefix} port=${port} workers=${workers}"

exec taskset -c "${server_cpus}" /usr/bin/tpch-q1-firecracker \
    --dataset /data \
    --listen "${guest_ip}:${port}" \
    --workers "${workers}"
