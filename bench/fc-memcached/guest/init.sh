#!/bin/sh
# Minimal Firecracker guest init for the upstream memcached baseline.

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

guest_ip="$(cmd_arg fc_memcached_guest_ip 172.31.250.2)"
prefix="$(cmd_arg fc_memcached_prefix 30)"
port="$(cmd_arg fc_memcached_port 11211)"
cache_mb="$(cmd_arg fc_memcached_cache_mb 64)"
threads="$(cmd_arg fc_memcached_threads 8)"
max_connections="$(cmd_arg fc_memcached_max_connections 1024)"

echo "[fc-memcached][guest] cmdline=${cmdline}"

ip link set lo up 2>/dev/null || true

tries=100
while ! ip link show eth0 >/dev/null 2>&1; do
    tries=$((tries - 1))
    if [ "${tries}" -le 0 ]; then
        echo "[fc-memcached][guest][error] eth0 did not appear" >&2
        poweroff -f
        exit 1
    fi
    sleep 0.05
done

ip addr add "${guest_ip}/${prefix}" dev eth0 2>/dev/null || true
ip link set eth0 up

echo "[fc-memcached][guest] eth0=${guest_ip}/${prefix} port=${port} cache_mb=${cache_mb} threads=${threads} max_connections=${max_connections}"
echo "[fc-memcached][guest] starting upstream memcached"

exec /usr/bin/memcached \
    -u root \
    -l "${guest_ip}" \
    -p "${port}" \
    -U 0 \
    -m "${cache_mb}" \
    -c "${max_connections}" \
    -t "${threads}"

