#!/bin/sh
# Minimal Firecracker guest init for the shared webserver baseline.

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

guest_ip="$(cmd_arg fc_webserver_guest_ip 172.31.251.2)"
prefix="$(cmd_arg fc_webserver_prefix 30)"
port="$(cmd_arg fc_webserver_port 8080)"
max_connections="$(cmd_arg fc_webserver_max_connections 4096)"
default_compute_iters="$(cmd_arg fc_webserver_default_compute_iters 32000)"
max_header_bytes="$(cmd_arg fc_webserver_max_header_bytes 8192)"
server_cpus="$(cmd_arg fc_webserver_server_cpus 0-7)"

echo "[fc-webserver][guest] cmdline=${cmdline}"

ip link set lo up 2>/dev/null || true

tries=100
while ! ip link show eth0 >/dev/null 2>&1; do
    tries=$((tries - 1))
    if [ "${tries}" -le 0 ]; then
        echo "[fc-webserver][guest][error] eth0 did not appear" >&2
        poweroff -f
        exit 1
    fi
    sleep 0.05
done

ip addr add "${guest_ip}/${prefix}" dev eth0 2>/dev/null || true
ip link set eth0 up

echo "[fc-webserver][guest] eth0=${guest_ip}/${prefix} port=${port} max_connections=${max_connections} default_compute_iters=${default_compute_iters}"

exec taskset -c "${server_cpus}" /usr/bin/webserver-linux \
    --addr "${guest_ip}" \
    --port "${port}" \
    --max-connections "${max_connections}" \
    --default-compute-iters "${default_compute_iters}" \
    --max-header-bytes "${max_header_bytes}"
