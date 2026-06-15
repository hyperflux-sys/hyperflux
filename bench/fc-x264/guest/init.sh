#!/bin/sh
# Minimal Firecracker guest init for the x264 best-effort baseline.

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

guest_ip="$(cmd_arg fc_x264_guest_ip 172.31.253.2)"
prefix="$(cmd_arg fc_x264_prefix 30)"
port="$(cmd_arg fc_x264_port 9095)"
workers="$(cmd_arg fc_x264_workers 0)"
max_connections="$(cmd_arg fc_x264_max_connections 4096)"
width="$(cmd_arg fc_x264_width 352)"
height="$(cmd_arg fc_x264_height 288)"
frames="$(cmd_arg fc_x264_frames 8)"
qp="$(cmd_arg fc_x264_qp 26)"
search_range="$(cmd_arg fc_x264_search_range 16)"
server_cpus="$(cmd_arg fc_x264_server_cpus 0-7)"
online_hotplug_cpus="$(cmd_arg fc_x264_online_hotplug_cpus 0)"

echo "[fc-x264][guest] cmdline=${cmdline}"

online_hotplug_cpus_once() {
    for cpu in /sys/devices/system/cpu/cpu[0-9]*; do
        [ -e "${cpu}/online" ] || continue
        echo 1 >"${cpu}/online" 2>/dev/null || true
    done
}

if [ "${online_hotplug_cpus}" = "1" ]; then
    echo "[fc-x264][guest] enabling hotplug CPU online loop"
    (
        while true; do
            online_hotplug_cpus_once
            sleep 0.02 2>/dev/null || sleep 1
        done
    ) &
fi

ip link set lo up 2>/dev/null || true

tries=100
while ! ip link show eth0 >/dev/null 2>&1; do
    tries=$((tries - 1))
    if [ "${tries}" -le 0 ]; then
        echo "[fc-x264][guest][error] eth0 did not appear" >&2
        poweroff -f
        exit 1
    fi
    sleep 0.05
done

ip addr add "${guest_ip}/${prefix}" dev eth0 2>/dev/null || true
ip link set eth0 up

echo "[fc-x264][guest] eth0=${guest_ip}/${prefix} port=${port} workers=${workers} default=${width}x${height} frames=${frames}"

exec taskset -c "${server_cpus}" /usr/bin/x264-linux \
    --addr "${guest_ip}" \
    --port "${port}" \
    --max-connections "${max_connections}" \
    --workers "${workers}" \
    --width "${width}" \
    --height "${height}" \
    --frames "${frames}" \
    --qp "${qp}" \
    --search-range "${search_range}"
