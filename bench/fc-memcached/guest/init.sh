#!/bin/sh
# Minimal guest init for the Linux memcached baselines.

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
server_ip="$(cmd_arg fc_memcached_server_ip 172.31.250.2)"
prefix="$(cmd_arg fc_memcached_prefix 30)"
port="$(cmd_arg fc_memcached_port 11211)"
cache_mb="$(cmd_arg fc_memcached_cache_mb 64)"
threads="$(cmd_arg fc_memcached_threads 8)"
max_connections="$(cmd_arg fc_memcached_max_connections 1024)"
role="$(cmd_arg fc_memcached_role server)"
guest_loopback="$(cmd_arg fc_memcached_guest_loopback 0)"
guest_memcached_cpus="$(cmd_arg fc_memcached_guest_memcached_cpus 0-7)"
guest_driver_cpus="$(cmd_arg fc_memcached_guest_driver_cpus 8)"
driver_rate_rps="$(cmd_arg fc_memcached_driver_rate_rps 10000)"
driver_rate_phases="$(cmd_arg fc_memcached_driver_rate_phases '')"
driver_duration="$(cmd_arg fc_memcached_driver_duration 10)"
driver_connections="$(cmd_arg fc_memcached_driver_connections 8)"
driver_local_port_base="$(cmd_arg fc_memcached_driver_local_port_base '')"
driver_pipeline_window="$(cmd_arg fc_memcached_driver_pipeline_window 1)"
driver_profile="$(cmd_arg fc_memcached_driver_profile ycsb-b)"
driver_keyspace="$(cmd_arg fc_memcached_driver_keyspace 100000)"
driver_value_bytes="$(cmd_arg fc_memcached_driver_value_bytes 256)"
driver_warmup_ops="$(cmd_arg fc_memcached_driver_warmup_ops 0)"
driver_seed="$(cmd_arg fc_memcached_driver_seed 1)"
backend_label="$(cmd_arg fc_memcached_backend_label firecracker)"
deprecated_server_kind="$(cmd_arg fc_memcached_server_kind memcached)"
server="$(cmd_arg fc_memcached_server stock)"
server_model="$(cmd_arg fc_memcached_server_model thread)"
server_timing="$(cmd_arg fc_memcached_server_timing 1)"
server_timing_rx_source="$(cmd_arg fc_memcached_server_timing_rx_source kernel)"
driver_server_tsc_khz="$(cmd_arg fc_memcached_driver_server_tsc_khz 1000000)"
online_hotplug_cpus="$(cmd_arg fc_memcached_online_hotplug_cpus 0)"

echo "[fc-memcached][guest] cmdline=${cmdline}"

online_hotplug_cpus_once() {
    for cpu in /sys/devices/system/cpu/cpu[0-9]*; do
        [ -e "${cpu}/online" ] || continue
        echo 1 >"${cpu}/online" 2>/dev/null || true
    done
}

if [ "${online_hotplug_cpus}" = "1" ]; then
    echo "[fc-memcached][guest] enabling hotplug CPU online loop"
    (
        while true; do
            online_hotplug_cpus_once
            sleep 0.02 2>/dev/null || sleep 1
        done
    ) &
fi

if [ "${deprecated_server_kind}" != "memcached" ]; then
    echo "[fc-memcached][guest][error] fc_memcached_server_kind=${deprecated_server_kind} is deprecated; use memcached RX-ready timing" >&2
    poweroff -f
    exit 1
fi

case "${server_timing_rx_source}" in
    kernel|kernel-ready|read-ready|socket-ready)
        server_timing_rx_source="kernel"
        ;;
    event|libevent|event-ready)
        server_timing_rx_source="event"
        ;;
    socket|sockstamp|siocgstampns)
        server_timing_rx_source="socket"
        ;;
    *)
        echo "[fc-memcached][guest][error] unsupported server timing RX source: ${server_timing_rx_source}" >&2
        poweroff -f
        exit 1
        ;;
esac

case "${server}" in
    stock) server_bin="/usr/bin/memcached" ;;
    ours) server_bin="/usr/bin/memcached-linux" ;;
    *) server_bin="" ;;
esac
if [ "${role}" = "server" ] && [ ! -x "${server_bin}" ]; then
    echo "[fc-memcached][guest][error] this image does not have the server fc_memcached_server=${server}; rebuild it" >&2
    poweroff -f
    exit 1
fi

# exec_server ADDRESS [COMMAND_PREFIX...]: become the memcached server.
exec_server() {
    address="$1"
    shift
    if [ "${server}" = "ours" ]; then
        # Our server takes the arrival time from the kernel or from the read.
        rx_ready="kernel"
        [ "${server_timing_rx_source}" != "event" ] || rx_ready="read"
        exec "$@" "${server_bin}" \
            --addr "${address}" \
            --port "${port}" \
            --cache-mb "${cache_mb}" \
            --max-connections "${max_connections}" \
            --model "${server_model}" \
            --threads "${threads}" \
            --timing "${server_timing}" \
            --rx-ready "${rx_ready}"
    fi
    export MEMCACHED_BINARY_RESPONSE_TIMING="${server_timing}"
    export MEMCACHED_BINARY_RESPONSE_TIMING_RX_SOURCE="${server_timing_rx_source}"
    exec "$@" "${server_bin}" \
        -u root \
        -l "${address}" \
        -p "${port}" \
        -U 0 \
        -m "${cache_mb}" \
        -c "${max_connections}" \
        -t "${threads}"
}

ip link set lo up 2>/dev/null || true

if [ "${guest_loopback}" = "1" ]; then
    echo "[fc-memcached][guest] guest-loopback=1 memcached_cpus=${guest_memcached_cpus} driver_cpus=${guest_driver_cpus}"
    echo "[fc-memcached][guest] starting memcached server on 127.0.0.1:${port}"
    exec_server 127.0.0.1 taskset -c "${guest_memcached_cpus}" &
    memcached_pid="$!"

    tries=200
    while ! nc -w 1 127.0.0.1 "${port}" </dev/null >/dev/null 2>&1; do
        if ! kill -0 "${memcached_pid}" 2>/dev/null; then
            echo "[fc-memcached][guest][error] memcached server exited before accepting loopback connections" >&2
            poweroff -f
            exit 1
        fi
        tries=$((tries - 1))
        if [ "${tries}" -le 0 ]; then
            echo "[fc-memcached][guest][error] timed out waiting for loopback memcached server" >&2
            kill "${memcached_pid}" 2>/dev/null || true
            poweroff -f
            exit 1
        fi
        sleep 0.05
    done

    rm -rf /results/driver 2>/dev/null || true
    mkdir -p /results/driver
    driver_status=0
    echo "[fc-memcached][guest] running memcached-driver rate=${driver_rate_rps} duration=${driver_duration}"
    driver_cmd="/usr/bin/memcached-driver --addr 127.0.0.1:${port} --profile ${driver_profile} --keyspace ${driver_keyspace} --value-bytes ${driver_value_bytes} --cache-mb ${cache_mb} --connections ${driver_connections} --pipeline-window ${driver_pipeline_window} --rate-rps ${driver_rate_rps} --duration ${driver_duration} --warmup-ops ${driver_warmup_ops} --seed ${driver_seed} --backend-label ${backend_label} --out /results/driver"
    if [ "${server_timing}" = "1" ] && [ "${driver_server_tsc_khz}" != "0" ]; then
        driver_cmd="${driver_cmd} --server-tsc-khz ${driver_server_tsc_khz}"
    fi
    if [ -n "${driver_local_port_base}" ]; then
        driver_cmd="${driver_cmd} --local-port-base ${driver_local_port_base}"
    fi
    if [ -n "${driver_rate_phases}" ]; then
        old_ifs="${IFS}"
        IFS=","
        for phase in ${driver_rate_phases}; do
            [ -n "${phase}" ] || continue
            driver_cmd="${driver_cmd} --rate-phase ${phase}"
        done
        IFS="${old_ifs}"
    fi
    # shellcheck disable=SC2086
    taskset -c "${guest_driver_cpus}" ${driver_cmd} || driver_status="$?"

    echo "[fc-memcached][guest] memcached-driver exit=${driver_status}"
    if [ -f /results/driver/summary.json ]; then
        cat /results/driver/summary.json
    fi
    kill "${memcached_pid}" 2>/dev/null || true
    sync
    poweroff -f
    exit "${driver_status}"
fi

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

echo "[fc-memcached][guest] role=${role} eth0=${guest_ip}/${prefix} server=${server_ip}:${port} cache_mb=${cache_mb} threads=${threads} max_connections=${max_connections}"

if [ "${role}" = "loadgen" ]; then
    if [ ! -x /usr/bin/memcached-driver ]; then
        echo "[fc-memcached][guest][error] /usr/bin/memcached-driver missing from rootfs" >&2
        poweroff -f
        exit 1
    fi

    tries=400
    while ! nc -w 1 "${server_ip}" "${port}" </dev/null >/dev/null 2>&1; do
        tries=$((tries - 1))
        if [ "${tries}" -le 0 ]; then
            echo "[fc-memcached][guest][error] timed out waiting for server ${server_ip}:${port}" >&2
            poweroff -f
            exit 1
        fi
        sleep 0.05
    done

    rm -rf /results/driver 2>/dev/null || true
    mkdir -p /results/driver
    driver_status=0
    echo "[fc-memcached][guest] running two-vm memcached-driver addr=${server_ip}:${port} rate=${driver_rate_rps} duration=${driver_duration}"
    driver_cmd="/usr/bin/memcached-driver --addr ${server_ip}:${port} --profile ${driver_profile} --keyspace ${driver_keyspace} --value-bytes ${driver_value_bytes} --cache-mb ${cache_mb} --connections ${driver_connections} --pipeline-window ${driver_pipeline_window} --rate-rps ${driver_rate_rps} --duration ${driver_duration} --warmup-ops ${driver_warmup_ops} --seed ${driver_seed} --backend-label ${backend_label} --out /results/driver"
    if [ "${server_timing}" = "1" ] && [ "${driver_server_tsc_khz}" != "0" ]; then
        driver_cmd="${driver_cmd} --server-tsc-khz ${driver_server_tsc_khz}"
    fi
    if [ -n "${driver_local_port_base}" ]; then
        driver_cmd="${driver_cmd} --local-port-base ${driver_local_port_base}"
    fi
    if [ -n "${driver_rate_phases}" ]; then
        old_ifs="${IFS}"
        IFS=","
        for phase in ${driver_rate_phases}; do
            [ -n "${phase}" ] || continue
            driver_cmd="${driver_cmd} --rate-phase ${phase}"
        done
        IFS="${old_ifs}"
    fi
    # shellcheck disable=SC2086
    taskset -c "${guest_driver_cpus}" ${driver_cmd} || driver_status="$?"

    echo "[fc-memcached][guest] memcached-driver exit=${driver_status}"
    if [ -f /results/driver/summary.json ]; then
        cat /results/driver/summary.json
    fi
    sync
    poweroff -f
    exit "${driver_status}"
fi

if [ "${role}" != "server" ]; then
    echo "[fc-memcached][guest][error] unsupported role=${role}" >&2
    poweroff -f
    exit 1
fi

echo "[fc-memcached][guest] starting memcached server: ${server}"
exec_server "${guest_ip}"
