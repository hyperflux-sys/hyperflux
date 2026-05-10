#!/bin/sh
# Minimal VM init for QEMU/Firecracker thread-spawn measurements.

set -eu

mount -t proc proc /proc 2>/dev/null || true
mount -t sysfs sysfs /sys 2>/dev/null || true
mount -t devtmpfs devtmpfs /dev 2>/dev/null || true
mkdir -p /out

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

runtime="$(cmd_arg bench_runtime pthread)"
samples="$(cmd_arg bench_samples 1000)"
warmup="$(cmd_arg bench_warmup 30)"
environment="$(cmd_arg bench_environment vm)"

case "${runtime}" in
    pthread) binary="/bench/bin/pthread_create_join" ;;
    go) binary="/bench/bin/go_goroutine_spawn" ;;
    tokio) binary="/bench/bin/tokio-task-spawn-bench" ;;
    *) echo "[thread-spawn][guest][error] unknown runtime: ${runtime}" >&2; poweroff -f; exit 1 ;;
esac

echo "[thread-spawn][guest] environment=${environment} runtime=${runtime} samples=${samples} warmup=${warmup}"

if [ "${runtime}" = "go" ]; then
    export GOMAXPROCS=1
fi

"${binary}" --samples "${samples}" --warmup "${warmup}" --output /out

{
    printf 'GUEST_KERNEL=%s\n' "$(uname -r)"
    printf 'GUEST_CMDLINE=%s\n' "${cmdline}"
    printf 'GUEST_ENVIRONMENT=%s\n' "${environment}"
} > /out/metadata.guest.env

echo "HF_THREAD_SPAWN_RESULTS_BEGIN"
tar -C /out -cz . | base64
echo "HF_THREAD_SPAWN_RESULTS_END"
sync
poweroff -f
