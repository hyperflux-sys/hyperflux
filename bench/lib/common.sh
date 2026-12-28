#!/usr/bin/env bash
# bench/lib/common.sh — Shared helpers for hyperflux benchmarks

# ---------------------------------------------------------------------------
# Repository layout
# ---------------------------------------------------------------------------

# bench_repo_root: resolve the repo root from this file's location.
# Callers should set REPO_ROOT before sourcing, but this is a fallback.
bench_repo_root() {
    cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd
}

REPO_ROOT="${REPO_ROOT:-$(bench_repo_root)}"
KFLUX_DIR="${REPO_ROOT}/hyperflux/kflux"
FLUXION_SOCKET="${FLUXION_SOCKET:-/var/run/fluxion.sock}"

# bench_cargo_target_dir: host-side Cargo target root for benchmark binaries.
# Cold and warm benchmarks can override this to avoid cross-contaminating
# feature-specific fluxion builds.
bench_cargo_target_dir() {
    printf '%s\n' "${BENCH_CARGO_TARGET_DIR:-${REPO_ROOT}/hyperflux/target}"
}

bench_fluxion_bin() {
    printf '%s/release/fluxion\n' "$(bench_cargo_target_dir)"
}

bench_hfctl_bin() {
    printf '%s/release/hf-ctl\n' "$(bench_cargo_target_dir)"
}

# ---------------------------------------------------------------------------
# hf-ctl
# ---------------------------------------------------------------------------
# Give every VM a name with `--name` when you create it, and use that name to
# refer to it. There is then no VM ID to extract from the output of hf-ctl.

# bench_hf_ctl ARGS...: run hf-ctl against this benchmark's Fluxion. Prints the
# JSON it returns, and its messages only if it fails.
bench_hf_ctl() {
    local messages status=0
    { messages="$("${HF_CTL:-$(bench_hfctl_bin)}" --socket "${FLUXION_SOCKET}" "$@" 2>&1 1>&3 3>&-)" || status=$?; } 3>&1
    if [[ "${status}" -ne 0 ]]; then
        printf '[bench][error] hf-ctl %s failed: %s\n' "$*" "${messages}" >&2
    fi
    return "${status}"
}

# bench_save_hf_ctl FILE ARGS...: save the JSON of an hf-ctl command in FILE and
# its messages next to it in a .err file. For extra data that a result does not
# depend on: a failure prints a warning and does not end the benchmark.
bench_save_hf_ctl() {
    local file="$1" err="${1%.*}.err"
    shift
    if ! "${HF_CTL:-$(bench_hfctl_bin)}" --socket "${FLUXION_SOCKET}" "$@" >"${file}" 2>"${err}"; then
        printf '[bench][warn] no data in %s: hf-ctl %s failed: %s\n' "${file}" "$*" "$(<"${err}")" >&2
    fi
}

# bench_run_vm LOG ARGS...: create and boot a VM with `hf-ctl run ARGS`. Keeps
# the messages in LOG, and prints them if it fails.
bench_run_vm() {
    local log="$1" status=0
    shift
    "${HF_CTL:-$(bench_hfctl_bin)}" --socket "${FLUXION_SOCKET}" run "$@" >"${log}" 2>&1 || status=$?
    if [[ "${status}" -ne 0 ]]; then
        sed 's/^/[hf-ctl run] /' "${log}" >&2
    fi
    return "${status}"
}

# ---------------------------------------------------------------------------
# TSC / timing helpers
# ---------------------------------------------------------------------------

# detect_tsc_khz: query Fluxion's calibrated host TSC frequency, print kHz,
# exit 1 if missing. Fluxion calibrates this once at startup and threads the
# value into all VM configs, so this is the benchmark conversion ground truth.
detect_tsc_khz() {
    local hf_ctl
    hf_ctl="$(bench_hfctl_bin)"
    if [[ ! -x "${hf_ctl}" ]]; then
        printf '[bench][error] hf-ctl not found or not executable at %s\n' "${hf_ctl}" >&2
        printf '[bench][error] build hf-ctl before detecting Fluxion TSC frequency\n' >&2
        return 1
    fi

    local freq_hz
    if ! freq_hz="$("${hf_ctl}" --socket "${FLUXION_SOCKET}" tsc-freq 2>/dev/null)"; then
        printf '[bench][error] failed to query Fluxion calibrated TSC via hf-ctl tsc-freq\n' >&2
        printf '[bench][error] ensure Fluxion is running and socket is %s\n' "${FLUXION_SOCKET}" >&2
        return 1
    fi
    freq_hz="$(printf '%s\n' "${freq_hz}" | tail -n1)"
    if [[ ! "${freq_hz}" =~ ^[0-9]+$ || "${freq_hz}" -le 0 ]]; then
        printf '[bench][error] invalid Fluxion host_tsc_freq_hz: %s\n' "${freq_hz}" >&2
        return 1
    fi

    printf '%s\n' "$(((freq_hz + 500) / 1000))"
}

# cycles_to_ns CYCLES TSC_KHZ
# Print nanoseconds as an integer.
cycles_to_ns() {
    local cycles="$1"
    local tsc_khz="$2"
    # ns = cycles * 1e6 / tsc_khz   (since tsc_khz is cycles/ms = cycles*1e3/s)
    awk -v c="${cycles}" -v k="${tsc_khz}" 'BEGIN { printf "%d\n", c * 1000000 / k }'
}

# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------

# compute_stats VALUE [VALUE ...]
# Print tab-separated: min max mean p50 p99
# Values are expected as positional args or on stdin (one per line).
compute_stats() {
    local values=("$@")
    if [[ ${#values[@]} -eq 0 ]]; then
        # Fall back to reading stdin
        mapfile -t values
    fi
    if [[ ${#values[@]} -eq 0 ]]; then
        printf '[bench][error] compute_stats: no values provided\n' >&2
        return 1
    fi
    # Write values to awk
    printf '%s\n' "${values[@]}" | awk '
    BEGIN { n=0 }
    /^[0-9]+(\.[0-9]+)?$/ {
        v[n++] = $1+0
        sum += $1+0
    }
    END {
        if (n == 0) { print "no data"; exit 1 }
        # sort
        for (i=0; i<n; i++) for (j=i+1; j<n; j++) if (v[i]>v[j]) { t=v[i]; v[i]=v[j]; v[j]=t }
        mean = sum / n
        p50  = v[int(n*0.50)]
        p99  = v[int(n*0.99 + 0.5) > n-1 ? n-1 : int(n*0.99 + 0.5)]
        printf "min=%d max=%d mean=%d p50=%d p99=%d n=%d\n", v[0], v[n-1], mean, p50, p99, n
    }'
}

# ---------------------------------------------------------------------------
# Build helpers
# ---------------------------------------------------------------------------

# build_cargo_binary PACKAGE [EXTRA_ARGS...]
# Build a cargo package in release mode. Returns 0 on success.
build_cargo_binary() {
    local package="$1"; shift
    local cargo_target_dir
    cargo_target_dir="$(bench_cargo_target_dir)"
    printf '[bench] building %s...\n' "${package}"
    (cd "${REPO_ROOT}/hyperflux" && cargo build --release --target-dir "${cargo_target_dir}" -p "${package}" "$@") || {
        printf '[bench][error] failed to build %s\n' "${package}" >&2
        return 1
    }
}

# build_guest_binary PACKAGE
# Build a no_std guest binary (x86_64-unknown-none target).
#
# Supports both:
# - standalone guest crates under `hyperflux-guest-apps/<name>/`
# - examples declared in `hyperflux-guest-apps/Cargo.toml`
build_guest_binary() {
    local package="$1"
    local guest_root="${REPO_ROOT}/hyperflux/hyperflux-guest-apps"
    printf '[bench] building guest binary %s...\n' "${package}"

    if [[ -f "${guest_root}/${package}/Cargo.toml" ]]; then
        (cd "${guest_root}/${package}" && cargo build --release) || {
            printf '[bench][error] failed to build standalone guest binary %s\n' "${package}" >&2
            return 1
        }
        return 0
    fi

    (cd "${guest_root}" && cargo build --release --example "${package}") || {
        printf '[bench][error] guest binary %s not found as a standalone crate or shared example\n' "${package}" >&2
        return 1
    }
}

# ---------------------------------------------------------------------------
# kflux kernel module management
# ---------------------------------------------------------------------------

# ensure_kflux: load kflux if not already loaded. Builds it first if needed.
# Sets BENCH_LOADED_KFLUX=1 if we loaded it (for cleanup).
BENCH_LOADED_KFLUX=0

ensure_kflux() {
    # Always rebuild to ensure the module matches current source
    local require_production="${REPO_ROOT}/scripts/kflux-require-production.sh"
    if [[ -f "${KFLUX_DIR}/kflux.ko" ]] && ! "${require_production}" "${KFLUX_DIR}/kflux.ko" 2>/dev/null; then
        printf '[bench] replacing TEST_MODE kflux build...\n'
        make -C "${KFLUX_DIR}" clean
    fi
    printf '[bench] building kflux kernel module...\n'
    make -C "${KFLUX_DIR}" || {
        printf '[bench][error] failed to build kflux\n' >&2
        return 1
    }
    "${require_production}" "${KFLUX_DIR}/kflux.ko" || return 1

    if [[ -e /dev/kflux ]]; then
        # Reload: unload the old module and load the freshly built one
        printf '[bench] reloading kflux with freshly built module...\n'
        sudo rmmod kflux 2>/dev/null || true
        # Brief pause for device node cleanup
        sleep 0.2
    fi

    printf '[bench] loading kflux kernel module (requires sudo)...\n'
    sudo insmod "${KFLUX_DIR}/kflux.ko" || {
        printf '[bench][error] failed to load kflux — check dmesg for details\n' >&2
        return 1
    }

    # Wait briefly for device node
    local retries=10
    while [[ ! -e /dev/kflux && retries -gt 0 ]]; do
        sleep 0.1
        retries=$(( retries - 1 ))
    done

    if [[ ! -e /dev/kflux ]]; then
        printf '[bench][error] /dev/kflux did not appear after insmod\n' >&2
        return 1
    fi

    # Ensure non-root access
    sudo chmod 666 /dev/kflux 2>/dev/null || true

    BENCH_LOADED_KFLUX=1
    printf '[bench] kflux loaded successfully\n'
}

# unload_kflux: remove kflux module (only if ensure_kflux managed it).
# Since ensure_kflux always rebuilds and reloads, we always unload on cleanup.
unload_kflux() {
    if [[ "${BENCH_LOADED_KFLUX}" -eq 1 ]]; then
        printf '[bench] unloading kflux kernel module...\n'
        sudo rmmod kflux 2>/dev/null || true
        BENCH_LOADED_KFLUX=0
    fi
}

# ---------------------------------------------------------------------------
# Fluxion daemon management
# ---------------------------------------------------------------------------

# BENCH_FLUXION_PID is set when we start fluxion (for cleanup).
BENCH_FLUXION_PID=""

# _fluxion_is_alive SOCKET
# Returns 0 if a process is actively listening on the Unix socket, 1 otherwise.
_fluxion_is_alive() {
    nc -zU "$1" </dev/null 2>/dev/null
}

bench_expected_warm_pool_mode() {
    case "${BENCH_EXPECT_WARM_POOL:-}" in
        enabled|disabled)
            printf '%s\n' "${BENCH_EXPECT_WARM_POOL}"
            return 0
            ;;
        "")
            return 1
            ;;
        *)
            printf '[bench][error] invalid BENCH_EXPECT_WARM_POOL=%s (expected enabled|disabled)\n' \
                "${BENCH_EXPECT_WARM_POOL}" >&2
            return 2
            ;;
    esac
}

_fluxion_warm_pool_mode() {
    local socket="$1"
    local hfctl_bin="$2"
    local info_json raw

    info_json="$("${hfctl_bin}" --socket "${socket}" info 2>/dev/null)" || return 1
    raw="$(sed -n 's/.*"warm_pool_enabled"[[:space:]]*:[[:space:]]*\(true\|false\).*/\1/p' <<< "${info_json}" | head -n1)"

    case "${raw}" in
        true)
            printf 'enabled\n'
            ;;
        false)
            printf 'disabled\n'
            ;;
        *)
            return 1
            ;;
    esac
}

ensure_fluxion_mode_matches() {
    local socket="$1"
    local hfctl_bin="$2"
    local expected actual expected_status

    expected="$(bench_expected_warm_pool_mode)"
    expected_status=$?
    if [[ "${expected_status}" -eq 1 ]]; then
        return 0
    fi
    if [[ "${expected_status}" -ne 0 ]]; then
        return "${expected_status}"
    fi

    if ! actual="$(_fluxion_warm_pool_mode "${socket}" "${hfctl_bin}")"; then
        printf '[bench][error] could not determine warm-pool mode of fluxion on %s\n' "${socket}" >&2
        printf '[bench][error] make sure hf-ctl can reach the daemon and parse `hf-ctl info`\n' >&2
        return 1
    fi

    if [[ "${actual}" != "${expected}" ]]; then
        printf '[bench][error] fluxion on %s has warm-pool mode %s but benchmark expects %s\n' \
            "${socket}" "${actual}" "${expected}" >&2
        printf '[bench][error] stop the existing daemon and rerun so the benchmark can start a mode-matched fluxion\n' >&2
        return 1
    fi

    return 0
}

# ensure_fluxion: start fluxion if not already running. Builds it first if needed.
ensure_fluxion() {
    local socket="${FLUXION_SOCKET}"
    local fluxion_bin
    local hfctl_bin

    fluxion_bin="$(bench_fluxion_bin)"
    hfctl_bin="${HF_CTL:-$(bench_hfctl_bin)}"

    if [[ ! -x "${hfctl_bin}" ]]; then
        build_cargo_binary hf-ctl || return 1
        hfctl_bin="${HF_CTL:-$(bench_hfctl_bin)}"
    fi

    if _fluxion_is_alive "${socket}"; then
        ensure_fluxion_mode_matches "${socket}" "${hfctl_bin}" || return 1
        printf '[bench] fluxion already running (socket: %s)\n' "${socket}"
        return 0
    fi

    # Remove stale socket file if it exists but nothing is listening
    if [[ -S "${socket}" ]]; then
        printf '[bench] removing stale fluxion socket at %s\n' "${socket}"
        sudo rm -f "${socket}"
    fi

    # Build fluxion if needed
    if [[ ! -x "${fluxion_bin}" ]]; then
        build_cargo_binary fluxion || return 1
    fi

    local actuation_backend="${FLUXION_ACTUATION_BACKEND:-kflux}"
    local fluxion_args=("--socket" "${socket}" "--actuation-backend" "${actuation_backend}")
    if [[ -n "${FLUXION_ALLOWED_CORES:-}" ]]; then
        fluxion_args+=("--allowed-cores" "${FLUXION_ALLOWED_CORES}")
    fi
    if [[ -n "${FLUXION_TELEMETRY_OUTPUT:-}" ]]; then
        fluxion_args+=("--telemetry-output" "${FLUXION_TELEMETRY_OUTPUT}")
    fi

    printf '[bench] starting fluxion daemon (requires sudo)...\n'
    sudo --preserve-env=HF_DISABLE_WARM_POOL,FLUXION_VCPU_THREAD_STACK_KB,FLUXION_STARTUP_ADMISSION_PROFILE "${fluxion_bin}" "${fluxion_args[@]}" &
    BENCH_FLUXION_PID=$!

    # Wait until the daemon is actually listening, not just until the socket
    # path exists on disk.
    local retries=50
    while [[ retries -gt 0 ]]; do
        if _fluxion_is_alive "${socket}"; then
            ensure_fluxion_mode_matches "${socket}" "${hfctl_bin}" || {
                stop_fluxion
                return 1
            }
            printf '[bench] fluxion started (pid=%s, socket=%s)\n' "${BENCH_FLUXION_PID}" "${socket}"
            return 0
        fi
        sleep 0.1
        retries=$(( retries - 1 ))
    done

    printf '[bench][error] fluxion did not become ready on %s after 5s\n' "${socket}" >&2
    stop_fluxion
    return 1
}

# stop_fluxion: kill fluxion daemon (only if we started it).
stop_fluxion() {
    local socket="${FLUXION_SOCKET}"
    local started_pid="${BENCH_FLUXION_PID}"

    if [[ -n "${BENCH_FLUXION_PID}" ]]; then
        printf '[bench] stopping fluxion (pid=%s)...\n' "${BENCH_FLUXION_PID}"
        sudo kill "${BENCH_FLUXION_PID}" 2>/dev/null || true
        wait "${BENCH_FLUXION_PID}" 2>/dev/null || true
        BENCH_FLUXION_PID=""
    fi
    # Clean up a stale socket if we owned the daemon lifecycle.
    if [[ -S "${socket}" && -n "${started_pid}" ]]; then
        sudo rm -f "${socket}" 2>/dev/null || true
    fi
}

# ---------------------------------------------------------------------------
# Cleanup trap helper
# ---------------------------------------------------------------------------

# bench_cleanup: call from an EXIT trap to tear down anything we started.
bench_cleanup() {
    stop_fluxion
    unload_kflux
}

# ---------------------------------------------------------------------------
# Legacy pre-flight checks (for scripts that don't want auto-setup)
# ---------------------------------------------------------------------------

# require_kflux: verify /dev/kflux is accessible (check only, no auto-load).
require_kflux() {
    if [[ ! -e /dev/kflux ]]; then
        printf '[bench][error] /dev/kflux not found — is the kflux kernel module loaded?\n' >&2
        printf '[bench][error] load with: sudo modprobe kflux  (or insmod path/to/kflux.ko)\n' >&2
        return 1
    fi
    "${REPO_ROOT}/scripts/kflux-require-production.sh" --loaded "${KFLUX_DIR}/kflux.ko"
}

# require_fluxion: verify fluxion is reachable (check only, no auto-start).
require_fluxion() {
    local socket="${FLUXION_SOCKET}"
    local hfctl_bin="${HF_CTL:-$(bench_hfctl_bin)}"
    if ! _fluxion_is_alive "${socket}"; then
        printf '[bench][error] fluxion is not listening on %s\n' "${socket}" >&2
        printf '[bench][error] start it with: sudo %s --socket %s\n' "$(bench_fluxion_bin)" "${socket}" >&2
        return 1
    fi
    ensure_fluxion_mode_matches "${socket}" "${hfctl_bin}" || return 1
}

# wait_for_fluxion_cleanup: wait until fluxion has finished with destroyed VMs.
# `destroy` returns before their memory is freed or back in the warm pool, so a
# start benchmark that does not wait can miss the pool or measure the clean-up.
wait_for_fluxion_cleanup() {
    local socket="${FLUXION_SOCKET}"
    local hfctl_bin="${HF_CTL:-$(bench_hfctl_bin)}"
    local deadline=$(( SECONDS + 60 ))
    local info_json left

    while (( SECONDS < deadline )); do
        info_json="$("${hfctl_bin}" --socket "${socket}" info 2>/dev/null)" || return 1
        left="$(sed -n 's/.*"recycling_vms"[[:space:]]*:[[:space:]]*\([0-9]*\).*/\1/p' <<< "${info_json}" | head -n1)"
        [[ "${left:-0}" -eq 0 ]] && return 0
        sleep 0.02
    done
    printf '[bench][error] fluxion on %s did not finish cleaning up destroyed VMs within 60 s\n' "${socket}" >&2
    return 1
}

# ensure_binary PATH [BUILD_HINT]
# Check that PATH is an executable file; print a build suggestion if not.
ensure_binary() {
    local bin="$1"
    local hint="${2:-}"
    if [[ ! -f "${bin}" ]]; then
        printf '[bench][error] binary not found: %s\n' "${bin}" >&2
        if [[ -n "${hint}" ]]; then
            printf '[bench][error] build it with: %s\n' "${hint}" >&2
        fi
        return 1
    fi
    if [[ ! -x "${bin}" ]]; then
        printf '[bench][error] file exists but is not executable: %s\n' "${bin}" >&2
        return 1
    fi
}

require_rdtsc_passthrough() {
    local script="${REPO_ROOT}/hyperflux/scripts/check-rdtsc-exiting.sh"
    if [[ ! -x "${script}" ]]; then
        printf '[bench][error] check-rdtsc-exiting.sh not found at %s\n' "${script}" >&2
        return 2
    fi
    if ! bash "${script}" >/dev/null 2>&1; then
        printf '[bench][error] rdtsc passthrough check failed. Bench would produce garbage.\n' >&2
        printf '[bench][error] Run %s for diagnostic output.\n' "${script}" >&2
        return 1
    fi
    return 0
}
