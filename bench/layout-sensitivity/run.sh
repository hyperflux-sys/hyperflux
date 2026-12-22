#!/usr/bin/env bash
# Run memcached next to x264 with the guests linked at several layouts, to see
# how much of a result depends on where the linker placed FluxOS and the app.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SCRIPT_DIR="${REPO_ROOT}/bench/layout-sensitivity"

usage() {
  cat >&2 <<'EOF'
Usage:
  bench/layout-sensitivity/run.sh [options] [-- MINI_COLOCATION_ARGS...]

Builds memcached_hyperflux and x264_hyperflux once per layout, then runs
bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be x264 for
every layout, rate and repetition. Layout order rotates between repetitions.

A layout is TEXT:DATA:BSS, the byte offsets passed to the guest build as
FLUXOS_LAYOUT_TEXT_PAD, FLUXOS_LAYOUT_DATA_PAD and FLUXOS_LAYOUT_BSS_PAD.

Options:
  --layouts LIST   Comma-separated layouts [default: 8 layouts that cover every
                   8-byte data and BSS offset within a cache line]
  --rates LIST     Comma-separated memcached rates [default: 40000,100000]
  --reps N         Repetitions per layout and rate [default: 3]
  --measure SEC    Measured seconds per run [default: 15]
  --out DIR        Output directory [default: results/layout-sensitivity/<timestamp>]
  --skip-build     Reuse the guests under --out and the existing host build
  --help           Show this help

Arguments after -- go to every mini-colocation run and replace the default
clean-window phases. Set HF_TESTBED and the X264_* variables as for
mini-colocation. The summary is written to OUT/summary.tsv.
EOF
}

LAYOUTS="0:0:0,16:8:8,32:16:24,48:24:40,64:32:56,80:40:16,96:48:32,112:56:48"
RATES="40000,100000"
REPS=3
MEASURE=15
OUT=""
SKIP_BUILD=0
EXTRA_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --layouts) LAYOUTS="${2:?}"; shift 2 ;;
    --rates) RATES="${2:?}"; shift 2 ;;
    --reps) REPS="${2:?}"; shift 2 ;;
    --measure) MEASURE="${2:?}"; shift 2 ;;
    --out) OUT="${2:?}"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --help|-h) usage; exit 0 ;;
    --) shift; EXTRA_ARGS=("$@"); break ;;
    *) usage; exit 2 ;;
  esac
done

OUT="${OUT:-${REPO_ROOT}/results/layout-sensitivity/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "${OUT}"
IFS=, read -r -a layouts <<<"${LAYOUTS}"
IFS=, read -r -a rates <<<"${RATES}"
for layout in "${layouts[@]}"; do
  [[ "${layout}" =~ ^[0-9]+:[0-9]+:[0-9]+$ ]] || { echo "bad layout: ${layout}" >&2; exit 2; }
done
if [[ ${#EXTRA_ARGS[@]} -eq 0 ]]; then
  EXTRA_ARGS=(--clean-window --prime-rate 10000 --prime 5 --drain 3 --measure "${MEASURE}" --cooldown 3)
fi

layout_dir() { printf '%s/guests/%s' "${OUT}" "${1//:/-}"; }

build_layout() {
  local layout="$1" dir text data bss
  dir="$(layout_dir "${layout}")"
  IFS=: read -r text data bss <<<"${layout}"
  mkdir -p "${dir}"
  echo "[layout] building guests at ${layout}"
  (
    export FLUXOS_LAYOUT_TEXT_PAD="${text}" FLUXOS_LAYOUT_DATA_PAD="${data}" FLUXOS_LAYOUT_BSS_PAD="${bss}"
    export CARGO_TARGET_DIR="${dir}/target"
    cd "${REPO_ROOT}/hyperflux/apps/memcached_hyperflux"
    cargo build --locked --release -p memcached-hyperflux
    cd "${REPO_ROOT}/hyperflux/apps/x264"
    cargo build --locked --release -p x264-hyperflux
  ) >"${dir}/build.log" 2>&1 || { tail -20 "${dir}/build.log" >&2; return 1; }
  cp "${dir}/target/x86_64-unknown-none/release/memcached_hyperflux" "${dir}/"
  cp "${dir}/target/x86_64-unknown-none/release/x264_hyperflux" "${dir}/"
}

if [[ "${SKIP_BUILD}" == "0" ]]; then
  for layout in "${layouts[@]}"; do build_layout "${layout}"; done
fi
for layout in "${layouts[@]}"; do
  dir="$(layout_dir "${layout}")"
  [[ -f "${dir}/memcached_hyperflux" && -f "${dir}/x264_hyperflux" ]] || { echo "no guests for ${layout} in ${dir}" >&2; exit 1; }
done

# The host binaries are the same for every layout: build them until a run succeeds.
host_built="${SKIP_BUILD}"
n=${#layouts[@]}
for ((rep = 1; rep <= REPS; rep++)); do
  for rate in "${rates[@]}"; do
    for ((i = 0; i < n; i++)); do
      layout="${layouts[$(((i + rep - 1) % n))]}"
      dir="$(layout_dir "${layout}")"
      run_out="${OUT}/runs/${layout//:/-}/rate-${rate}/rep-${rep}"
      rm -rf "${run_out}"
      mkdir -p "${run_out}"
      echo "[layout] ${layout} rate ${rate} rep ${rep}"
      rc=0
      COLOCATION_SKIP_BUILD="${host_built}" "${REPO_ROOT}/bench/mini-colocation/run.sh" \
        --mode hyperflux --lc memcached --be x264 --rate-high "${rate}" \
        --hf-lc-guest-elf "${dir}/memcached_hyperflux" --hf-be-guest-elf "${dir}/x264_hyperflux" \
        --out-root "${run_out}" "${EXTRA_ARGS[@]}" >"${run_out}/run.log" 2>&1 || rc=$?
      echo "${rc}" >"${run_out}/exit-code"
      if [[ "${rc}" == 0 ]]; then
        host_built=1
      else
        echo "[layout] run failed (${rc}); see ${run_out}/run.log" >&2
      fi
    done
  done
done

python3 -I "${SCRIPT_DIR}/summarize.py" "${OUT}"
