#!/usr/bin/env bash
# Run after separately building binaries and preparing the host. No silent retries.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
OUT="${1:?usage: core-transfer.sh ABSOLUTE_OUTPUT_DIRECTORY}"
[[ "$OUT" == /* ]] || { echo "output directory must be absolute" >&2; exit 1; }
mkdir -p "$OUT"
export COLOCATION_ALLOWED_CORES=0-10 COLOCATION_CONTROL_CORE=0
export COLOCATION_DATAPLANE_CORE=1 COLOCATION_NET_CORE=2
export COLOCATION_HOST_CORES=16-31,48-63 COLOCATION_BOUNDED_CORES=11
export COLOCATION_KFLUX_TEST_MODE=0 COLOCATION_SKIP_BUILD=1
export COLOCATION_TIMEOUT_SECONDS=240
export CONNECTIONS=64 PIPELINE_WINDOW=1 PROFILE=ycsb-b KEYSPACE=100000
export VALUE_BYTES=256 CACHE_MB=64 WARMUP_OPS=0 SEED=1 MAX_CONNECTIONS=4096
export X264_CONNECTIONS=4 X264_WORKERS=8 X264_WIDTH=352 X264_HEIGHT=288
export X264_FRAMES=8 X264_QP=26 X264_SEARCH_RANGE=16 X264_SEED=1 X264_MAX_CONNECTIONS=4096
RATES="${RATES:-65000}"
REPETITIONS="${REPETITIONS:-3}"
MEASURE_S="${MEASURE_S:-30}"
TELEMETRY="${TELEMETRY:-1}"
[[ "$REPETITIONS" =~ ^[1-9][0-9]*$ && "$MEASURE_S" =~ ^[1-9][0-9]*$ ]] || {
  echo "REPETITIONS and MEASURE_S must be positive integers" >&2; exit 1;
}
[[ "$TELEMETRY" == 0 || "$TELEMETRY" == 1 ]] || {
  echo "TELEMETRY must be 0 or 1" >&2; exit 1;
}
[[ -n "$RATES" ]] || { echo "RATES must not be empty" >&2; exit 1; }
for rate in $RATES; do
  [[ "$rate" =~ ^[1-9][0-9]*$ ]] || { echo "invalid rate: $rate" >&2; exit 1; }
done
# Refuse existing output rather than overwrite an earlier failed attempt.
[[ ! -e "$OUT/attempts.csv" ]] || { echo "output already contains attempts" >&2; exit 1; }
# Record the complete effective configuration, including placement, independently
# of server preparation. Sourcing run.env reproduces the driver environment.
while IFS= read -r name; do
  case "$name" in
    COLOCATION_*|X264_*|CONNECTIONS|PIPELINE_WINDOW|PROFILE|KEYSPACE|VALUE_BYTES|CACHE_MB|WARMUP_OPS|SEED|MAX_CONNECTIONS|RATES|REPETITIONS|MEASURE_S|TELEMETRY)
      printf 'export %s=%q\n' "$name" "${!name}" ;;
  esac
done < <(compgen -v | sort) > "$OUT/run.env"
printf 'repetition,rate_qps,telemetry,exit_code,output\n'  > "$OUT/attempts.csv"
for ((rep=1; rep<=REPETITIONS; rep++)); do
  for rate in $RATES; do
    cell="$OUT/rep-$(printf '%02d' "$rep")/rate-$rate"
    mkdir -p "$cell"
    args=(--mode hyperflux --lc memcached --be x264 --actuation kflux
      --clean-window --prime 10 --prime-rate 10000 --drain 10 --measure "$MEASURE_S" --cooldown 10
      --rate-high "$rate" --be-phase full
      --hf-lc-max-cores 8 --hf-lc-guaranteed-cores 4 --hf-lc-spinning-vcpus 0
      --hf-be-max-cores 8 --hf-be-guaranteed-cores 0 --hf-be-spinning-vcpus 0
      --out-root "$cell")
    if [[ "$TELEMETRY" == 1 ]]; then args+=(--runtime-transfer-telemetry); fi
    printf '%q ' bench/mini-colocation/run.sh "${args[@]}" > "$cell/command.sh"
    printf '\n' >> "$cell/command.sh"
    rc=0
    taskset -c "$COLOCATION_HOST_CORES" bench/mini-colocation/run.sh "${args[@]}" > "$cell/run.log" 2>&1 || rc=$?
    printf '%s,%s,%s,%s,%s\n' "$rep" "$rate" "$TELEMETRY" "$rc" "$cell" | tee -a "$OUT/attempts.csv"
    # Keep failed runs and stop for diagnosis. A rerun must have a new root.
    [[ "$rc" == 0 ]] || exit "$rc"
  done
done
