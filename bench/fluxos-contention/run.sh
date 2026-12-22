#!/usr/bin/env bash
# Run the FluxOS contention microbenchmark (the contention_probe guest) at
# several vCPU counts. Each vCPU is active and polls for work when idle; the
# runner is confined to one host core per vCPU.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

usage() {
  cat >&2 <<'USAGE'
Usage: bench/fluxos-contention/run.sh --cores LIST [options]

  --cores LIST      Host cores to use, comma-separated; a run with N vCPUs uses
                    the first N. Pick idle cores on one NUMA node.
  --vcpus LIST      vCPU counts [default: 2,4,8,16]
  --reps N          Repetitions of each count [default: 5]
  --memory-mb M     Guest memory [default: 1024]
  --out DIR         Output directory [default: results/fluxos-contention/<timestamp>]
  --skip-build      Reuse the existing runner and guest build

Writes OUT/raw/vcpus-<N>-rep-<R>.log and OUT/summary.tsv (cycles per
operation per worker, by phase).
USAGE
}

CORES=""
VCPUS="2,4,8,16"
REPS=5
MEMORY_MB=1024
OUT=""
SKIP_BUILD=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cores) CORES="${2:?}"; shift 2 ;;
    --vcpus) VCPUS="${2:?}"; shift 2 ;;
    --reps) REPS="${2:?}"; shift 2 ;;
    --memory-mb) MEMORY_MB="${2:?}"; shift 2 ;;
    --out) OUT="${2:?}"; shift 2 ;;
    --skip-build) SKIP_BUILD=1; shift ;;
    --help|-h) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done
[[ -n "${CORES}" ]] || { usage; exit 2; }

OUT="${OUT:-${REPO_ROOT}/results/fluxos-contention/$(date +%Y%m%d-%H%M%S)}"
RUNNER="${REPO_ROOT}/hyperflux/target/release/examples/bench_elf_runner"
PROBE="${REPO_ROOT}/hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/contention_probe"
mkdir -p "${OUT}/raw"

if [[ "${SKIP_BUILD}" == "0" ]]; then
  # The hyperflux-vmm build script also builds the guest-apps examples.
  (cd "${REPO_ROOT}/hyperflux" && cargo build --locked --release -p hyperflux-vmm --example bench_elf_runner) \
    >"${OUT}/build.log" 2>&1 || { tail -20 "${OUT}/build.log" >&2; exit 1; }
fi

IFS=, read -r -a cores <<<"${CORES}"
IFS=, read -r -a counts <<<"${VCPUS}"
printf 'vcpus\trep\tphase\tplaced\tops\tcycles\tcycles_per_op\n' >"${OUT}/summary.tsv"
for ((rep = 1; rep <= REPS; rep++)); do
  for n in "${counts[@]}"; do
    (( n <= ${#cores[@]} )) || { echo "--cores has fewer than ${n} cores" >&2; exit 2; }
    list="$(IFS=,; echo "${cores[*]:0:n}")"
    log="${OUT}/raw/vcpus-${n}-rep-${rep}.log"
    echo "[contention] ${n} vCPUs on ${list}, rep ${rep}"
    timeout 300 taskset -c "${list}" "${RUNNER}" --vcpus "${n}" --cores "${list}" --spinning-vcpus "${n}" --memory-mb "${MEMORY_MB}" "${PROBE}" >"${log}" 2>&1 \
      || echo "[contention] run failed; see ${log}" >&2
    grep -h "contention_probe: failed" "${log}" >&2 || true
    sed -n 's/^contention_probe phase=\([^ ]*\) workers=[0-9]* placed=\([0-9]*\) ops=\([0-9]*\) cycles=\([0-9]*\) cycles_per_op=\([0-9]*\).*/\1\t\2\t\3\t\4\t\5/p' "${log}" \
      | sed "s/^/${n}\t${rep}\t/" >>"${OUT}/summary.tsv"
  done
done
echo "[contention] summary: ${OUT}/summary.tsv"
