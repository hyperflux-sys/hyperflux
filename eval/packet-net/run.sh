#!/usr/bin/env bash
# Run a networking benchmark. The output goes to a new folder under
# results/packet-net/.
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: eval/packet-net/run.sh [PATH] [KIND] [OPTIONS] [-- BENCHMARK OPTIONS]

PATH: what the packets cross
  local        two VMs on this host (default; needs no root)
  af-packet    this host's Linux network stack, through DPDK AF_PACKET
  mlx5         an NVIDIA mlx5 network card, through DPDK

KIND
  smoke        short check that everything works (default)
  full         latency, throughput and wake-up from zero cores
  throughput   throughput only, repeated
  profile      throughput with counters from inside the guest, repeated
  gate         short throughput run that fails on drops or low throughput
  gate-full    the same with long runs; `local` runs several VM sizes
  multiflow    local only: several vCPUs and connections, with counters
  preflight    mlx5 only: check the setup and change nothing
  colocation-a af-packet only: colocation Pattern A, fails on network problems
  colocation-c af-packet only: colocation Pattern C

OPTIONS
  --repeat N       number of runs
  --bulk BYTES     bytes per throughput run
  --vcpus N        multiflow: vCPUs per VM (4)
  --connections N  multiflow: connections (4)
  --cases LIST     local gates: vCPUs x connections, for example 2x2,4x4
  --dry-run        print the command only
USAGE
}

die() {
  printf 'packet-net: %s\n' "$*" >&2
  exit 2
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
bench_dir="${repo_root}/eval/packet-net"
manifest="eval/packet-net/Cargo.toml" # eval/run.sh starts in the repository root

names=()
repeat="" bulk="" vcpus="" connections="" cases="" dry_run=false
extra=()
while (($# > 0)); do
  case "$1" in
    --repeat | --bulk | --vcpus | --connections | --cases)
      (($# > 1)) || die "$1 needs a value"
      printf -v "${1#--}" '%s' "$2"
      shift
      ;;
    --dry-run) dry_run=true ;;
    -h | --help)
      usage
      exit 0
      ;;
    --)
      shift
      extra=("$@")
      break
      ;;
    -*) die "unknown option $1; put options of the benchmark after --" ;;
    *) names+=("$1") ;;
  esac
  shift
done
((${#names[@]} <= 2)) || die "too many arguments: ${names[*]}"
path="${names[0]:-local}"
kind="${names[1]:-smoke}"
[[ -z "${vcpus}${connections}" || "${kind}" == multiflow ]] ||
  die "--vcpus and --connections are for multiflow"
[[ -z "${cases}" || "${path}:${kind}" == local:gate* ]] || die "--cases is for local gate and gate-full"

case "${path}" in
  local) label=packet-same-host ;;
  af-packet)
    label=af-packet
    live="${repo_root}/hyperflux/scripts/run-packet-net-bench-live.sh"
    summary_mode=packet-af-packet
    ;;
  mlx5)
    label=mlx5-pci
    live="${repo_root}/hyperflux/scripts/run-packet-mlx5-bench-live.sh"
    summary_mode=packet-dpdk-pci
    ;;
  *) die "unknown path '${path}': local, af-packet or mlx5" ;;
esac

throughput_only() { # DEFAULT_REPEAT DEFAULT_BULK CHUNK
  bench_args=(--repeat "${repeat:-$1}" --rtt-warmup 0 --rtt-iters 0 --payloads 8
    --bulk-bytes "${bulk:-$2}" --chunk-size "$3")
}
mib=$((1024 * 1024))
experiment=packet-net
check=()

case "${path}:${kind}" in
  local:smoke | local:full)
    label=host-packet
    command=(cargo run)
    [[ "${kind}" == smoke ]] || command+=(--release)
    command+=(--manifest-path "${manifest}" -- --mode all)
    [[ "${kind}" == full ]] || command+=(--smoke)
    ;;
  local:throughput | local:profile | local:multiflow)
    command=(cargo run --release --manifest-path "${manifest}" -- --mode packet-same-host)
    case "${kind}" in
      throughput) throughput_only 3 $((8 * mib)) 16384 ;;
      profile)
        throughput_only 5 $((64 * mib)) 16384
        bench_args+=(--profile)
        ;;
      multiflow)
        vcpus="${vcpus:-4}"
        throughput_only 3 $((64 * mib)) 131071
        bench_args+=(--profile --split-throughput --throughput-payload-mode pattern
          --packet-vcpus "${vcpus}" --packet-guaranteed-vcpus "${vcpus}"
          --packet-spinning-vcpus "${vcpus}" --packet-priority latency-critical
          --multi-flow-connections "${connections:-4}" --skip-zero-core)
        ;;
    esac
    command+=("${bench_args[@]}")
    ;;
  local:gate | local:gate-full)
    command=(python3 "${bench_dir}/scripts/run-multiflow-matrix.py" --no-profile)
    if [[ "${kind}" == gate ]]; then
      command+=(--repeat "${repeat:-2}" --bulk-bytes "${bulk:-$((8 * mib))}" --cases "${cases:-2x2,4x4}"
        --max-cv 0.50 --min-throughput-mibps 250 --skip-scale-check)
    else
      command+=(--repeat "${repeat:-3}" --bulk-bytes "${bulk:-$((64 * mib))}" --cases "${cases:-1x1,2x2,4x4}")
    fi
    ;;
  af-packet:smoke | mlx5:smoke) command=("${live}") ;;
  af-packet:full | mlx5:full) command=(env HF_PACKET_BENCH_SMOKE=0 "${live}") ;;
  af-packet:throughput | mlx5:throughput)
    throughput_only 3 $((8 * mib)) 16384
    command=(env HF_PACKET_BENCH_SMOKE=0 "${live}" "${bench_args[@]}")
    ;;
  af-packet:profile | mlx5:profile)
    throughput_only 5 $((64 * mib)) 16384
    command=(env HF_PACKET_BENCH_SMOKE=0 "${live}" "${bench_args[@]}" --profile --split-throughput)
    ;;
  af-packet:gate | mlx5:gate | af-packet:gate-full | mlx5:gate-full)
    check=(python3 "${bench_dir}/scripts/check-packet-summary.py" --mode "${summary_mode}"
      --require-bottleneck-verdict --require-normal-mtu)
    if [[ "${kind}" == gate ]]; then
      throughput_only 2 $((8 * mib)) 16384
      check+=(--forbid-classification host-limited --min-throughput-mibps 125)
    else
      throughput_only 3 $((64 * mib)) 16384
      bench_args+=(--profile)
      check+=(--allow-classification network-limited --max-tx-full-p50 64 --max-tx-full-max 128
        --min-throughput-mibps 150)
    fi
    command=(env -u PKG_CONFIG_PATH RUST_LOG=error HF_PACKET_BENCH_SMOKE=0 "${live}"
      "${bench_args[@]}" --split-throughput)
    ;;
  mlx5:preflight)
    command=("${live}" --preflight-only "${extra[@]}")
    if ${dry_run}; then
      printf '%q ' "${command[@]}"
      printf '\n'
      exit 0
    fi
    exec "${command[@]}"
    ;;
  af-packet:colocation-a)
    experiment=colocation
    command=(env -u PKG_CONFIG_PATH RUST_LOG=error COLOCATION_RUN_MATRIX=affinity:a
      COLOCATION_TIMEOUT_SECONDS=180 "${repo_root}/scripts/run-colocation-scenario.sh" short)
    check=(python3 "${repo_root}/eval/scenarios/scripts/check-colocation-packet-gate.py")
    ;;
  af-packet:colocation-c)
    experiment=colocation
    command=(env COLOCATION_TIMEOUT_SECONDS=180 "${repo_root}/scripts/run-colocation-scenario.sh" pattern-c)
    ;;
  *) die "'${path}' has no '${kind}'; see --help" ;;
esac

case "${kind}" in
  smoke | full) [[ -z "${repeat}" ]] || command+=(--repeat "${repeat}") ;;
esac
[[ -z "${bulk}" || ! "${kind}" =~ ^(smoke|full|colocation) ]] || die "--bulk has no effect on ${kind}"
command+=("${extra[@]}")

# A gate checks the summary inside the run, so that its verdict is kept too.
if ((${#check[@]} > 0)); then
  summary="repeat-summary.json"
  [[ "${experiment}" == packet-net ]] || summary="summary.json"
  command=(bash -c "set -euo pipefail; $(printf '%q ' "${command[@]}"); $(printf '%q ' "${check[@]}") \"\${EVAL_RUN_DIR}/${summary}\"")
fi

run=("${repo_root}/eval/run.sh" "${experiment}" "${kind}" "${label}" -- "${command[@]}")
if ${dry_run}; then
  printf '%q ' "${run[@]}"
  printf '\n'
else
  exec "${run[@]}"
fi
