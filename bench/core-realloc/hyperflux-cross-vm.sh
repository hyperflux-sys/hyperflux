#!/usr/bin/env bash
# HyperFlux cross-VM transfer through fresh recipient application progress.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
cross_vm_socket="${FLUXION_SOCKET:-}"
# shellcheck source=../lib/common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/../lib/common.sh"
# shellcheck disable=SC2034
HOTPLUG_LOG_PREFIX="[cross-vm]"
# shellcheck source=scripts/hotplug-common.sh
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/scripts/hotplug-common.sh"
trap bench_cleanup EXIT

WORKLOAD="${WORKLOAD:-non-yielding}"
ACTUATION_BACKEND="${ACTUATION_BACKEND:-kflux}"
case "${WORKLOAD}" in yielding|non-yielding) ;; *) hotplug_die "invalid WORKLOAD" ;; esac
case "${ACTUATION_BACKEND}" in kflux|affinity) ;; *) hotplug_die "invalid ACTUATION_BACKEND" ;; esac
OUT_ROOT="${OUT_ROOT:-${REPO_ROOT}/results/core-transfer/${ACTUATION_BACKEND}-${WORKLOAD}-$(date -u +%Y%m%dT%H%M%SZ)}"
FLUXION_SOCKET="${cross_vm_socket:-${OUT_ROOT}/fluxion.sock}"
BENCH_CARGO_TARGET_DIR="${BENCH_CARGO_TARGET_DIR:-${REPO_ROOT}/hyperflux/target/bench-cross-vm}"
HF_CTL="${HF_CTL:-$(bench_hfctl_bin)}"
PROBE_BINARY="${PROBE_BINARY:-${REPO_ROOT}/hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/core_transfer_probe}"
for artifact in run.env run.json samples.jsonl summary.json; do
  [[ ! -e "${OUT_ROOT}/${artifact}" ]] || hotplug_die "use a new OUT_ROOT for each run"
done
mkdir -p "${OUT_ROOT}"
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  build_cargo_binary fluxion
  build_cargo_binary hf-ctl
  (cd "${REPO_ROOT}/hyperflux/hyperflux-guest-apps" && \
    cargo build --release --example core_transfer_probe --features core-transfer-probe)
fi
[[ -r "${PROBE_BINARY}" ]] || hotplug_die "missing core_transfer_probe"
export HF_DISABLE_WARM_POOL=1
export BENCH_EXPECT_WARM_POOL=disabled
export FLUXION_ACTUATION_BACKEND="${ACTUATION_BACKEND}"
if [[ "${SKIP_SETUP:-0}" != 1 ]]; then
  if [[ "${ACTUATION_BACKEND}" == kflux ]]; then ensure_kflux; fi
  ensure_fluxion
else
  if [[ "${ACTUATION_BACKEND}" == kflux ]]; then require_kflux; fi
  require_fluxion
fi
{
  printf 'checkout_commit=%s\n' "$(git -C "${REPO_ROOT}" rev-parse HEAD)"
  printf 'workload=%s\nactuation_backend=%s\n' "${WORKLOAD}" "${ACTUATION_BACKEND}"
  printf 'probe_features=core-transfer-probe\nmeasurement_contract=cross-vm-app-progress-v1\n'
  printf 'selected_fluxion_file_sha256=%s\n' "$(sha256sum "$(bench_fluxion_bin)" | cut -d ' ' -f1)"
} > "${OUT_ROOT}/run.env"
args=(--socket "${FLUXION_SOCKET}" --probe "${PROBE_BINARY}" --out-root "${OUT_ROOT}"
      --workload "${WORKLOAD}" --backend "${ACTUATION_BACKEND}"
      --iterations "${ITERATIONS:-1000}" --warmup-iterations "${WARMUP_ITERATIONS:-100}"
      --memory-mb "${MEMORY_MB:-64}" --timeout-seconds "${TIMEOUT_SECONDS:-10}")
if [[ -n "${TRANSFER_CORE:-}" ]]; then args+=(--core "${TRANSFER_CORE}"); fi
python3 "${SCRIPT_DIR}/scripts/hyperflux-cross-vm-client.py" "${args[@]}"
hotplug_note "artifacts: ${OUT_ROOT}"
