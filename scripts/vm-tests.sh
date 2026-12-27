#!/usr/bin/env bash
# Run the tests that start VMs, on a shared or small machine such as a CI
# runner. On a machine of your own, `just test` runs every test.
#
# Usage: scripts/vm-tests.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../hyperflux"

[[ -r /dev/kvm && -w /dev/kvm ]] || { echo "no access to /dev/kvm" >&2; exit 1; }

# This one expects a handoff to finish within seconds, which a machine shared
# with others does not guarantee.
skip=(
  test_fluxos_barrier_waiter_takes_over_work_queued_behind_a_running_thread
)
# These need more CPUs than the machine has.
cpus="$(nproc)"
if ((cpus < 8)); then
  skip+=(
    test_fluxos_cached_stacks_are_shared
    test_fluxos_exited_threads_are_reused_safely
    warmup_grace_blocks_boot_harvests
  )
fi
if ((cpus < 4)); then
  skip+=(
    cross_vm_benchmark_both_workloads_affinity
    test_actuate_live_affinity_transfer
    test_daemon_e2e_create_list_info_destroy_affinity
    test_daemon_e2e_info_reflects_state
    test_fluxos_batch_steals_ring_resident_work_after_cold_vcpu_activation
    test_fluxos_closure_stack_churn_survives_forced_preempt_cycles
    test_fluxos_joins_wait_for_completion
    test_fluxos_vcpus_start_when_the_heap_is_full
    test_fluxos_vcpus_start_when_threads_use_every_stack
    test_two_vm_transfer_regression_uses_live_metrics_and_completes_guest_work
  )
fi
echo "${cpus} CPUs. Not run here:"
printf '  %s\n' "${skip[@]}"

args=()
for name in "${skip[@]}"; do args+=(--skip "${name}"); done
cargo test --locked --workspace --all-targets --features fluxion/testing --no-fail-fast -- \
  --test-threads=1 "${args[@]}"
