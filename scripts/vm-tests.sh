#!/usr/bin/env bash
# Run the tests that start VMs, on a shared or small machine such as a CI
# runner. On a machine of your own, `just test` runs every test.
#
# Usage: scripts/vm-tests.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../hyperflux"

[[ -r /dev/kvm && -w /dev/kvm ]] || { echo "no access to /dev/kvm" >&2; exit 1; }

skip=()
# These need more CPUs than the machine has. In the test of cached stacks, a
# vCPU has 1 ms to answer another one, so each needs a CPU of its own.
cpus="$(nproc)"
if ((cpus < 8)); then
  skip+=(
    test_fluxos_cached_stacks_are_shared
    test_fluxos_exited_threads_are_reused_safely_on_8_vcpus
  )
fi
if ((cpus < 4)); then
  skip+=(
    cross_vm_benchmark_both_workloads_affinity
    std_checks_pass_on_4_vcpus
    std_checks_pass_while_the_host_takes_cores
    test_actuate_live_affinity_transfer
    test_core_leaves_while_a_read_waits
    test_daemon_e2e_a_vm_that_sleeps_gives_up_its_core
    test_daemon_e2e_a_vm_computes_while_it_waits_for_a_file
    test_daemon_e2e_a_vm_has_no_core_while_it_waits_for_a_file
    test_daemon_e2e_busy_vms_share_the_only_core_equally
    test_daemon_e2e_create_list_info_destroy_affinity
    test_daemon_e2e_destroys_a_vm_that_waits_for_a_file
    test_daemon_e2e_info_reflects_state
    test_daemon_e2e_sleeps_on_when_the_vcpu_loses_its_core
    test_daemon_e2e_wakes_a_parked_vcpu_for_its_pinned_sleeper
    test_fluxos_batch_steals_ring_resident_work_after_cold_vcpu_activation
    test_fluxos_closure_stack_churn_survives_forced_preempt_cycles
    test_fluxos_exited_threads_are_reused_safely
    test_fluxos_joins_wait_for_completion
    test_fluxos_vcpus_start_when_the_heap_is_full
    test_fluxos_vcpus_start_when_threads_use_every_stack
    test_two_vm_transfer_regression_uses_live_metrics_and_completes_guest_work
  )
fi
if ((${#skip[@]})); then
  echo "${cpus} CPUs. Not run here:"
  printf '  %s\n' "${skip[@]}"
fi

args=()
for name in "${skip[@]}"; do args+=(--skip "${name}"); done
cargo test --locked --workspace --all-targets --no-fail-fast \
  --features fluxion/testing,fluxion/std-guests -- \
  --test-threads=1 "${args[@]}"
