//! Keeps the monitor off the cores it watches.

use hf_ctl::core_stats::CoreStats;

/// Choose where to run among the CPUs this process may use: away from VMs and
/// from Fluxion, or else on the control core, which only serves requests like
/// ours. `None` means to stay as we are.
fn choose(allowed: &[usize], stats: &CoreStats) -> Option<Vec<usize>> {
    let outside: Vec<usize> = allowed
        .iter()
        .copied()
        .filter(|cpu| {
            !stats.vm_cores.contains(cpu)
                && *cpu != stats.dataplane_core
                && *cpu != stats.control_core
        })
        .collect();
    if !outside.is_empty() {
        return Some(outside);
    }
    allowed
        .contains(&stats.control_core)
        .then(|| vec![stats.control_core])
}

/// Move this thread off the VM cores. Without a better place, or if the system
/// refuses, it stays where it is.
pub fn leave_vm_cores(stats: &CoreStats) {
    const SIZE: usize = std::mem::size_of::<libc::cpu_set_t>();
    // SAFETY: a CPU set is a bit mask, so all zeros is a valid, empty one.
    let mut allowed: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `allowed` is valid for writes of `SIZE` bytes.
    if unsafe { libc::sched_getaffinity(0, SIZE, &mut allowed) } != 0 {
        return;
    }
    let allowed: Vec<usize> = (0..libc::CPU_SETSIZE as usize)
        // SAFETY: `cpu` is below CPU_SETSIZE.
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &allowed) })
        .collect();
    let Some(cpus) = choose(&allowed, stats) else {
        return;
    };
    // SAFETY: as above.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for cpu in cpus {
        // SAFETY: every chosen CPU comes from `allowed`, so it fits the set.
        unsafe { libc::CPU_SET(cpu, &mut set) };
    }
    // SAFETY: `set` is valid for reads of `SIZE` bytes.
    unsafe { libc::sched_setaffinity(0, SIZE, &set) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::tests::stats;

    #[test]
    fn prefers_cpus_that_fluxion_does_not_use() {
        // Control on 0, dataplane on 1, VMs on 2 and 3.
        let stats = stats(0, 2, Vec::new());
        assert_eq!(choose(&[0, 1, 2, 3, 4, 5], &stats), Some(vec![4, 5]));
        assert_eq!(choose(&[0, 1, 2, 3], &stats), Some(vec![0]));
        assert_eq!(choose(&[2, 3], &stats), None);
    }
}
