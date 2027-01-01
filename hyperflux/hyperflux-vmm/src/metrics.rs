//! Host-side metrics initialization and collection.
//!
//! Provides three core functions:
//! - [`capture_tsc_offset`]: Read the exact KVM guest-to-host TSC offset
//! - [`init_metrics_block`]: Zero and initialize a per-vCPU metrics block header
//! - [`collect_metrics`]: Parse metrics blocks and resolve probes to host nanoseconds

use kvm_bindings::{KVM_VCPU_TSC_CTRL, KVM_VCPU_TSC_OFFSET, kvm_device_attr};
use kvm_ioctls::VcpuFd;
use std::os::fd::AsRawFd;

use crate::memory::MemoryRegion;
use hyperflux_common::layout::{
    MAX_PROBES_PER_BLOCK, METRICS_BLOCK_SIZE, METRICS_FLAG_SEALED, METRICS_MAGIC, METRICS_VERSION,
    MetricsBlockHeader, MetricsProbe, metrics_block_addr,
};
use hyperflux_common::metrics::{
    PROBE_BOOT_COMPLETE, ResolvedProbe, guest_tsc_to_host_ns, tsc_to_ns,
};

/// `KVM_GET_DEVICE_ATTR` on a vCPU descriptor. `kvm_ioctls` does not wrap it,
/// and the kernel defines both device-attribute ioctls as `_IOW` because the
/// value travels through the `addr` pointer rather than the struct itself.
const KVM_GET_DEVICE_ATTR: libc::c_ulong = libc::_IOW::<kvm_device_attr>(0xae, 0xe2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StartupMode {
    #[default]
    Cold,
    Warm,
}

impl StartupMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Warm => "warm",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WarmPoolHitTier {
    #[default]
    None,
    Tier1ExactOrOver,
    Tier2Partial,
}

impl WarmPoolHitTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Tier1ExactOrOver => "tier1_exact_or_over",
            Self::Tier2Partial => "tier2_partial",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StartupCreateTrace {
    pub started_tsc: u64,
    pub after_validate_tsc: u64,
    pub after_kvm_context_tsc: u64,
    pub after_create_vm_tsc: u64,
    pub after_memory_alloc_tsc: u64,
    pub after_identity_page_tables_tsc: u64,
    pub after_boot_gdt_tsc: u64,
    pub after_boot_metadata_tsc: u64,
    pub after_map_memory_tsc: u64,
    pub after_cpuid_tsc: u64,
    pub after_vcpu_setup_tsc: u64,
    pub after_metrics_blocks_tsc: u64,
    pub after_control_plane_tsc: u64,
    pub after_net_backend_tsc: u64,
    pub after_attached_dir_tsc: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StartupElfLoadTrace {
    pub started_tsc: u64,
    pub after_elf_copy_tsc: u64,
    pub after_finalize_layout_tsc: u64,
    pub after_control_reinit_tsc: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StartupSchedulerAdmissionTrace {
    pub vcpu_after_barrier_tsc: u64,
    pub vcpu_waiter_ready_tsc: u64,
    pub vcpu_kflux_start_enter_tsc: u64,
    pub first_slow_pass_tsc: u64,
    pub after_packet_timer_deadline_wakes_tsc: u64,
    pub after_cleanup_tsc: u64,
    pub metrics_collected_tsc: u64,
    pub after_rebuild_pool_tsc: u64,
    pub after_fast_rewake_tsc: u64,
    pub before_plan_tsc: u64,
    pub after_plan_tsc: u64,
    pub first_wake_attempt_tsc: u64,
    pub first_waiter_not_ready_tsc: u64,
    pub last_waiter_not_ready_tsc: u64,
    pub waiter_ready_observed_tsc: u64,
    pub successful_wake_enter_tsc: u64,
    pub after_stage_wake_tsc: u64,
    pub after_actuate_wake_tsc: u64,
    pub admitted_tsc: u64,
    pub wake_attempts: u64,
    pub waiter_not_ready_deferrals: u64,
    pub decisions_seen: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StartupHostTimestamps {
    pub create_started_tsc: u64,
    pub create_after_reserve_tsc: u64,
    pub create_finished_tsc: u64,
    pub create_trace: StartupCreateTrace,
    pub boot_started_tsc: u64,
    pub boot_after_fs_read_tsc: u64,
    pub boot_after_elf_load_tsc: u64,
    pub elf_load_trace: StartupElfLoadTrace,
    pub boot_after_setup_vcpus_tsc: u64,
    pub boot_after_control_setup_tsc: u64,
    pub boot_after_thread_spawn_tsc: u64,
    pub boot_after_tid_collect_tsc: u64,
    pub cold_birth_affinity_eligible: bool,
    pub cold_birth_affinity_used: bool,
    pub cold_birth_affinity_core_count: u32,
    pub vcpu_thread_stack_size_bytes: u64,
    pub boot_after_thread_release_tsc: u64,
    pub boot_after_spawn_return_tsc: u64,
    pub guest_admit_tsc: u64,
    pub scheduler_admission_trace: StartupSchedulerAdmissionTrace,
    pub startup_mode: StartupMode,
    pub warm_pool_hit_tier: WarmPoolHitTier,
    pub warm_watermark_bytes: u64,
    pub requested_memory_bytes: u64,
}

impl StartupHostTimestamps {
    pub fn clear_boot_timestamps(&mut self) {
        self.boot_started_tsc = 0;
        self.boot_after_fs_read_tsc = 0;
        self.boot_after_elf_load_tsc = 0;
        self.elf_load_trace = StartupElfLoadTrace::default();
        self.boot_after_setup_vcpus_tsc = 0;
        self.boot_after_control_setup_tsc = 0;
        self.boot_after_thread_spawn_tsc = 0;
        self.boot_after_tid_collect_tsc = 0;
        self.cold_birth_affinity_eligible = false;
        self.cold_birth_affinity_used = false;
        self.cold_birth_affinity_core_count = 0;
        self.vcpu_thread_stack_size_bytes = 0;
        self.boot_after_thread_release_tsc = 0;
        self.boot_after_spawn_return_tsc = 0;
        self.guest_admit_tsc = 0;
        self.scheduler_admission_trace = StartupSchedulerAdmissionTrace::default();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupPhaseReport {
    pub canonical_vcpu: bool,
    pub startup_mode: StartupMode,
    pub warm_pool_hit_tier: WarmPoolHitTier,
    pub requested_memory_bytes: u64,
    pub warm_watermark_bytes: u64,
    pub create_started_tsc: u64,
    pub create_after_reserve_tsc: u64,
    pub create_finished_tsc: u64,
    pub create_trace: StartupCreateTrace,
    pub boot_started_tsc: u64,
    pub boot_after_fs_read_tsc: u64,
    pub boot_after_elf_load_tsc: u64,
    pub elf_load_trace: StartupElfLoadTrace,
    pub boot_after_setup_vcpus_tsc: u64,
    pub boot_after_control_setup_tsc: u64,
    pub boot_after_thread_spawn_tsc: u64,
    pub boot_after_tid_collect_tsc: u64,
    pub cold_birth_affinity_eligible: bool,
    pub cold_birth_affinity_used: bool,
    pub cold_birth_affinity_core_count: u32,
    pub vcpu_thread_stack_size_bytes: u64,
    pub boot_after_thread_release_tsc: u64,
    pub boot_after_spawn_return_tsc: u64,
    pub guest_admit_tsc: u64,
    pub scheduler_admission_trace: StartupSchedulerAdmissionTrace,
    pub create_active_ns: u64,
    pub create_reserve_cores_ns: u64,
    pub create_vm_validate_ns: u64,
    pub create_kvm_context_ns: u64,
    pub create_kvm_vm_ns: u64,
    pub create_memory_alloc_ns: u64,
    pub create_identity_page_tables_ns: u64,
    pub create_boot_gdt_ns: u64,
    pub create_boot_metadata_ns: u64,
    pub create_map_memory_ns: u64,
    pub create_cpuid_ns: u64,
    pub create_vcpu_setup_ns: u64,
    pub create_metrics_blocks_ns: u64,
    pub create_control_plane_ns: u64,
    pub create_net_backend_ns: u64,
    pub create_attached_dir_ns: u64,
    pub create_tail_ns: u64,
    pub boot_load_elf_ns: u64,
    pub boot_read_elf_ns: u64,
    pub boot_elf_copy_ns: u64,
    pub boot_elf_finalize_layout_ns: u64,
    pub boot_elf_control_reinit_ns: u64,
    pub boot_elf_tail_ns: u64,
    pub boot_host_post_elf_ns: u64,
    pub boot_setup_vcpus_ns: u64,
    pub boot_control_setup_ns: u64,
    pub boot_thread_spawn_ns: u64,
    pub boot_tid_collect_ns: u64,
    pub boot_thread_release_ns: u64,
    pub boot_spawn_return_ns: u64,
    pub boot_scheduler_admission_ns: u64,
    pub sched_spawn_return_to_first_slow_pass_ns: u64,
    pub sched_first_slow_pass_to_metrics_ns: u64,
    pub sched_metrics_to_after_plan_ns: u64,
    pub sched_after_plan_to_first_wake_attempt_ns: u64,
    pub sched_first_wake_attempt_to_waiter_ready_ns: u64,
    pub sched_waiter_ready_to_successful_wake_ns: u64,
    pub sched_successful_wake_to_admit_ns: u64,
    pub sched_spawn_return_to_vcpu_waiter_ready_ns: u64,
    pub sched_spawn_return_to_kflux_start_enter_ns: u64,
    pub boot_host_prep_ns: u64,
    pub guest_boot_ns: u64,
    pub page_setup_total_ns: u64,
    pub boot_complete_host_ns: u64,
    pub total_latency_ns: u64,
}

#[derive(Debug, Clone)]
pub struct CollectedMetrics {
    pub vcpu_id: u32,
    pub tsc_offset: i64,
    pub probes: Vec<ResolvedProbe>,
    pub deltas: Vec<u64>,
    pub boot_latency_ns: u64,
    pub startup: Option<StartupPhaseReport>,
}

/// Convert a guest-published `oldest_ready_tsc` (raw guest TSC, as captured
/// when the head-of-queue thread became runnable) into a host-side queue
/// delay in nanoseconds.
///
/// Host consumer of the guest's oldest-ready TSC:
/// 1. Sentinel `u64::MAX` → empty queue, return 0.
/// 2. Translate host TSC to the guest domain via the stored `tsc_offset`
///    captured at VM bring-up by [`capture_tsc_offset`].
/// 3. Saturating-subtract the head's guest-TSC from `guest_now_approx`; a
///    tsc-offset drift or pause straddling the sample clamps to 0.
/// 4. Scale cycles to nanoseconds via the existing [`tsc_to_ns`] helper.
#[inline]
pub fn vcpu_queue_delay_ns(
    oldest_ready_tsc: u64,
    host_now_tsc: u64,
    tsc_offset: i64,
    host_tsc_khz: u64,
) -> u64 {
    if oldest_ready_tsc == u64::MAX {
        return 0;
    }
    let guest_now_approx = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
    let delay_cycles = guest_now_approx.saturating_sub(oldest_ready_tsc);
    tsc_to_ns(delay_cycles, host_tsc_khz)
}

/// Read the exact host-minus-guest TSC offset from KVM.
///
/// Returns `tsc_offset = host_tsc - guest_tsc`, so `host_tsc == guest_tsc +
/// tsc_offset`. This is what [`guest_tsc_to_host_ns`] and
/// [`vcpu_queue_delay_ns`] consume to place a guest timestamp on the host
/// timeline.
///
/// KVM publishes the programmed offset as guest-minus-host through the x86
/// vCPU TSC attribute group, so negate its wrapping 64-bit value. Reading
/// IA32_TSC with `KVM_GET_MSRS` and sampling `rdtsc` afterwards measures the
/// ioctl return path as well. That error is one-sided -- it can only push the
/// guest's clock further into the past -- so repeating the sample does not
/// cancel it, and it is large enough to place a guest timestamp before a host
/// event that in fact preceded it.
///
/// The value is exact while TSC scaling is off, which this VMM never enables,
/// and it is captured before the guest runs.
pub fn capture_tsc_offset(vcpu_fd: &VcpuFd) -> Result<i64, std::io::Error> {
    let mut guest_minus_host = 0_u64;
    let attribute = kvm_device_attr {
        group: KVM_VCPU_TSC_CTRL,
        attr: u64::from(KVM_VCPU_TSC_OFFSET),
        addr: std::ptr::addr_of_mut!(guest_minus_host) as u64,
        flags: 0,
    };
    // SAFETY: the descriptor is a live vCPU. `addr` points to an aligned,
    // writable u64 that stays alive and exclusively borrowed until this
    // synchronous ioctl returns, and KVM retains neither pointer.
    let result = unsafe { libc::ioctl(vcpu_fd.as_raw_fd(), KVM_GET_DEVICE_ATTR, &attribute) };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(guest_minus_host.wrapping_neg() as i64)
}

/// Initialize a per-vCPU metrics block at the canonical GPA.
///
/// Writes a [`MetricsBlockHeader`] at `metrics_block_addr(vcpu_id)` and zeros
/// the probe area so stale data from previous VM runs doesn't appear valid.
pub fn init_metrics_block(
    memory: &mut MemoryRegion,
    vcpu_id: u32,
    tsc_offset: i64,
    host_tsc_khz: u64,
) -> crate::Result<()> {
    let gpa = metrics_block_addr(vcpu_id);

    let header = MetricsBlockHeader {
        magic: METRICS_MAGIC,
        version: METRICS_VERSION,
        vcpu_id,
        tsc_offset,
        host_tsc_khz,
        probe_count: 0,
        flags: 0,
        reserved: [0u8; 24],
    };

    memory.write_at(gpa, &header.to_bytes())?;

    let probe_area = [0u8; METRICS_BLOCK_SIZE - MetricsBlockHeader::BYTE_LEN];
    memory.write_at(
        gpa + MetricsBlockHeader::PROBE_AREA_OFFSET as u64,
        &probe_area,
    )?;

    Ok(())
}

/// Parse a vCPU's metrics block and resolve probes to host nanoseconds.
///
/// Warns if the block is not sealed but still collects probes.
/// Returns `None` if the magic number doesn't match (block not initialized).
pub fn collect_metrics(
    memory: &MemoryRegion,
    vcpu_id: u32,
    host_tsc_khz: u64,
) -> Option<CollectedMetrics> {
    collect_metrics_with_startup(memory, vcpu_id, host_tsc_khz, None)
}

pub fn collect_metrics_with_startup(
    memory: &MemoryRegion,
    vcpu_id: u32,
    host_tsc_khz: u64,
    startup_host: Option<&StartupHostTimestamps>,
) -> Option<CollectedMetrics> {
    let gpa = metrics_block_addr(vcpu_id) as usize;
    let block = memory.as_slice().get(gpa..gpa + METRICS_BLOCK_SIZE)?;
    collect_metrics_from_block(block, vcpu_id, host_tsc_khz, startup_host)
}

/// The same for a metrics block that was copied out of the guest's memory.
pub fn collect_metrics_from_block(
    slice: &[u8],
    vcpu_id: u32,
    host_tsc_khz: u64,
    startup_host: Option<&StartupHostTimestamps>,
) -> Option<CollectedMetrics> {
    let header_bytes = slice.first_chunk::<{ MetricsBlockHeader::BYTE_LEN }>()?;
    let header = MetricsBlockHeader::from_bytes(header_bytes);

    if header.magic != METRICS_MAGIC {
        return None;
    }

    if header.flags & METRICS_FLAG_SEALED == 0 {
        tracing::warn!(
            vcpu_id,
            probe_count = header.probe_count,
            "metrics block not sealed — collecting anyway"
        );
    }

    let probe_count = (header.probe_count as usize).min(MAX_PROBES_PER_BLOCK);
    let tsc_offset = header.tsc_offset;
    let mut probes = Vec::with_capacity(probe_count);
    for i in 0..probe_count {
        let offset = MetricsBlockHeader::probe_offset(i);
        if offset + MetricsProbe::BYTE_LEN > slice.len() {
            break;
        }
        let probe_id = u16::from_le_bytes(
            slice[offset + MetricsProbe::PROBE_ID_OFFSET..offset + MetricsProbe::PROBE_ID_END]
                .try_into()
                .unwrap(),
        );
        let tsc = u64::from_le_bytes(
            slice[offset + MetricsProbe::TSC_OFFSET..offset + MetricsProbe::TSC_END]
                .try_into()
                .unwrap(),
        );

        let host_ns = guest_tsc_to_host_ns(tsc, tsc_offset, host_tsc_khz);
        probes.push(ResolvedProbe {
            probe_id,
            guest_tsc: tsc,
            host_ns,
        });
    }

    let mut deltas = Vec::with_capacity(probes.len().saturating_sub(1));
    for i in 1..probes.len() {
        deltas.push(probes[i].host_ns.saturating_sub(probes[i - 1].host_ns));
    }

    let startup = startup_host
        .map(|startup_host| build_startup_report(vcpu_id, host_tsc_khz, &probes, startup_host));
    let boot_latency_ns = startup
        .as_ref()
        .map(|startup| startup.total_latency_ns)
        .unwrap_or(0);

    Some(CollectedMetrics {
        vcpu_id,
        tsc_offset,
        probes,
        deltas,
        boot_latency_ns,
        startup,
    })
}

fn build_startup_report(
    vcpu_id: u32,
    host_tsc_khz: u64,
    probes: &[ResolvedProbe],
    startup_host: &StartupHostTimestamps,
) -> StartupPhaseReport {
    let boot_complete_host_ns = probes
        .iter()
        .rev()
        .find(|probe| probe.probe_id == PROBE_BOOT_COMPLETE)
        .or_else(|| probes.last())
        .map(|probe| probe.host_ns)
        .unwrap_or(0);
    let create_active_ns = tsc_span_to_ns(
        startup_host.create_started_tsc,
        startup_host.create_finished_tsc,
        host_tsc_khz,
    );
    let create_trace = startup_host.create_trace;
    let create_reserve_cores_ns = tsc_span_to_ns(
        startup_host.create_started_tsc,
        startup_host.create_after_reserve_tsc,
        host_tsc_khz,
    );
    let create_vm_validate_ns = tsc_span_to_ns(
        create_trace.started_tsc,
        create_trace.after_validate_tsc,
        host_tsc_khz,
    );
    let create_kvm_context_ns = tsc_span_to_ns(
        create_trace.after_validate_tsc,
        create_trace.after_kvm_context_tsc,
        host_tsc_khz,
    );
    let create_kvm_vm_ns = tsc_span_to_ns(
        create_trace.after_kvm_context_tsc,
        create_trace.after_create_vm_tsc,
        host_tsc_khz,
    );
    let create_memory_alloc_ns = tsc_span_to_ns(
        create_trace.after_create_vm_tsc,
        create_trace.after_memory_alloc_tsc,
        host_tsc_khz,
    );
    let create_identity_page_tables_ns = tsc_span_to_ns(
        create_trace.after_memory_alloc_tsc,
        create_trace.after_identity_page_tables_tsc,
        host_tsc_khz,
    );
    let create_boot_gdt_ns = tsc_span_to_ns(
        create_trace.after_identity_page_tables_tsc,
        create_trace.after_boot_gdt_tsc,
        host_tsc_khz,
    );
    let create_boot_metadata_ns = tsc_span_to_ns(
        create_trace.after_boot_gdt_tsc,
        create_trace.after_boot_metadata_tsc,
        host_tsc_khz,
    );
    let create_map_memory_ns = tsc_span_to_ns(
        create_trace.after_boot_metadata_tsc,
        create_trace.after_map_memory_tsc,
        host_tsc_khz,
    );
    let create_cpuid_ns = tsc_span_to_ns(
        create_trace.after_map_memory_tsc,
        create_trace.after_cpuid_tsc,
        host_tsc_khz,
    );
    let create_vcpu_setup_ns = tsc_span_to_ns(
        create_trace.after_cpuid_tsc,
        create_trace.after_vcpu_setup_tsc,
        host_tsc_khz,
    );
    let create_metrics_blocks_ns = tsc_span_to_ns(
        create_trace.after_vcpu_setup_tsc,
        create_trace.after_metrics_blocks_tsc,
        host_tsc_khz,
    );
    let create_control_plane_ns = tsc_span_to_ns(
        create_trace.after_metrics_blocks_tsc,
        create_trace.after_control_plane_tsc,
        host_tsc_khz,
    );
    let create_net_backend_ns = tsc_span_to_ns(
        create_trace.after_control_plane_tsc,
        create_trace.after_net_backend_tsc,
        host_tsc_khz,
    );
    let create_attached_dir_ns = tsc_span_to_ns(
        create_trace.after_net_backend_tsc,
        create_trace.after_attached_dir_tsc,
        host_tsc_khz,
    );
    let create_tail_ns = tsc_span_to_ns(
        create_trace.after_attached_dir_tsc,
        startup_host.create_finished_tsc,
        host_tsc_khz,
    );
    let boot_load_elf_ns = tsc_span_to_ns(
        startup_host.boot_started_tsc,
        startup_host.boot_after_elf_load_tsc,
        host_tsc_khz,
    );
    let elf_load_trace = startup_host.elf_load_trace;
    let boot_read_elf_ns = tsc_span_to_ns(
        startup_host.boot_started_tsc,
        startup_host.boot_after_fs_read_tsc,
        host_tsc_khz,
    );
    let boot_elf_copy_ns = tsc_span_to_ns(
        elf_load_trace.started_tsc,
        elf_load_trace.after_elf_copy_tsc,
        host_tsc_khz,
    );
    let boot_elf_finalize_layout_ns = tsc_span_to_ns(
        elf_load_trace.after_elf_copy_tsc,
        elf_load_trace.after_finalize_layout_tsc,
        host_tsc_khz,
    );
    let boot_elf_control_reinit_ns = tsc_span_to_ns(
        elf_load_trace.after_finalize_layout_tsc,
        elf_load_trace.after_control_reinit_tsc,
        host_tsc_khz,
    );
    let boot_elf_tail_ns = tsc_span_to_ns(
        elf_load_trace.after_control_reinit_tsc,
        startup_host.boot_after_elf_load_tsc,
        host_tsc_khz,
    );
    let boot_host_post_elf_ns = tsc_span_to_ns(
        startup_host.boot_after_elf_load_tsc,
        startup_host.guest_admit_tsc,
        host_tsc_khz,
    );
    let boot_setup_vcpus_ns = tsc_span_to_ns(
        startup_host.boot_after_elf_load_tsc,
        startup_host.boot_after_setup_vcpus_tsc,
        host_tsc_khz,
    );
    let boot_control_setup_ns = tsc_span_to_ns(
        startup_host.boot_after_setup_vcpus_tsc,
        startup_host.boot_after_control_setup_tsc,
        host_tsc_khz,
    );
    let boot_thread_spawn_ns = tsc_span_to_ns(
        startup_host.boot_after_control_setup_tsc,
        startup_host.boot_after_thread_spawn_tsc,
        host_tsc_khz,
    );
    let boot_tid_collect_ns = tsc_span_to_ns(
        startup_host.boot_after_thread_spawn_tsc,
        startup_host.boot_after_tid_collect_tsc,
        host_tsc_khz,
    );
    let boot_thread_release_ns = tsc_span_to_ns(
        startup_host.boot_after_tid_collect_tsc,
        startup_host.boot_after_thread_release_tsc,
        host_tsc_khz,
    );
    let boot_spawn_return_ns = tsc_span_to_ns(
        startup_host.boot_after_thread_release_tsc,
        startup_host.boot_after_spawn_return_tsc,
        host_tsc_khz,
    );
    let boot_scheduler_admission_ns = tsc_span_to_ns(
        startup_host.boot_after_spawn_return_tsc,
        startup_host.guest_admit_tsc,
        host_tsc_khz,
    );
    let scheduler_admission_trace = startup_host.scheduler_admission_trace;
    let sched_admitted_tsc = if scheduler_admission_trace.admitted_tsc != 0 {
        scheduler_admission_trace.admitted_tsc
    } else {
        startup_host.guest_admit_tsc
    };
    let sched_spawn_return_to_first_slow_pass_ns = tsc_span_to_ns(
        startup_host.boot_after_spawn_return_tsc,
        scheduler_admission_trace.first_slow_pass_tsc,
        host_tsc_khz,
    );
    let sched_first_slow_pass_to_metrics_ns = tsc_span_to_ns(
        scheduler_admission_trace.first_slow_pass_tsc,
        scheduler_admission_trace.metrics_collected_tsc,
        host_tsc_khz,
    );
    let sched_metrics_to_after_plan_ns = tsc_span_to_ns(
        scheduler_admission_trace.metrics_collected_tsc,
        scheduler_admission_trace.after_plan_tsc,
        host_tsc_khz,
    );
    let sched_after_plan_to_first_wake_attempt_ns = tsc_span_to_ns(
        scheduler_admission_trace.after_plan_tsc,
        scheduler_admission_trace.first_wake_attempt_tsc,
        host_tsc_khz,
    );
    let sched_first_wake_attempt_to_waiter_ready_ns = tsc_span_to_ns(
        scheduler_admission_trace.first_wake_attempt_tsc,
        scheduler_admission_trace.waiter_ready_observed_tsc,
        host_tsc_khz,
    );
    let sched_waiter_ready_to_successful_wake_ns = tsc_span_to_ns(
        scheduler_admission_trace.waiter_ready_observed_tsc,
        scheduler_admission_trace.successful_wake_enter_tsc,
        host_tsc_khz,
    );
    let sched_successful_wake_to_admit_ns = tsc_span_to_ns(
        scheduler_admission_trace.successful_wake_enter_tsc,
        sched_admitted_tsc,
        host_tsc_khz,
    );
    let sched_spawn_return_to_vcpu_waiter_ready_ns = tsc_span_to_ns(
        startup_host.boot_after_spawn_return_tsc,
        scheduler_admission_trace.vcpu_waiter_ready_tsc,
        host_tsc_khz,
    );
    let sched_spawn_return_to_kflux_start_enter_ns = tsc_span_to_ns(
        startup_host.boot_after_spawn_return_tsc,
        scheduler_admission_trace.vcpu_kflux_start_enter_tsc,
        host_tsc_khz,
    );
    let boot_host_prep_ns = tsc_span_to_ns(
        startup_host.boot_started_tsc,
        startup_host.guest_admit_tsc,
        host_tsc_khz,
    );
    let guest_admit_ns = tsc_to_ns(startup_host.guest_admit_tsc, host_tsc_khz);
    let guest_boot_ns = if boot_complete_host_ns > 0 && guest_admit_ns > 0 {
        boot_complete_host_ns.saturating_sub(guest_admit_ns)
    } else {
        0
    };
    let total_latency_ns = create_active_ns
        .saturating_add(boot_host_prep_ns)
        .saturating_add(guest_boot_ns);
    let page_setup_total_ns =
        create_identity_page_tables_ns.saturating_add(boot_elf_finalize_layout_ns);

    StartupPhaseReport {
        canonical_vcpu: vcpu_id == 0,
        startup_mode: startup_host.startup_mode,
        warm_pool_hit_tier: startup_host.warm_pool_hit_tier,
        requested_memory_bytes: startup_host.requested_memory_bytes,
        warm_watermark_bytes: startup_host.warm_watermark_bytes,
        create_started_tsc: startup_host.create_started_tsc,
        create_after_reserve_tsc: startup_host.create_after_reserve_tsc,
        create_finished_tsc: startup_host.create_finished_tsc,
        create_trace,
        boot_started_tsc: startup_host.boot_started_tsc,
        boot_after_fs_read_tsc: startup_host.boot_after_fs_read_tsc,
        boot_after_elf_load_tsc: startup_host.boot_after_elf_load_tsc,
        elf_load_trace,
        boot_after_setup_vcpus_tsc: startup_host.boot_after_setup_vcpus_tsc,
        boot_after_control_setup_tsc: startup_host.boot_after_control_setup_tsc,
        boot_after_thread_spawn_tsc: startup_host.boot_after_thread_spawn_tsc,
        boot_after_tid_collect_tsc: startup_host.boot_after_tid_collect_tsc,
        cold_birth_affinity_eligible: startup_host.cold_birth_affinity_eligible,
        cold_birth_affinity_used: startup_host.cold_birth_affinity_used,
        cold_birth_affinity_core_count: startup_host.cold_birth_affinity_core_count,
        vcpu_thread_stack_size_bytes: startup_host.vcpu_thread_stack_size_bytes,
        boot_after_thread_release_tsc: startup_host.boot_after_thread_release_tsc,
        boot_after_spawn_return_tsc: startup_host.boot_after_spawn_return_tsc,
        guest_admit_tsc: startup_host.guest_admit_tsc,
        scheduler_admission_trace,
        create_active_ns,
        create_reserve_cores_ns,
        create_vm_validate_ns,
        create_kvm_context_ns,
        create_kvm_vm_ns,
        create_memory_alloc_ns,
        create_identity_page_tables_ns,
        create_boot_gdt_ns,
        create_boot_metadata_ns,
        create_map_memory_ns,
        create_cpuid_ns,
        create_vcpu_setup_ns,
        create_metrics_blocks_ns,
        create_control_plane_ns,
        create_net_backend_ns,
        create_attached_dir_ns,
        create_tail_ns,
        boot_load_elf_ns,
        boot_read_elf_ns,
        boot_elf_copy_ns,
        boot_elf_finalize_layout_ns,
        boot_elf_control_reinit_ns,
        boot_elf_tail_ns,
        boot_host_post_elf_ns,
        boot_setup_vcpus_ns,
        boot_control_setup_ns,
        boot_thread_spawn_ns,
        boot_tid_collect_ns,
        boot_thread_release_ns,
        boot_spawn_return_ns,
        boot_scheduler_admission_ns,
        sched_spawn_return_to_first_slow_pass_ns,
        sched_first_slow_pass_to_metrics_ns,
        sched_metrics_to_after_plan_ns,
        sched_after_plan_to_first_wake_attempt_ns,
        sched_first_wake_attempt_to_waiter_ready_ns,
        sched_waiter_ready_to_successful_wake_ns,
        sched_successful_wake_to_admit_ns,
        sched_spawn_return_to_vcpu_waiter_ready_ns,
        sched_spawn_return_to_kflux_start_enter_ns,
        boot_host_prep_ns,
        guest_boot_ns,
        page_setup_total_ns,
        boot_complete_host_ns,
        total_latency_ns,
    }
}

fn tsc_span_to_ns(start_tsc: u64, end_tsc: u64, host_tsc_khz: u64) -> u64 {
    if start_tsc == 0 || end_tsc == 0 {
        return 0;
    }
    tsc_to_ns(end_tsc.saturating_sub(start_tsc), host_tsc_khz)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::layout::METRICS_BASE;

    fn test_memory() -> MemoryRegion {
        MemoryRegion::new(0, 0x100000, 0).expect("failed to allocate test memory")
    }

    /// Program a known offset through `KVM_SET_DEVICE_ATTR` and require the
    /// capture to return exactly its negation. An MSR-plus-`rdtsc` estimate
    /// fails this for a programmed zero: it returns the cost of the ioctl that
    /// takes the sample.
    #[test]
    #[ignore = "requires /dev/kvm and the x86 vCPU TSC offset attribute"]
    fn captured_tsc_offset_matches_programmed_offset_exactly() {
        const KVM_SET_DEVICE_ATTR: libc::c_ulong = libc::_IOW::<kvm_device_attr>(0xae, 0xe1);
        let kvm = kvm_ioctls::Kvm::new().unwrap();
        let vm = kvm.create_vm().unwrap();
        let vcpu = vm.create_vcpu(0).unwrap();
        for programmed in [0_i64, 1_000_000, -1_000_000] {
            let guest_minus_host = programmed as u64;
            let attribute = kvm_device_attr {
                group: KVM_VCPU_TSC_CTRL,
                attr: u64::from(KVM_VCPU_TSC_OFFSET),
                addr: std::ptr::addr_of!(guest_minus_host) as u64,
                flags: 0,
            };
            // SAFETY: the descriptor is a live vCPU; the attribute and the u64
            // it points at both outlive this synchronous read-only input.
            let result = unsafe { libc::ioctl(vcpu.as_raw_fd(), KVM_SET_DEVICE_ATTR, &attribute) };
            assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
            assert_eq!(capture_tsc_offset(&vcpu).unwrap(), -programmed);
        }
    }

    fn write_probe(mem: &mut [u8], offset: usize, probe_id: u16, tsc: u64) {
        mem[offset + MetricsProbe::PROBE_ID_OFFSET..offset + MetricsProbe::PROBE_ID_END]
            .copy_from_slice(&probe_id.to_le_bytes());
        mem[offset + MetricsProbe::TSC_OFFSET..offset + MetricsProbe::TSC_END]
            .copy_from_slice(&tsc.to_le_bytes());
    }

    #[test]
    fn test_vcpu_queue_delay_ns_sentinel_is_empty() {
        // Boundary: u64::MAX sentinel → empty queue → 0.
        assert_eq!(
            vcpu_queue_delay_ns(u64::MAX, 5_000_000, 1_000_000, 3_200_000),
            0
        );
    }

    #[test]
    fn test_vcpu_queue_delay_ns_saturates_when_oldest_exceeds_now() {
        // Boundary: guest_now_approx < oldest (drift / straddled pause)
        // clamps to 0 rather than wrapping around.
        let host_now_tsc: u64 = 10_000_000;
        let tsc_offset: i64 = 1_000_000;
        let guest_now_approx = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
        let oldest = guest_now_approx + 500_000; // published slightly in the future
        assert_eq!(
            vcpu_queue_delay_ns(oldest, host_now_tsc, tsc_offset, 3_200_000),
            0
        );
    }

    #[test]
    fn test_vcpu_queue_delay_ns_zero_when_oldest_equals_now() {
        // Boundary: oldest == guest_now_approx → 0 cycles → 0 ns.
        let host_now_tsc: u64 = 10_000_000;
        let tsc_offset: i64 = 1_000_000;
        let guest_now_approx = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
        assert_eq!(
            vcpu_queue_delay_ns(guest_now_approx, host_now_tsc, tsc_offset, 3_200_000),
            0
        );
    }

    #[test]
    fn test_vcpu_queue_delay_ns_normal_path_matches_expected_delay() {
        // Normal: host_tsc_khz = 3_200_000, tsc_offset = +1_000_000,
        // oldest = host_now - tsc_offset - 3_200_000 cycles → 1_000_000 ns (1 ms).
        let host_now_tsc: u64 = 100_000_000;
        let tsc_offset: i64 = 1_000_000;
        let host_tsc_khz: u64 = 3_200_000;
        let guest_now_approx = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
        let oldest = guest_now_approx - 3_200_000; // exactly 1 ms of delay
        assert_eq!(
            vcpu_queue_delay_ns(oldest, host_now_tsc, tsc_offset, host_tsc_khz),
            1_000_000
        );
    }

    #[test]
    fn test_init_metrics_block_writes_correct_header() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, -5000, 3_200_000).expect("init_metrics_block failed");

        let slice = memory.as_slice();
        let gpa = METRICS_BASE as usize;
        let header_bytes: [u8; MetricsBlockHeader::BYTE_LEN] = slice
            [gpa..gpa + MetricsBlockHeader::BYTE_LEN]
            .try_into()
            .unwrap();
        let header = MetricsBlockHeader::from_bytes(&header_bytes);

        assert_eq!(header.magic, METRICS_MAGIC);
        assert_eq!(header.version, METRICS_VERSION);
        assert_eq!(header.vcpu_id, 0);
        assert_eq!(header.tsc_offset, -5000);
        assert_eq!(header.host_tsc_khz, 3_200_000);
        assert_eq!(header.probe_count, 0);
        assert_eq!(header.flags, 0);

        let probe_area =
            &slice[gpa + MetricsBlockHeader::PROBE_AREA_OFFSET..gpa + METRICS_BLOCK_SIZE];
        assert!(probe_area.iter().all(|&b| b == 0), "probe area not zeroed");
    }

    #[test]
    fn test_collect_metrics_parses_probes_correctly() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        let gpa = METRICS_BASE as usize;
        let mem = memory.as_mut_slice();

        mem[gpa + MetricsBlockHeader::PROBE_COUNT_OFFSET
            ..gpa + MetricsBlockHeader::PROBE_COUNT_END]
            .copy_from_slice(&3u32.to_le_bytes());
        mem[gpa + MetricsBlockHeader::FLAGS_OFFSET..gpa + MetricsBlockHeader::FLAGS_END]
            .copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());

        write_probe(
            mem,
            gpa + MetricsBlockHeader::probe_offset(0),
            0x0001,
            1_000_000,
        );
        write_probe(
            mem,
            gpa + MetricsBlockHeader::probe_offset(1),
            0x0002,
            1_500_000,
        );
        write_probe(
            mem,
            gpa + MetricsBlockHeader::probe_offset(2),
            0x0003,
            2_200_000,
        );

        let result = collect_metrics(&memory, 0, 3_200_000);
        assert!(result.is_some(), "collect_metrics returned None");
        let collected = result.unwrap();

        assert_eq!(collected.vcpu_id, 0);
        assert_eq!(collected.tsc_offset, 0);
        assert_eq!(collected.probes.len(), 3);
        assert_eq!(collected.deltas.len(), 2);

        assert_eq!(collected.probes[0].probe_id, 0x0001);
        assert_eq!(collected.probes[0].guest_tsc, 1_000_000);
        assert_eq!(collected.probes[0].host_ns, 312_500);

        assert_eq!(collected.probes[1].probe_id, 0x0002);
        assert_eq!(collected.probes[1].guest_tsc, 1_500_000);
        assert_eq!(collected.probes[1].host_ns, 468_750);

        assert_eq!(collected.probes[2].probe_id, 0x0003);
        assert_eq!(collected.probes[2].guest_tsc, 2_200_000);
        assert_eq!(collected.probes[2].host_ns, 687_500);

        assert_eq!(collected.deltas[0], 156_250);
        assert_eq!(collected.deltas[1], 218_750);
        assert_eq!(collected.boot_latency_ns, 0);
        assert!(collected.startup.is_none());
    }

    #[test]
    fn test_collect_metrics_without_startup_returns_probe_only_metrics() {
        let mut memory = test_memory();
        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        let gpa = METRICS_BASE as usize;
        let mem = memory.as_mut_slice();
        mem[gpa + MetricsBlockHeader::PROBE_COUNT_OFFSET
            ..gpa + MetricsBlockHeader::PROBE_COUNT_END]
            .copy_from_slice(&1u32.to_le_bytes());
        mem[gpa + MetricsBlockHeader::FLAGS_OFFSET..gpa + MetricsBlockHeader::FLAGS_END]
            .copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());
        write_probe(
            mem,
            gpa + MetricsBlockHeader::probe_offset(0),
            hyperflux_common::metrics::PROBE_APP_BASE,
            1_500_000,
        );

        let collected = collect_metrics(&memory, 0, 3_200_000).expect("collect_metrics");
        assert_eq!(collected.probes[0].host_ns, 468_750);
        assert_eq!(collected.boot_latency_ns, 0);
        assert!(collected.startup.is_none());
    }

    #[test]
    fn test_collect_metrics_with_startup_builds_explicit_phase_report() {
        let mut memory = test_memory();
        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        let gpa = METRICS_BASE as usize;
        let mem = memory.as_mut_slice();
        mem[gpa + MetricsBlockHeader::PROBE_COUNT_OFFSET
            ..gpa + MetricsBlockHeader::PROBE_COUNT_END]
            .copy_from_slice(&1u32.to_le_bytes());
        mem[gpa + MetricsBlockHeader::FLAGS_OFFSET..gpa + MetricsBlockHeader::FLAGS_END]
            .copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());
        write_probe(
            mem,
            gpa + MetricsBlockHeader::probe_offset(0),
            PROBE_BOOT_COMPLETE,
            2_000_000,
        );

        let startup = StartupHostTimestamps {
            create_started_tsc: 100_000,
            create_finished_tsc: 500_000,
            boot_started_tsc: 700_000,
            boot_after_elf_load_tsc: 900_000,
            guest_admit_tsc: 1_200_000,
            startup_mode: StartupMode::Warm,
            warm_pool_hit_tier: WarmPoolHitTier::Tier1ExactOrOver,
            warm_watermark_bytes: 32 * 1024 * 1024,
            requested_memory_bytes: 32 * 1024 * 1024,
            ..StartupHostTimestamps::default()
        };

        let collected = collect_metrics_with_startup(&memory, 0, 3_200_000, Some(&startup))
            .expect("collect_metrics");
        let startup_report = collected.startup.expect("startup report");

        assert_eq!(startup_report.startup_mode, StartupMode::Warm);
        assert_eq!(
            startup_report.warm_pool_hit_tier,
            WarmPoolHitTier::Tier1ExactOrOver
        );
        assert_eq!(startup_report.create_active_ns, 125_000);
        assert_eq!(startup_report.boot_load_elf_ns, 62_500);
        assert_eq!(startup_report.boot_host_post_elf_ns, 93_750);
        assert_eq!(startup_report.boot_host_prep_ns, 156_250);
        assert_eq!(startup_report.boot_complete_host_ns, 625_000);
        assert_eq!(startup_report.guest_boot_ns, 250_000);
        assert_eq!(startup_report.total_latency_ns, 531_250);
        assert_eq!(collected.boot_latency_ns, 531_250);
    }

    #[test]
    fn test_tsc_fallback_offset_zero() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, 0, 3_200_000)
            .expect("init_metrics_block should not panic with tsc_offset=0");

        let slice = memory.as_slice();
        let gpa = METRICS_BASE as usize;
        let header_bytes: [u8; MetricsBlockHeader::BYTE_LEN] = slice
            [gpa..gpa + MetricsBlockHeader::BYTE_LEN]
            .try_into()
            .unwrap();
        let header = MetricsBlockHeader::from_bytes(&header_bytes);

        assert_eq!(header.tsc_offset, 0);
        assert_eq!(header.magic, METRICS_MAGIC);
    }

    #[test]
    fn test_overflow_protection_max_probes() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        let gpa = METRICS_BASE as usize;

        {
            let mem = memory.as_mut_slice();
            let probe_count = MAX_PROBES_PER_BLOCK as u32;
            mem[gpa + MetricsBlockHeader::PROBE_COUNT_OFFSET
                ..gpa + MetricsBlockHeader::PROBE_COUNT_END]
                .copy_from_slice(&probe_count.to_le_bytes());
            mem[gpa + MetricsBlockHeader::FLAGS_OFFSET..gpa + MetricsBlockHeader::FLAGS_END]
                .copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());

            for i in 0..MAX_PROBES_PER_BLOCK {
                let offset = gpa + MetricsBlockHeader::probe_offset(i);
                if offset + MetricsProbe::BYTE_LEN > mem.len() {
                    break;
                }
                write_probe(mem, offset, i as u16, (i as u64 + 1) * 1_000);
            }
        }

        let result = collect_metrics(&memory, 0, 3_200_000);
        assert!(result.is_some());
        let collected = result.unwrap();
        assert_eq!(collected.probes.len(), MAX_PROBES_PER_BLOCK);
        assert_eq!(collected.deltas.len(), MAX_PROBES_PER_BLOCK - 1);

        {
            let mem = memory.as_mut_slice();
            mem[gpa + MetricsBlockHeader::PROBE_COUNT_OFFSET
                ..gpa + MetricsBlockHeader::PROBE_COUNT_END]
                .copy_from_slice(&(MAX_PROBES_PER_BLOCK as u32 + 1).to_le_bytes());
        }

        let result = collect_metrics(&memory, 0, 3_200_000);
        assert!(result.is_some());
        let collected = result.unwrap();
        assert_eq!(collected.probes.len(), MAX_PROBES_PER_BLOCK);
    }
}
