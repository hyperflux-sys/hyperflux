//! Host-side metrics initialization and collection.
//!
//! Provides three core functions:
//! - [`capture_tsc_offset`]: Read guest TSC from KVM MSR, compute host-guest delta
//! - [`init_metrics_block`]: Zero and initialize a per-vCPU metrics block header
//! - [`collect_metrics`]: Parse metrics blocks and resolve probes to host nanoseconds

use kvm_bindings::{Msrs, kvm_msr_entry};
use kvm_ioctls::VcpuFd;

use crate::memory::MemoryRegion;
use hyperflux_common::layout::{
    MAX_PROBES_PER_BLOCK, METRICS_BLOCK_SIZE, METRICS_FLAG_SEALED, METRICS_MAGIC, METRICS_VERSION,
    MetricsBlockHeader, MetricsProbe, metrics_block_addr,
};
use hyperflux_common::metrics::{ResolvedProbe, guest_tsc_to_host_ns, tsc_to_ns};

/// MSR index for the IA32_TSC register.
const MSR_IA32_TSC: u32 = 0x10;

#[derive(Debug, Clone)]
pub struct CollectedMetrics {
    pub vcpu_id: u32,
    pub tsc_offset: i64,
    pub probes: Vec<ResolvedProbe>,
    pub deltas: Vec<u64>,
    pub boot_start_ns: u64,
    pub boot_latency_ns: u64,
}

/// Read the current host TSC.
#[inline]
pub fn host_tsc_now() -> u64 {
    #[cfg(target_arch = "x86_64")]
    {
        unsafe { core::arch::x86_64::_rdtsc() }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

/// Read the guest TSC from KVM via MSR and compute the host-guest offset.
///
/// Returns `tsc_offset = host_tsc - guest_tsc` so that:
///   `host_tsc ≈ guest_tsc + tsc_offset`
///
/// The host `rdtsc` is read immediately after the KVM MSR read to minimize drift.
pub fn capture_tsc_offset(vcpu_fd: &VcpuFd) -> Result<i64, std::io::Error> {
    let mut msrs = Msrs::from_entries(&[kvm_msr_entry {
        index: MSR_IA32_TSC,
        reserved: 0,
        data: 0,
    }])
    .map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("failed to create Msrs: {e:?}"),
        )
    })?;

    let nmsrs = vcpu_fd.get_msrs(&mut msrs).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("KVM_GET_MSRS failed: {e}"),
        )
    })?;

    if nmsrs == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "KVM_GET_MSRS returned 0 MSRs",
        ));
    }

    let guest_tsc = msrs.as_slice()[0].data;

    // Read host TSC immediately after to minimize drift.
    let host_tsc: u64;
    #[cfg(target_arch = "x86_64")]
    {
        host_tsc = unsafe { core::arch::x86_64::_rdtsc() };
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        host_tsc = 0;
    }

    Ok(host_tsc as i64 - guest_tsc as i64)
}

/// Initialize a per-vCPU metrics block at the canonical GPA.
///
/// Writes a [`MetricsBlockHeader`] at `metrics_block_addr(vcpu_id)` and zeros
/// the probe area (bytes 64..4096) so stale data from previous VM runs
/// doesn't appear valid.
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
        boot_start_tsc: 0,
        reserved: [0u8; 16],
    };

    memory.write_at(gpa, &header.to_bytes())?;

    let probe_area = [0u8; METRICS_BLOCK_SIZE - 64];
    memory.write_at(gpa + 64, &probe_area)?;

    Ok(())
}

/// Write the current host TSC into every vCPU's metrics header.
pub fn set_boot_start_tsc(memory: &mut MemoryRegion, num_vcpus: usize) {
    set_boot_start_tsc_value(memory, num_vcpus, host_tsc_now());
}

/// Write a caller-supplied host TSC into every vCPU's metrics header.
pub fn set_boot_start_tsc_value(memory: &mut MemoryRegion, num_vcpus: usize, boot_start_tsc: u64) {
    for i in 0..num_vcpus {
        // boot_start_tsc lives at offset 40 within MetricsBlockHeader
        let gpa = metrics_block_addr(i as u32) + 40;
        let _ = memory.write_at(gpa, &boot_start_tsc.to_le_bytes());
    }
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
    let gpa = metrics_block_addr(vcpu_id) as usize;
    let slice = memory.as_slice();

    if gpa + METRICS_BLOCK_SIZE > slice.len() {
        return None;
    }

    let header_bytes: &[u8; 64] = slice[gpa..gpa + 64].try_into().ok()?;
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
    let probe_size = core::mem::size_of::<MetricsProbe>();

    let mut probes = Vec::with_capacity(probe_count);
    for i in 0..probe_count {
        let offset = gpa + 64 + i * probe_size;
        if offset + probe_size > slice.len() {
            break;
        }
        let probe_id = u16::from_le_bytes(slice[offset..offset + 2].try_into().unwrap());
        let tsc = u64::from_le_bytes(slice[offset + 2..offset + 10].try_into().unwrap());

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

    let boot_start_ns = if header.boot_start_tsc > 0 {
        tsc_to_ns(header.boot_start_tsc, host_tsc_khz)
    } else {
        0
    };

    let boot_latency_ns = if boot_start_ns > 0 && !probes.is_empty() {
        probes.last().unwrap().host_ns.saturating_sub(boot_start_ns)
    } else {
        0
    };

    Some(CollectedMetrics {
        vcpu_id,
        tsc_offset,
        probes,
        deltas,
        boot_start_ns,
        boot_latency_ns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::layout::METRICS_BASE;

    fn test_memory() -> MemoryRegion {
        MemoryRegion::new(0, 0x100000, 0).expect("failed to allocate test memory")
    }

    fn write_probe(mem: &mut [u8], offset: usize, probe_id: u16, tsc: u64) {
        mem[offset..offset + 2].copy_from_slice(&probe_id.to_le_bytes());
        mem[offset + 2..offset + 10].copy_from_slice(&tsc.to_le_bytes());
    }

    #[test]
    fn test_init_metrics_block_writes_correct_header() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, -5000, 3_200_000).expect("init_metrics_block failed");

        let slice = memory.as_slice();
        let gpa = METRICS_BASE as usize;
        let header_bytes: [u8; 64] = slice[gpa..gpa + 64].try_into().unwrap();
        let header = MetricsBlockHeader::from_bytes(&header_bytes);

        assert_eq!(header.magic, METRICS_MAGIC);
        assert_eq!(header.version, METRICS_VERSION);
        assert_eq!(header.vcpu_id, 0);
        assert_eq!(header.tsc_offset, -5000);
        assert_eq!(header.host_tsc_khz, 3_200_000);
        assert_eq!(header.probe_count, 0);
        assert_eq!(header.flags, 0);

        let probe_area = &slice[gpa + 64..gpa + METRICS_BLOCK_SIZE];
        assert!(probe_area.iter().all(|&b| b == 0), "probe area not zeroed");
    }

    #[test]
    fn test_collect_metrics_parses_probes_correctly() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        let gpa = METRICS_BASE as usize;
        let mem = memory.as_mut_slice();

        mem[gpa + 32..gpa + 36].copy_from_slice(&3u32.to_le_bytes());
        mem[gpa + 36..gpa + 40].copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());

        write_probe(mem, gpa + 64, 0x0001, 1_000_000);
        write_probe(mem, gpa + 74, 0x0002, 1_500_000);
        write_probe(mem, gpa + 84, 0x0003, 2_200_000);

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
    }

    #[test]
    fn test_set_boot_start_tsc_value_writes_exact_value() {
        let mut memory = test_memory();
        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");

        set_boot_start_tsc_value(&mut memory, 1, 123_456_789);

        let slice = memory.as_slice();
        let gpa = METRICS_BASE as usize;
        let header_bytes: [u8; 64] = slice[gpa..gpa + 64].try_into().unwrap();
        let header = MetricsBlockHeader::from_bytes(&header_bytes);

        assert_eq!(header.boot_start_tsc, 123_456_789);
    }

    #[test]
    fn test_collect_metrics_uses_boot_start_tsc_for_end_to_end_latency() {
        let mut memory = test_memory();
        init_metrics_block(&mut memory, 0, 0, 3_200_000).expect("init_metrics_block failed");
        set_boot_start_tsc_value(&mut memory, 1, 900_000);

        let gpa = METRICS_BASE as usize;
        let mem = memory.as_mut_slice();
        mem[gpa + 32..gpa + 36].copy_from_slice(&1u32.to_le_bytes());
        mem[gpa + 36..gpa + 40].copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());
        write_probe(
            mem,
            gpa + 64,
            hyperflux_common::metrics::PROBE_APP_BASE,
            1_500_000,
        );

        let collected = collect_metrics(&memory, 0, 3_200_000).expect("collect_metrics");
        assert_eq!(collected.boot_start_ns, 281_250);
        assert_eq!(collected.probes[0].host_ns, 468_750);
        assert_eq!(collected.boot_latency_ns, 187_500);
    }

    #[test]
    fn test_tsc_fallback_offset_zero() {
        let mut memory = test_memory();

        init_metrics_block(&mut memory, 0, 0, 3_200_000)
            .expect("init_metrics_block should not panic with tsc_offset=0");

        let slice = memory.as_slice();
        let gpa = METRICS_BASE as usize;
        let header_bytes: [u8; 64] = slice[gpa..gpa + 64].try_into().unwrap();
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
            mem[gpa + 32..gpa + 36].copy_from_slice(&probe_count.to_le_bytes());
            mem[gpa + 36..gpa + 40].copy_from_slice(&METRICS_FLAG_SEALED.to_le_bytes());

            for i in 0..MAX_PROBES_PER_BLOCK {
                let offset = gpa + 64 + i * 10;
                if offset + 10 > mem.len() {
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
            mem[gpa + 32..gpa + 36]
                .copy_from_slice(&(MAX_PROBES_PER_BLOCK as u32 + 1).to_le_bytes());
        }

        let result = collect_metrics(&memory, 0, 3_200_000);
        assert!(result.is_some());
        let collected = result.unwrap();
        assert_eq!(collected.probes.len(), MAX_PROBES_PER_BLOCK);
    }
}
