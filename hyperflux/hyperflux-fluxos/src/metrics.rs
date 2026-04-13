use core::arch::asm;
use core::ptr::{read_volatile, write_volatile};

use hyperflux_common::layout::{
    METRICS_BLOCK_SIZE, METRICS_FLAG_SEALED, MetricsBlockHeader, MetricsProbe, metrics_block_addr,
};

use hyperflux_common::MAX_SUPPORTED_VCPUS;

const MAX_PROBES_PER_BLOCK: u32 =
    ((METRICS_BLOCK_SIZE - MetricsBlockHeader::BYTE_LEN) / MetricsProbe::BYTE_LEN) as u32;

pub fn cpuid_has_rdtscp() -> bool {
    let edx: u32;
    let _tmp: u32;
    unsafe {
        asm!(
            "xchg {_tmp:e}, ebx",
            "cpuid",
            "xchg {_tmp:e}, ebx",
            inlateout("eax") 0x8000_0001u32 => _,
            lateout("ecx") _,
            lateout("edx") edx,
            _tmp = lateout(reg) _tmp,
            options(nomem, nostack, preserves_flags)
        );
    }
    ((edx >> 27) & 1) != 0
}

#[inline(always)]
pub fn read_tsc_serialized() -> u64 {
    let lo: u32;
    let hi: u32;
    unsafe {
        asm!(
            "rdtscp",
            out("eax") lo,
            out("edx") hi,
            out("ecx") _,
            options(nomem, nostack, preserves_flags)
        );
        asm!("lfence", options(nomem, nostack, preserves_flags));
    }
    ((hi as u64) << 32) | (lo as u64)
}

#[inline(always)]
fn read_tsc() -> u64 {
    let lo: u32;
    let hi: u32;
    unsafe {
        asm!("rdtsc", out("eax") lo, out("edx") hi, options(nomem, nostack, preserves_flags));
    }
    ((hi as u64) << 32) | (lo as u64)
}

#[derive(Clone, Copy)]
pub struct MetricsWriter {
    header: *mut MetricsBlockHeader,
    probes_base: *mut u8,
    max_probes: u32,
}

impl MetricsWriter {
    pub fn init(vcpu_id: u32) -> Self {
        let header = metrics_block_addr(vcpu_id) as *mut MetricsBlockHeader;
        let probes_base = (header as *mut u8).wrapping_add(MetricsBlockHeader::PROBE_AREA_OFFSET);

        Self {
            header,
            probes_base,
            max_probes: MAX_PROBES_PER_BLOCK,
        }
    }

    #[inline(always)]
    pub fn record(&self, probe_id: u16) {
        let probe_count_ptr = unsafe {
            (self.header as *mut u8).add(MetricsBlockHeader::PROBE_COUNT_OFFSET) as *mut u32
        };
        let probe_count = unsafe { read_volatile(probe_count_ptr) };
        if probe_count >= self.max_probes {
            return;
        }

        let tsc = read_tsc();
        let probe_ptr = unsafe {
            self.probes_base
                .add(probe_count as usize * MetricsProbe::BYTE_LEN)
        };

        unsafe {
            write_volatile(probe_ptr as *mut u16, probe_id);
            write_volatile(probe_ptr.add(MetricsProbe::TSC_OFFSET) as *mut u64, tsc);
            write_volatile(probe_count_ptr, probe_count + 1);
        }
    }

    #[inline(always)]
    pub fn record_with_value(&self, probe_id: u16, value: u64) {
        let probe_count_ptr = unsafe {
            (self.header as *mut u8).add(MetricsBlockHeader::PROBE_COUNT_OFFSET) as *mut u32
        };
        let probe_count = unsafe { read_volatile(probe_count_ptr) };
        if probe_count >= self.max_probes {
            return;
        }

        let probe_ptr = unsafe {
            self.probes_base
                .add(probe_count as usize * MetricsProbe::BYTE_LEN)
        };

        unsafe {
            write_volatile(probe_ptr as *mut u16, probe_id);
            write_volatile(probe_ptr.add(MetricsProbe::TSC_OFFSET) as *mut u64, value);
            write_volatile(probe_count_ptr, probe_count + 1);
        }
    }

    pub fn seal(&self) {
        let flags_ptr =
            unsafe { (self.header as *mut u8).add(MetricsBlockHeader::FLAGS_OFFSET) as *mut u32 };
        let flags = unsafe { read_volatile(flags_ptr) };
        unsafe { write_volatile(flags_ptr, flags | METRICS_FLAG_SEALED) };
    }
}

static mut METRICS_WRITERS: [Option<MetricsWriter>; MAX_SUPPORTED_VCPUS] =
    [None; MAX_SUPPORTED_VCPUS];

pub fn init_metrics(vcpu_id: u32) {
    let writer = MetricsWriter::init(vcpu_id);
    let idx = vcpu_id as usize;
    if idx >= MAX_SUPPORTED_VCPUS {
        return;
    }

    unsafe {
        METRICS_WRITERS[idx] = Some(writer);
    }
}

pub fn record_probe(probe_id: u16) {
    // Use null-safe rdgsbase instead of this_vcpu_id() to handle early boot
    // before the per-CPU GS base is initialized by init_scheduler.
    let ptr = crate::percpu::rdgsbase();
    let idx = if ptr.is_null() {
        0
    } else {
        unsafe { (*ptr).vcpu_id }
    };
    if idx >= MAX_SUPPORTED_VCPUS {
        return;
    }

    let writer = unsafe { METRICS_WRITERS[idx] };
    if let Some(writer) = writer {
        writer.record(probe_id);
    }
}
