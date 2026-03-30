#![no_std]
#![no_main]

use hyperflux_common::BOOT_INFO_ADDR;
use hyperflux_common::control::CONTROL_PLANE_BASE;

hyperflux_fluxos::entry!(main);

fn read_tsc() -> u64 {
    let lo: u32;
    let hi: u32;
    unsafe {
        asm!("rdtsc", out("eax") lo, out("edx") hi, options(nomem, nostack, preserves_flags));
    }
    ((hi as u64) << 32) | (lo as u64)
}

fn cycles_to_ns(cycles: u64, tsc_khz: u64) -> u64 {
    if tsc_khz == 0 { return 0; }
    ((cycles as u128).saturating_mul(1_000_000) / tsc_khz as u128).min(u64::MAX as u128) as u64
}

fn main() {
    // Read host-domain timestamps from BootInfo
    let boot_tsc = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 8) as *const u64) };
    let vcpu_start_tsc = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 24) as *const u64) };

    // Capture current guest TSC
    let now_tsc = read_tsc();

    // Total startup: host setup + guest boot
    let host_setup_cycles = vcpu_start_tsc.wrapping_sub(boot_tsc);
    let delta = host_setup_cycles.wrapping_add(now_tsc);

    // Read host_tsc_khz from VcpuControlBlock extension_bytes[0..8]
    let tsc_khz = unsafe { core::ptr::read_volatile((CONTROL_PLANE_BASE + 36) as *const u64) };
    let delta_ns = cycles_to_ns(delta, tsc_khz);

    // Write result to BootInfo offset 16
    unsafe { core::ptr::write_volatile((BOOT_INFO_ADDR + 16) as *mut u64, delta); }

    // Read phase timing probes (new layout):
    //   offset 32: phase_entry_tsc  (guest TSC at _start entry, before BSS clear)
    //   offset 40: phase_bss_tsc    (guest TSC after BSS clear)
    //   offset 48: phase_pgalloc_tsc (guest TSC after page allocator init)
    //   offset 56: phase_sched_tsc  (guest TSC after scheduler+net init)
    let phase_entry = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 32) as *const u64) };
    let phase_bss = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 40) as *const u64) };
    let phase_pgalloc = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 48) as *const u64) };
    let phase_sched = unsafe { core::ptr::read_volatile((BOOT_INFO_ADDR + 56) as *const u64) };

    // Print core measurements
    hyperflux_fluxos::serial_println!("STARTUP_LATENCY_CYCLES={}", delta);
    hyperflux_fluxos::serial_println!("STARTUP_LATENCY_NS={}", delta_ns);
    hyperflux_fluxos::serial_println!("HOST_TSC_KHZ={}", tsc_khz);
    hyperflux_fluxos::serial_println!("BOOT_TSC={}", boot_tsc);
    hyperflux_fluxos::serial_println!("VCPU_START_TSC={}", vcpu_start_tsc);
    hyperflux_fluxos::serial_println!("END_TSC={}", now_tsc);
    hyperflux_fluxos::serial_println!("HOST_SETUP_CYCLES={}", host_setup_cycles);

    // Print phase breakdown (all guest TSC domain)
    hyperflux_fluxos::serial_println!("PHASE_ENTRY_TSC={}", phase_entry);
    hyperflux_fluxos::serial_println!("PHASE_BSS_TSC={}", phase_bss);
    hyperflux_fluxos::serial_println!("PHASE_PGALLOC_TSC={}", phase_pgalloc);
    hyperflux_fluxos::serial_println!("PHASE_SCHED_TSC={}", phase_sched);

    // Print phase deltas
    if phase_entry > 0 {
        hyperflux_fluxos::serial_println!("PHASE_KVM_ENTRY_CYCLES={}", phase_entry);
        hyperflux_fluxos::serial_println!("PHASE_BSS_CYCLES={}", phase_bss - phase_entry);
        hyperflux_fluxos::serial_println!("PHASE_PGALLOC_CYCLES={}", phase_pgalloc - phase_bss);
        hyperflux_fluxos::serial_println!("PHASE_SCHED_NET_CYCLES={}", phase_sched - phase_pgalloc);
        hyperflux_fluxos::serial_println!("PHASE_PROBE_CYCLES={}", now_tsc - phase_sched);
    }
}
