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
    // 1. Read boot_tsc (host domain) and vcpu_start_tsc (host domain) from BootInfo.
    //    boot_tsc       @ offset  8: host TSC at boot_internal() entry
    //    vcpu_start_tsc @ offset 24: host TSC just before barrier releases into KVM_RUN
    //
    //    The guest TSC starts at ~0 when KVM_RUN begins (KVM resets vCPU TSC to 0 by
    //    default), so we cannot subtract a host-domain boot_tsc from a guest-domain
    //    now_tsc directly.  Instead:
    //      total_cycles = (vcpu_start_tsc - boot_tsc) + now_tsc
    //    where (vcpu_start_tsc - boot_tsc) = host-side setup (ELF load, vCPU setup)
    //    and   now_tsc                     = guest cycles elapsed since KVM_RUN started
    let boot_tsc = unsafe {
        core::ptr::read_volatile((BOOT_INFO_ADDR + 8) as *const u64)
    };
    let vcpu_start_tsc = unsafe {
        core::ptr::read_volatile((BOOT_INFO_ADDR + 24) as *const u64)
    };

    // 2. Capture current guest TSC.
    let now_tsc = read_tsc();

    // host_setup_cycles = vcpu_start_tsc - boot_tsc  (both host-domain, always positive)
    // guest_boot_cycles = now_tsc                    (guest-domain, starts at ~0)
    let host_setup_cycles = vcpu_start_tsc.wrapping_sub(boot_tsc);
    let delta = host_setup_cycles.wrapping_add(now_tsc);

    // 3. Read host_tsc_khz from VcpuControlBlock extension_bytes[0..8]
    //    VcpuControlBlock for vcpu 0 is at CONTROL_PLANE_BASE, extension_bytes at offset 36
    let tsc_khz = unsafe {
        core::ptr::read_volatile((CONTROL_PLANE_BASE + 36) as *const u64)
    };
    let delta_ns = cycles_to_ns(delta, tsc_khz);

    // 4. Write result to BootInfo offset 16 for host to read
    unsafe {
        core::ptr::write_volatile((BOOT_INFO_ADDR + 16) as *mut u64, delta);
    }

    // 5. Print to serial for easy capture
    hyperflux_fluxos::serial_println!("STARTUP_LATENCY_CYCLES={}", delta);
    hyperflux_fluxos::serial_println!("STARTUP_LATENCY_NS={}", delta_ns);
    hyperflux_fluxos::serial_println!("HOST_TSC_KHZ={}", tsc_khz);
    hyperflux_fluxos::serial_println!("BOOT_TSC={}", boot_tsc);
    hyperflux_fluxos::serial_println!("VCPU_START_TSC={}", vcpu_start_tsc);
    hyperflux_fluxos::serial_println!("END_TSC={}", now_tsc);
    hyperflux_fluxos::serial_println!("HOST_SETUP_CYCLES={}", host_setup_cycles);
}
