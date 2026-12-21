#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::{cpuid_has_rdtscp, read_tsc_serialized};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

static mut SAMPLES: [u64; 100] = [0; 100];

fn main() {
    if !cpuid_has_rdtscp() {
        serial_println!("RDTSC_EXITING_DETECTED no_rdtscp");
        return;
    }

    for i in 0..100 {
        let a = read_tsc_serialized();
        core::hint::spin_loop();
        core::hint::spin_loop();
        core::hint::spin_loop();
        core::hint::spin_loop();
        let b = read_tsc_serialized();
        unsafe {
            SAMPLES[i] = b.wrapping_sub(a);
        }
    }

    let mut i = 1;
    while i < 100 {
        let key = unsafe { SAMPLES[i] };
        let mut j = i;
        while j > 0 && unsafe { SAMPLES[j - 1] } > key {
            unsafe {
                SAMPLES[j] = SAMPLES[j - 1];
            }
            j -= 1;
        }
        unsafe {
            SAMPLES[j] = key;
        }
        i += 1;
    }

    let median = unsafe { SAMPLES[50] };
    serial_println!("RDTSC_DELTA_CYCLES={}", median);

    if median > 2000 {
        serial_println!("RDTSC_EXITING_DETECTED");
        return;
    }

    serial_println!("RDTSC_PASSTHROUGH_OK");
}
