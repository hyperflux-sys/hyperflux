//! One application thread, with token-correlated progress and no timed I/O.
#![no_std]
#![no_main]

use hyperflux_common::transfer_probe::{
    NON_YIELDING, TRANSFER_PROBE_ADDR, TransferProbe, YIELDING,
};
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::{serial_println, yield_now};

hyperflux_fluxos::entry!(main);

fn main() {
    let mode = runtime::env_var("HF_TRANSFER_WORKLOAD").expect("transfer workload is required");
    let workload = match mode {
        "yielding" => YIELDING,
        "non-yielding" => NON_YIELDING,
        _ => panic!("invalid transfer workload"),
    };
    // SAFETY: dedicated aligned shared page reserved by the benchmark ABI.
    let probe = unsafe { &*(TRANSFER_PROBE_ADDR as *const TransferProbe) };
    probe.initialize(workload);
    serial_println!("core_transfer_probe: {} ready", mode);
    loop {
        probe.publish_progress();
        if workload == YIELDING {
            yield_now();
        } else {
            core::hint::spin_loop();
        }
    }
}
