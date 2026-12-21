// Reuse the authoritative timestamp reader, without linking a second VMM.
#[path = "../../../../hyperflux/hyperflux-vmm/src/host_tsc.rs"]
#[allow(dead_code)]
mod host_tsc;
fn raw() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut t) },
        0
    );
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
fn main() {
    let a = raw();
    let t = host_tsc::host_tsc_now_fence();
    let b = raw();
    println!("{{\"raw_before_ns\":{a},\"tsc\":{t},\"raw_after_ns\":{b}}}");
}
