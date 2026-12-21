#![no_std]
extern crate alloc;
pub use hyperflux_fluxos::fluxos::experimental::{
    current_vcpu_id as vcpu, read_tsc_serialized as tsc,
};
use hyperflux_fluxos::{fluxos::runtime, net::TcpStream};
pub use resource_efficiency_exchange::*;
pub fn env(name: &str, default: u64) -> u64 {
    runtime::env_var(name)
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}
pub fn send(s: &TcpStream, words: &[u64]) {
    let mut bytes = alloc::vec::Vec::with_capacity(words.len() * 8);
    for w in words {
        bytes.extend_from_slice(&w.to_le_bytes());
    }
    let mut n = 0;
    while n < bytes.len() {
        let k = s.send(&bytes[n..]).expect("send");
        assert!(k > 0);
        n += k;
    }
}
pub fn recv<const N: usize>(s: &TcpStream) -> [u64; N] {
    let mut bytes = alloc::vec![0u8; N*8];
    let mut n = 0;
    while n < bytes.len() {
        let k = s.recv(&mut bytes[n..]).expect("recv");
        assert!(k > 0, "EOF");
        n += k;
    }
    core::array::from_fn(|i| u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().unwrap()))
}
/// Post-measurement serial export, four bytes per KVM I/O exit.
/// The existing host serial handler appends the entire IoOut data vector.
pub fn export(args: core::fmt::Arguments<'_>) {
    let line = alloc::fmt::format(args);
    for chunk in line.as_bytes().chunks(4) {
        if chunk.len() == 4 {
            let word = u32::from_le_bytes(chunk.try_into().unwrap());
            unsafe {
                core::arch::asm!("out dx, eax",in("dx")0x3f8u16,in("eax")word,options(nostack,preserves_flags));
            }
        } else {
            for byte in chunk {
                hyperflux_fluxos::serial::serial_write_byte(*byte);
            }
        }
    }
}

pub fn export_packed(bytes: &[u8]) {
    for line in data_lines(bytes) {
        export(format_args!("{}", line));
    }
}

/// Diagnostic marker: prevent guest migration between the TSC and vCPU reads.
#[cfg(feature = "guarded-markers")]
pub fn marker() -> (u64, usize) {
    use hyperflux_fluxos::fluxos::experimental::runtime::{preempt_disable, preempt_enable};
    preempt_disable();
    let pair = (tsc(), vcpu());
    preempt_enable();
    pair
}
