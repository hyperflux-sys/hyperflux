#![no_std]
extern crate alloc;
use hyperflux_fluxos::{fluxos::runtime, net::TcpStream};
pub use hyperflux_fluxos::fluxos::experimental::{read_tsc_serialized as tsc, current_vcpu_id as vcpu};
pub const WORDS: usize = 64;
pub fn env(name: &str, default: u64) -> u64 {
    runtime::env_var(name).and_then(|s| s.parse().ok()).unwrap_or(default)
}
pub fn send(s: &TcpStream, words: &[u64]) {
    let mut bytes = alloc::vec::Vec::with_capacity(words.len()*8);
    for w in words { bytes.extend_from_slice(&w.to_le_bytes()); }
    let mut n=0;
    while n<bytes.len() { let k=s.send(&bytes[n..]).expect("send"); assert!(k>0); n+=k; }
}
pub fn recv<const N: usize>(s: &TcpStream) -> [u64;N] {
    let mut bytes=alloc::vec![0u8; N*8];
    let mut n=0;
    while n<bytes.len() { let k=s.recv(&mut bytes[n..]).expect("recv"); assert!(k>0,"EOF"); n+=k; }
    core::array::from_fn(|i| u64::from_le_bytes(bytes[i*8..i*8+8].try_into().unwrap()))
}
/// Fixed integer recurrence, independently checked by the driver before warmup.
/// Every iteration feeds the next, and the final output crosses TCP.
#[inline(never)]
pub fn work(mut x:u64, rounds:u64) -> u64 {
    for _ in 0..rounds {
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        x = x.wrapping_mul(0x9e3779b97f4a7c15);
    }
    core::hint::black_box(x)
}
pub fn seed(i:usize) -> u64 { 0x123456789abcdefu64.wrapping_add(i as u64) }

/// Post-measurement serial export, four bytes per KVM I/O exit.
/// The existing host serial handler appends the entire IoOut data vector.
pub fn export(args: core::fmt::Arguments<'_>) {
    let line=alloc::fmt::format(args);
    for chunk in line.as_bytes().chunks(4) {
        if chunk.len()==4 {
            let word=u32::from_le_bytes(chunk.try_into().unwrap());
            unsafe { core::arch::asm!("out dx, eax",in("dx")0x3f8u16,in("eax")word,options(nostack,preserves_flags)); }
        } else {
            for byte in chunk { hyperflux_fluxos::serial::serial_write_byte(*byte); }
        }
    }
}

pub fn pack_row(words:&[u64], previous:&mut [u64], bytes:&mut alloc::vec::Vec<u8>) {
    for (x,prev) in words.iter().zip(previous.iter_mut()) {
        let delta=x.wrapping_sub(*prev) as i64; *prev=*x;
        let mut n=((delta as u64)<<1)^((delta>>63) as u64);
        while n>=128 { bytes.push(n as u8|128);n>>=7; }
        bytes.push(n as u8);
    }
}
pub fn export_packed(bytes:&[u8]) {
    const TABLE:&[u8;64]=b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for chunk in bytes.chunks(768) {
        let mut text=alloc::string::String::with_capacity(1024);
        for c in chunk.chunks(3) {
            let n=((c[0] as u32)<<16)|((c.get(1).copied().unwrap_or(0) as u32)<<8)|(c.get(2).copied().unwrap_or(0) as u32);
            text.push(TABLE[(n>>18) as usize] as char);text.push(TABLE[((n>>12)&63) as usize] as char);
            text.push(if c.len()>1 { TABLE[((n>>6)&63) as usize] as char } else { '=' });
            text.push(if c.len()>2 { TABLE[(n&63) as usize] as char } else { '=' });
        }
        export(format_args!("DATA,{}\n",text));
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
