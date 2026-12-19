//! What the resource-efficiency peers and HP agree on: the computation, the
//! reply size and the record encoding that `codec.py` reads. Shared by the
//! FluxOS guests (`guest/`) and the native two-host peer (`peer-host/`).
#![no_std]
extern crate alloc;
use alloc::{string::String, vec::Vec};

/// Words in HP's reply.
pub const WORDS: usize = 64;
/// The controlled configuration word a peer returns to HP.
pub const NONCE: u64 = 42;

/// Fixed integer recurrence, independently checked by the driver before warmup.
/// Every iteration feeds the next, and the final output crosses TCP.
#[inline(never)]
pub fn work(mut x: u64, rounds: u64) -> u64 {
    for _ in 0..rounds {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x = x.wrapping_mul(0x9e3779b97f4a7c15);
    }
    core::hint::black_box(x)
}

pub fn seed(i: usize) -> u64 {
    0x123456789abcdefu64.wrapping_add(i as u64)
}

/// The eight worker results a correct reply carries.
pub fn expected(rounds: u64) -> [u64; 8] {
    core::array::from_fn(|i| work(seed(i) ^ NONCE, rounds))
}

/// Columns of one record; untraced records keep only the phase stamps and the
/// worker results of the reply.
pub fn columns(trace: bool) -> usize {
    if trace { 4 + WORDS } else { 20 }
}

/// One record: the peer's start, end, delay start and delay end, then the reply.
pub fn row(stamps: [u64; 4], reply: &[u64; WORDS], trace: bool) -> Vec<u64> {
    let mut row = stamps.to_vec();
    if trace {
        row.extend_from_slice(reply);
    } else {
        row.extend_from_slice(&reply[..8]);
        row.extend((0..8).map(|i| reply[12 + i * 5]));
    }
    row
}

/// Append a row as per-column deltas, zigzag and LEB128.
pub fn pack_row(words: &[u64], previous: &mut [u64], bytes: &mut Vec<u8>) {
    for (x, prev) in words.iter().zip(previous.iter_mut()) {
        let delta = x.wrapping_sub(*prev) as i64;
        *prev = *x;
        let mut n = ((delta as u64) << 1) ^ ((delta >> 63) as u64);
        while n >= 128 {
            bytes.push(n as u8 | 128);
            n >>= 7;
        }
        bytes.push(n as u8);
    }
}

/// Packed bytes as newline-terminated base64 `DATA` lines.
pub fn data_lines(bytes: &[u8]) -> impl Iterator<Item = String> + '_ {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    bytes.chunks(768).map(|chunk| {
        let mut text = String::with_capacity(1030);
        text.push_str("DATA,");
        for c in chunk.chunks(3) {
            let byte = |i: usize| u32::from(c.get(i).copied().unwrap_or(0));
            let n = (byte(0) << 16) | (byte(1) << 8) | byte(2);
            for i in 0..4 {
                text.push(if i <= c.len() {
                    TABLE[((n >> (18 - 6 * i)) & 63) as usize] as char
                } else {
                    '='
                });
            }
        }
        text.push('\n');
        text
    })
}
