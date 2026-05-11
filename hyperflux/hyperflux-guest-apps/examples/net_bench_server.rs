#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const DEFAULT_PORT: u16 = 34100;
const HEADER_LEN: usize = 24;
const CHUNK_MAX: usize = 16 * 1024;
const DEFAULT_SESSIONS: usize = 1;
const BULK_UPLOAD_ACK: u8 = 0xa6;
const BULK_DOWNLOAD_GO: u8 = 0x6a;
const THROUGHPUT_UPLOAD: u8 = 0x1;
const THROUGHPUT_DOWNLOAD: u8 = 0x2;
const THROUGHPUT_BOTH: u8 = THROUGHPUT_UPLOAD | THROUGHPUT_DOWNLOAD;

fn env_u16(key: &str, default: u16) -> u16 {
    runtime::env_var(key)
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    runtime::env_var(key)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn read_u32(buf: &[u8]) -> u32 {
    u32::from_le_bytes(buf.try_into().unwrap())
}

fn read_u64(buf: &[u8]) -> u64 {
    u64::from_le_bytes(buf.try_into().unwrap())
}

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("net_bench_server send");
        assert!(written > 0, "net_bench_server send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, mut data: &mut [u8]) -> bool {
    while !data.is_empty() {
        let read = stream.recv(data).expect("net_bench_server recv");
        if read == 0 {
            return false;
        }
        let (_, rest) = data.split_at_mut(read);
        data = rest;
    }
    true
}

fn pattern_byte(offset: usize, seed: u8) -> u8 {
    seed ^ (offset as u8).wrapping_mul(37) ^ ((offset >> 8) as u8).wrapping_mul(13)
}

fn fill_pattern(buf: &mut [u8], offset: usize, seed: u8) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(offset + idx, seed);
    }
}

fn decode_throughput_flags(raw: u8) -> u8 {
    match raw & THROUGHPUT_BOTH {
        0 => THROUGHPUT_BOTH,
        flags => flags,
    }
}

fn recv_pattern(stream: &TcpStream, total: usize, chunk_size: usize, seed: u8) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK_MAX];
    let mut expected = [0u8; CHUNK_MAX];
    while offset < total {
        let len = core::cmp::min(chunk_size, total - offset);
        assert!(
            recv_exact(stream, &mut buf[..len]),
            "client closed during bulk upload"
        );
        fill_pattern(&mut expected[..len], offset, seed);
        assert_eq!(&buf[..len], &expected[..len]);
        offset += len;
    }
}

fn send_pattern(stream: &TcpStream, total: usize, chunk_size: usize, seed: u8) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK_MAX];
    while offset < total {
        let len = core::cmp::min(chunk_size, total - offset);
        fill_pattern(&mut buf[..len], offset, seed);
        send_all(stream, &buf[..len]);
        offset += len;
    }
}

fn serve_rtt(stream: &TcpStream, header: &[u8; HEADER_LEN]) {
    let payload_len = read_u32(&header[4..8]) as usize;
    let iterations = read_u32(&header[8..12]) as usize;
    assert!(
        payload_len <= CHUNK_MAX,
        "RTT payload exceeds server buffer"
    );

    let mut buf = [0u8; CHUNK_MAX];
    for _ in 0..iterations {
        assert!(
            recv_exact(stream, &mut buf[..payload_len]),
            "client closed during RTT phase"
        );
        send_all(stream, &buf[..payload_len]);
    }
}

fn serve_bulk(stream: &TcpStream, header: &[u8; HEADER_LEN]) {
    let total = read_u64(&header[4..12]) as usize;
    let chunk_size = read_u32(&header[12..16]) as usize;
    let client_seed = header[16];
    let server_seed = header[17];
    let directions = decode_throughput_flags(header[18]);
    assert!(chunk_size > 0 && chunk_size <= CHUNK_MAX);

    if directions & THROUGHPUT_UPLOAD != 0 {
        recv_pattern(stream, total, chunk_size, client_seed);
        send_all(stream, &[BULK_UPLOAD_ACK]);
    }
    if directions & THROUGHPUT_DOWNLOAD != 0 {
        let mut go = [0u8; 1];
        assert!(
            recv_exact(stream, &mut go),
            "client closed before download go"
        );
        assert_eq!(go[0], BULK_DOWNLOAD_GO);
        send_pattern(stream, total, chunk_size, server_seed);
    }
}

fn serve_connection(stream: &TcpStream) {
    loop {
        let mut header = [0u8; HEADER_LEN];
        if !recv_exact(stream, &mut header) {
            return;
        }
        match &header[..4] {
            b"RTT1" => serve_rtt(stream, &header),
            b"BLK1" => serve_bulk(stream, &header),
            b"DON1" => return,
            _ => panic!("net_bench_server: unknown command"),
        }
    }
}

fn main() {
    let port = env_u16("HF_NET_BENCH_PORT", DEFAULT_PORT);
    let sessions = env_usize("HF_NET_BENCH_SESSIONS", DEFAULT_SESSIONS);
    serial_println!("net_bench_server: starting");
    let listener = TcpListener::bind(port, sessions as u32).expect("net_bench_server bind");
    serial_println!("net_bench_server: listening");

    if sessions == 1 {
        let stream = listener.accept().expect("net_bench_server accept");
        serve_connection(&stream);
        stream.close();
        serial_println!("net_bench_server: session 0 done");
        listener.close();
        serial_println!("net_bench_server: success");
        return;
    }

    let mut handles = Vec::new();
    for session in 0..sessions {
        let stream = listener.accept().expect("net_bench_server accept");
        let handle = spawn_closure(Box::new(move || {
            serve_connection(&stream);
            stream.close();
            serial_println!("net_bench_server: session {} done", session);
        }))
        .expect("net_bench_server spawn worker");
        handles.push(handle);
    }

    listener.close();
    for handle in handles {
        handle.join();
    }
    serial_println!("net_bench_server: success");
}
