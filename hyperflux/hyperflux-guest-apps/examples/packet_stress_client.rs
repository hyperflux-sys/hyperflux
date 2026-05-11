#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure, thread};

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 6), 34004);
const CONNECTIONS: usize = 4;
const BULK_LEN: usize = 256 * 1024;
const CHUNK: usize = 1024;
const CLIENT_BASE_SEED: u8 = 0x63;
const SERVER_BASE_SEED: u8 = 0xd7;

fn client_seed(round: usize) -> u8 {
    CLIENT_BASE_SEED.wrapping_add((round as u8).wrapping_mul(17))
}

fn server_seed(round: usize) -> u8 {
    SERVER_BASE_SEED.wrapping_add((round as u8).wrapping_mul(19))
}

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("packet_stress_client send");
        assert!(written > 0, "packet_stress_client send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, expected: &[u8]) {
    let mut buf = [0u8; 8];
    let mut offset = 0;
    while offset < expected.len() {
        let n = stream
            .recv(&mut buf[offset..expected.len()])
            .expect("packet_stress_client recv");
        assert!(n > 0, "server closed before full reply");
        offset += n;
    }
    assert_eq!(&buf[..expected.len()], expected);
}

fn pattern_byte(offset: usize, seed: u8) -> u8 {
    seed ^ (offset as u8).wrapping_mul(37) ^ ((offset >> 8) as u8).wrapping_mul(13)
}

fn fill_pattern(buf: &mut [u8], offset: usize, seed: u8) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(offset + idx, seed);
    }
}

fn send_pattern(stream: &TcpStream, total: usize, seed: u8) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK];
    while offset < total {
        let len = core::cmp::min(CHUNK, total - offset);
        fill_pattern(&mut buf[..len], offset, seed);
        send_all(stream, &buf[..len]);
        offset += len;
    }
}

fn recv_pattern(stream: &TcpStream, total: usize, seed: u8) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK];
    let mut expected = [0u8; CHUNK];
    while offset < total {
        let len = core::cmp::min(CHUNK, total - offset);
        let mut got = 0;
        while got < len {
            let n = stream
                .recv(&mut buf[got..len])
                .expect("packet_stress_client bulk recv");
            assert!(n > 0, "server closed during bulk reply");
            got += n;
        }
        fill_pattern(&mut expected[..len], offset, seed);
        assert_eq!(&buf[..len], &expected[..len]);
        offset += len;
    }
}

fn connect_with_retries() -> TcpStream {
    for _ in 0..400 {
        match TcpStream::connect(SERVER_ADDR) {
            Ok(stream) => return stream,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("packet_stress_client: connect failed");
}

fn run_round(round: usize) {
    let stream = connect_with_retries();
    let request = [b'S', round as u8];
    let reply = [b'A', round as u8];
    send_all(&stream, &request);
    recv_exact(&stream, &reply);
    send_pattern(&stream, BULK_LEN, client_seed(round));
    recv_pattern(&stream, BULK_LEN, server_seed(round));
    stream.close();
    serial_println!("packet_stress_client: round {} done", round);
}

fn main() {
    serial_println!("packet_stress_client: starting");
    let mut handles = Vec::new();
    for round in 0..CONNECTIONS {
        let handle = spawn_closure(Box::new(move || run_round(round)))
            .expect("packet_stress_client spawn worker");
        handles.push(handle);
    }
    for handle in handles {
        handle.join();
    }
    serial_println!("packet_stress_client: success");
}
