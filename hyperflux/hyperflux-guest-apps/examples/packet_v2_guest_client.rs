#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, thread};

hyperflux_fluxos::entry!(main);

const LISTENER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 2), 34003);
const BULK_LEN: usize = 32 * 1024;
const CHUNK: usize = 512;
const VM_TO_LISTENER_SEED: u8 = 0x52;
const LISTENER_TO_VM_SEED: u8 = 0xd2;

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("packet_v2_guest_client send");
        assert!(written > 0, "packet_v2_guest_client send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, expected: &[u8]) {
    let mut buf = [0u8; 16];
    let mut offset = 0;
    while offset < expected.len() {
        let n = stream
            .recv(&mut buf[offset..expected.len()])
            .expect("packet_v2_guest_client recv");
        assert!(n > 0, "listener closed before full reply");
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
                .expect("packet_v2_guest_client bulk recv");
            assert!(n > 0, "listener closed during bulk reply");
            got += n;
        }
        fill_pattern(&mut expected[..len], offset, seed);
        assert_eq!(&buf[..len], &expected[..len]);
        offset += len;
    }
}

fn connect_with_retries() -> TcpStream {
    for _ in 0..200 {
        match TcpStream::connect(LISTENER_ADDR) {
            Ok(stream) => return stream,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("packet_v2_guest_client: connect failed");
}

fn main() {
    serial_println!("packet_v2_guest_client: starting");
    let stream = connect_with_retries();
    send_all(&stream, b"VMHELLO");
    recv_exact(&stream, b"VMWORLD");
    send_pattern(&stream, BULK_LEN, VM_TO_LISTENER_SEED);
    recv_pattern(&stream, BULK_LEN, LISTENER_TO_VM_SEED);
    stream.close();
    serial_println!("packet_v2_guest_client: success");
}
