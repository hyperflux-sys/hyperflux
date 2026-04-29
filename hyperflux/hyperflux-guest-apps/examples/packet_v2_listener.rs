#![no_std]
#![no_main]

use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const HOST_PORT: u16 = 34002;
const VM_PORT: u16 = 34003;
const BULK_LEN: usize = 32 * 1024;
const CHUNK: usize = 512;
const HOST_TO_LISTENER_SEED: u8 = 0x41;
const LISTENER_TO_HOST_SEED: u8 = 0xc1;
const VM_TO_LISTENER_SEED: u8 = 0x52;
const LISTENER_TO_VM_SEED: u8 = 0xd2;

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("packet_v2_listener send");
        assert!(written > 0, "packet_v2_listener send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, expected: &[u8]) {
    let mut buf = [0u8; 16];
    let mut offset = 0;
    while offset < expected.len() {
        let n = stream
            .recv(&mut buf[offset..expected.len()])
            .expect("packet_v2_listener recv");
        assert!(n > 0, "peer closed before full request");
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
                .expect("packet_v2_listener bulk recv");
            assert!(n > 0, "peer closed during bulk request");
            got += n;
        }
        fill_pattern(&mut expected[..len], offset, seed);
        assert_eq!(&buf[..len], &expected[..len]);
        offset += len;
    }
}

fn serve_one(
    port: u16,
    expected: &[u8],
    reply: &[u8],
    label: &str,
    request_seed: u8,
    reply_seed: u8,
) {
    let listener = TcpListener::bind(port, 1).expect("packet_v2_listener bind");
    serial_println!("packet_v2_listener: listening {} port={}", label, port);
    let stream = listener.accept().expect("packet_v2_listener accept");
    recv_exact(&stream, expected);
    send_all(&stream, reply);
    recv_pattern(&stream, BULK_LEN, request_seed);
    send_pattern(&stream, BULK_LEN, reply_seed);
    stream.close();
    listener.close();
    serial_println!("packet_v2_listener: {} exchange done", label);
}

fn main() {
    serve_one(
        HOST_PORT,
        b"HELLO",
        b"WORLD",
        "host",
        HOST_TO_LISTENER_SEED,
        LISTENER_TO_HOST_SEED,
    );
    serve_one(
        VM_PORT,
        b"VMHELLO",
        b"VMWORLD",
        "vm",
        VM_TO_LISTENER_SEED,
        LISTENER_TO_VM_SEED,
    );
    serial_println!("packet_v2_listener: success");
}
