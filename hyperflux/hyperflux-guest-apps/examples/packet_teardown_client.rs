#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, thread};

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 8), 34005);
const CHUNK: usize = 512;

fn pattern_byte(iteration: usize, offset: usize) -> u8 {
    (iteration as u8)
        .wrapping_mul(31)
        .wrapping_add(offset as u8)
        ^ ((offset >> 3) as u8).wrapping_mul(17)
}

fn fill_pattern(buf: &mut [u8], iteration: usize) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(iteration, idx);
    }
}

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("packet_teardown_client send");
        assert!(written > 0, "packet_teardown_client send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, expected: &[u8]) {
    let mut buf = [0u8; CHUNK];
    let mut offset = 0;
    while offset < expected.len() {
        let len = stream
            .recv(&mut buf[offset..expected.len()])
            .expect("packet_teardown_client recv");
        assert!(len > 0, "packet_teardown_client server closed");
        offset += len;
    }
    assert_eq!(&buf[..expected.len()], expected);
}

fn connect_with_retries() -> TcpStream {
    for _ in 0..400 {
        match TcpStream::connect(SERVER_ADDR) {
            Ok(stream) => return stream,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("packet_teardown_client: connect failed");
}

fn main() {
    serial_println!("packet_teardown_client: starting");
    let stream = connect_with_retries();
    serial_println!("packet_teardown_client: connected");

    let mut iteration = 0;
    let mut buf = [0u8; CHUNK];
    loop {
        fill_pattern(&mut buf, iteration);
        send_all(&stream, &buf);
        recv_exact(&stream, &buf);
        iteration = iteration.wrapping_add(1);
        thread::yield_now();
    }
}
