#![no_std]
#![no_main]

use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34005;
const CHUNK: usize = 512;

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("packet_teardown_server send");
        assert!(written > 0, "packet_teardown_server send made no progress");
        data = &data[written..];
    }
}

fn main() {
    serial_println!("packet_teardown_server: starting");
    let listener = TcpListener::bind(PORT, 1).expect("packet_teardown_server bind");
    serial_println!("packet_teardown_server: listening");

    let stream = listener.accept().expect("packet_teardown_server accept");
    serial_println!("packet_teardown_server: connected");

    let mut buf = [0u8; CHUNK];
    loop {
        let len = stream.recv(&mut buf).expect("packet_teardown_server recv");
        assert!(len > 0, "packet_teardown_server peer closed");
        send_all(&stream, &buf[..len]);
    }
}
