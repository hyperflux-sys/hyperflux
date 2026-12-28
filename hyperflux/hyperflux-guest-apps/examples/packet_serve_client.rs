#![no_std]
#![no_main]

//! Checks that `TcpListener::serve` goes on after it had to refuse connections.

extern crate alloc;

use alloc::vec::Vec;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::time::{Duration, sleep};

hyperflux_fluxos::entry!(main);

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 28);
const LIMITED_PORT: u16 = 34008;
const UNLIMITED_PORT: u16 = 34009;
const MAX_OPEN: usize = 4;

fn main() {
    // The limit is on open connections, not on all of them together.
    for _ in 0..5 * MAX_OPEN {
        connect_served(LIMITED_PORT);
    }
    serial_println!("packet_serve_client: one after the other done");

    let open: Vec<TcpStream> = (0..MAX_OPEN)
        .map(|_| connect_served(LIMITED_PORT))
        .collect();
    assert!(connect(LIMITED_PORT).is_none(), "served over the limit");
    assert!(open.iter().all(echoes), "refusing one closed another");
    drop(open);
    connect_served(LIMITED_PORT);
    serial_println!("packet_serve_client: limit done");

    let mut open = Vec::new();
    while let Some(stream) = connect(UNLIMITED_PORT) {
        open.push(stream);
        assert!(open.len() < 1000, "the server never ran out of stacks");
    }
    serial_println!(
        "packet_serve_client: {} open without memory for more",
        open.len()
    );
    assert!(
        open.iter().all(echoes),
        "running out of stacks closed another"
    );
    drop(open);
    connect_served(UNLIMITED_PORT);
    serial_println!("packet_serve_client: success");
}

/// A connection that the server answers on, or `None` if it closed it.
fn connect(port: u16) -> Option<TcpStream> {
    let stream = TcpStream::connect(SocketAddrV4::new(SERVER_IP, port))
        .expect("packet_serve_client connect");
    echoes(&stream).then_some(stream)
}

/// The server can take a moment to notice that an earlier connection is closed.
fn connect_served(port: u16) -> TcpStream {
    for _ in 0..1000 {
        if let Some(stream) = connect(port) {
            return stream;
        }
        sleep(Duration::from_millis(1));
    }
    panic!(
        "packet_serve_client: the server on port {} serves nobody",
        port
    );
}

fn echoes(stream: &TcpStream) -> bool {
    let mut buf = [0u8; 1];
    stream.send(&[0x42]) == Ok(1) && stream.recv(&mut buf) == Ok(1) && buf[0] == 0x42
}
