#![no_std]
#![no_main]

//! Sends requests to `packet_compute_server` and then connects to its other port.

use core::time::Duration;

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::time::{Instant, sleep};

hyperflux_fluxos::entry!(main);

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 44);
const REQUEST_PORT: u16 = 34016;
const UNATTENDED_PORT: u16 = 34017;
const REQUESTS: u32 = 200;

fn main() {
    let stream = TcpStream::connect(SocketAddrV4::new(SERVER_IP, REQUEST_PORT))
        .expect("packet_compute_client connect");
    let mut buf = [0u8; 1];
    let mut longest = Duration::ZERO;
    let start = Instant::now();
    for _ in 0..REQUESTS {
        let request = Instant::now();
        assert_eq!(stream.send(&[0x42]), Ok(1));
        assert_eq!(stream.recv(&mut buf), Ok(1));
        longest = longest.max(request.elapsed());
    }
    serial_println!(
        "packet_compute_client: an answer took {:?} on average and {:?} at most",
        start.elapsed() / REQUESTS,
        longest
    );
    drop(stream);

    // Now the thread that answered ends, and the server only computes.
    sleep(Duration::from_millis(100));
    TcpStream::connect(SocketAddrV4::new(SERVER_IP, UNATTENDED_PORT))
        .expect("packet_compute_client connect");
    serial_println!("packet_compute_client: connected");
}
