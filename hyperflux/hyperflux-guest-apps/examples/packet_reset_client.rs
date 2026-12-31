#![no_std]
#![no_main]

//! Connects to `packet_reset_server` and never reads what it sends.

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::time::{Duration, sleep};

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 32), 34010);

fn main() {
    let _stream = TcpStream::connect(SERVER_ADDR).expect("packet_reset_client connect");
    serial_println!("packet_reset_client: connected");
    loop {
        sleep(Duration::from_millis(1000));
    }
}
