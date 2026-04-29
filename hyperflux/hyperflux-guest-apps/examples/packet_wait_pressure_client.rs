#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 20), 34007);

fn main() {
    serial_println!("packet_wait_pressure_client: starting");
    let stream = TcpStream::connect(SERVER_ADDR).expect("packet_wait_pressure_client connect");
    let written = stream
        .send(&[0x42])
        .expect("packet_wait_pressure_client send");
    assert_eq!(written, 1);

    let mut buf = [0u8; 1];
    let n = stream
        .recv(&mut buf)
        .expect("packet_wait_pressure_client recv");
    assert_eq!(n, 1);
    assert_eq!(buf[0], 0x24);
    stream.close();
    serial_println!("packet_wait_pressure_client: success");
}
