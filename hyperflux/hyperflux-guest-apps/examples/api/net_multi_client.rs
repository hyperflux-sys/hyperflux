#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const STREAM_A_PORTS: [u16; 4] = [32051, 32061, 32071, 32081];
const STREAM_B_PORTS: [u16; 4] = [32052, 32062, 32072, 32082];

fn connect_first(ports: &[u16]) -> TcpStream {
    for &port in ports {
        if let Ok(stream) =
            TcpStream::connect(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port))
        {
            return stream;
        }
    }
    panic!("failed to connect to any candidate port");
}

fn main() {
    let mut stream_a = connect_first(&STREAM_A_PORTS);
    let mut stream_b = connect_first(&STREAM_B_PORTS);

    let mut buf = [0u8; 32];

    assert_eq!(stream_a.send(b"A1").expect("send A1"), 2);
    assert_eq!(stream_b.send(b"B1").expect("send B1"), 2);

    let received_b = stream_b.recv(&mut buf).expect("recv B");
    assert_eq!(&buf[..received_b], b"B-OK");

    let received_a = stream_a.recv(&mut buf).expect("recv A");
    assert_eq!(&buf[..received_a], b"A-OK");

    stream_b.close();
    stream_a.close();

    serial_println!("api_net_multi_client: success");
}
