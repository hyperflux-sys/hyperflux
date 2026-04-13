#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream, tcp_connect};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const WRAPPER_PORTS: [u16; 4] = [32011, 32021, 32031, 32041];
const RAW_PORTS: [u16; 4] = [32012, 32022, 32032, 32042];

fn main() {
    let ip = Ipv4Addr::new(127, 0, 0, 1);
    assert_eq!(ip.octets(), [127, 0, 0, 1]);
    assert_eq!(ip.into_u32(), 0x7F00_0001);

    let addr = SocketAddrV4::new(ip, WRAPPER_PORTS[0]);
    assert_eq!(addr.ip().octets(), [127, 0, 0, 1]);
    assert_eq!(addr.port(), WRAPPER_PORTS[0]);

    let mut buf = [0u8; 32];

    let mut wrapper = None;
    for port in WRAPPER_PORTS {
        match tcp_connect(SocketAddrV4::new(ip, port)) {
            Ok(stream) => {
                wrapper = Some(stream);
                break;
            }
            Err(_) => {}
        }
    }
    let wrapper = wrapper.expect("tcp_connect should succeed");
    assert!(wrapper.conn_id() > 0);
    assert!(
        wrapper
            .try_recv(&mut buf)
            .expect("try_recv should not fail")
            .is_none(),
        "try_recv should report no data before the host responds"
    );
    assert_eq!(
        wrapper.try_send(b"PING").expect("try_send should succeed"),
        Some(4)
    );
    let received = wrapper.recv(&mut buf).expect("recv should succeed");
    assert_eq!(&buf[..received], b"PONG");
    wrapper.close();

    let mut raw = None;
    for port in RAW_PORTS {
        match TcpStream::connect_raw(0x7F00_0001, port) {
            Ok(stream) => {
                raw = Some(stream);
                break;
            }
            Err(_) => {}
        }
    }
    let raw = raw.expect("connect_raw should succeed");
    assert!(raw.conn_id() > 0);
    assert_eq!(raw.send(b"RAW").expect("send should succeed"), 3);
    let received = raw.recv(&mut buf).expect("raw recv should succeed");
    assert_eq!(&buf[..received], b"ACK");
    raw.close();

    serial_println!("api_net_client: success");
}
