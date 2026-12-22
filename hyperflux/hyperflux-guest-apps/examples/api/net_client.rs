//! Talks to `api_net_listener` over Packet networking; see there.

#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream, tcp_connect};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const SERVER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 24);
const PORT: u16 = 34008;

fn recv_reply(stream: &TcpStream) -> [u8; 4] {
    let mut reply = [0u8; 4];
    let mut received = 0;
    while received < reply.len() {
        let n = stream
            .recv(&mut reply[received..])
            .expect("recv should succeed");
        assert!(n > 0, "server closed before its full reply");
        received += n;
    }
    reply
}

fn assert_no_data(stream: &TcpStream) {
    assert!(
        stream
            .try_recv(&mut [0u8; 4])
            .expect("try_recv should not fail")
            .is_none(),
        "try_recv should find no data before the server replies"
    );
}

fn main() {
    let addr = SocketAddrV4::new(SERVER, PORT);
    assert_eq!(addr.ip().octets(), [10, 77, 0, 24]);
    assert_eq!(addr.port(), PORT);
    assert_eq!(SERVER.into_u32(), 0x0a4d_0018);

    let a = tcp_connect(addr).expect("tcp_connect should succeed");
    let b = TcpStream::connect_raw(SERVER.into_u32(), PORT).expect("connect_raw should succeed");
    assert_ne!(a.conn_id(), b.conn_id());
    assert_no_data(&a);

    assert_eq!(a.try_send(b"A1").expect("try_send should succeed"), Some(2));
    assert_eq!(b.send(b"B1").expect("send should succeed"), 2);

    // The server answers B first, and A only after a second request on B.
    assert_eq!(&recv_reply(&b), b"B-OK");
    assert_no_data(&a);
    assert_eq!(b.send(b"B2").expect("send should succeed"), 2);
    assert_eq!(&recv_reply(&a), b"A-OK");
    assert_no_data(&b);
    assert_eq!(a.send(b"A2").expect("send should succeed"), 2);

    b.close();
    a.close();
    serial_println!("api_net_client: success");
}
