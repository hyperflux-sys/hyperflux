//! Serves `api_net_client` over Packet networking.
//!
//! Together the two guests cover the TCP calls that the other Packet guests do
//! not use: the `try_*` variants, `tcp_connect`, `tcp_listen`, `connect_raw`
//! and two open connections that are answered in the opposite order.

#![no_std]
#![no_main]

use hyperflux_fluxos::net::{TcpListener, TcpStream, tcp_listen};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34008;

fn recv_request(stream: &TcpStream) -> [u8; 2] {
    let mut request = [0u8; 2];
    let mut received = 0;
    while received < request.len() {
        let n = stream
            .recv(&mut request[received..])
            .expect("recv should succeed");
        assert!(n > 0, "client closed before its full request");
        received += n;
    }
    request
}

fn main() {
    // Closing a listener frees its port.
    TcpListener::bind(PORT, 1)
        .expect("bind should succeed")
        .close();
    let listener = tcp_listen(PORT, 2).expect("tcp_listen should succeed");
    assert!(
        listener
            .try_accept()
            .expect("try_accept should not fail")
            .is_none(),
        "try_accept should find no connection before the client starts"
    );
    serial_println!("api_net_listener: listening");

    let mut a = listener.accept().expect("accept should succeed");
    let mut b = listener.accept().expect("accept should succeed");
    assert_ne!(a.conn_id(), b.conn_id());
    match (&recv_request(&a), &recv_request(&b)) {
        (b"A1", b"B1") => {}
        (b"B1", b"A1") => core::mem::swap(&mut a, &mut b),
        other => panic!("unexpected requests {:?}", other),
    }

    // The client checks that A stays silent until it has asked for more on B.
    assert_eq!(b.send(b"B-OK").expect("send should succeed"), 4);
    assert_eq!(&recv_request(&b), b"B2");
    assert_eq!(
        a.try_send(b"A-OK").expect("try_send should succeed"),
        Some(4)
    );
    assert_eq!(&recv_request(&a), b"A2");

    a.close();
    b.close();
    listener.close();
    serial_println!("api_net_listener: success");
}
