//! Talks to `api_net_listener` over Packet networking; see there.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec;
use core::time::Duration;

use hyperflux_common::NetError;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream, tcp_connect};
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::time::Instant;

hyperflux_fluxos::entry!(main);

const SERVER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 24);
const PORT: u16 = 34008;
/// No VM has this address.
const NOBODY: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 99);
const TIMEOUT: Duration = Duration::from_millis(100);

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

/// Runs `wait`, which should give up when its time is up.
fn check_timeout<T>(wait: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = wait();
    let waited = start.elapsed();
    assert!(
        waited >= TIMEOUT && waited < TIMEOUT * 10,
        "waited for {:?}",
        waited
    );
    result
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
    assert_eq!(a.peer_addr(), Ok(addr));
    let local = a.local_addr().expect("local address");
    assert_eq!(local.ip(), Ipv4Addr::new(10, 77, 0, 25));
    assert_ne!(a.local_addr(), b.local_addr());

    assert_eq!(a.try_send(b"A1").expect("try_send should succeed"), Some(2));
    assert_eq!(b.send(b"B1").expect("send should succeed"), 2);

    // The server answers B first, and A only after a second request on B.
    assert_eq!(&recv_reply(&b), b"B-OK");
    assert_no_data(&a);
    assert_eq!(b.send(b"B2").expect("send should succeed"), 2);
    assert_eq!(&recv_reply(&a), b"A-OK");
    assert_no_data(&b);
    assert_eq!(a.send(b"A2").expect("send should succeed"), 2);

    let nobody = SocketAddrV4::new(NOBODY, PORT);
    assert_eq!(
        check_timeout(|| TcpStream::connect_timeout(nobody, TIMEOUT)).err(),
        Some(NetError::TimedOut)
    );
    let read = check_timeout(|| a.recv_timeout(&mut [0], TIMEOUT));
    assert_eq!(read, Ok(None));
    // The server reads this only when it knows how much came through.
    let data = vec![b'x'; 1024 * 1024];
    let sent = check_timeout(|| a.send_timeout(&data, TIMEOUT)).expect("send_timeout");
    assert!(sent > 0 && sent < data.len(), "sent {} bytes", sent);
    assert_eq!(b.send(&(sent as u32).to_be_bytes()), Ok(4));
    assert_eq!(&recv_reply(&a), b"DONE");

    // One packet for two threads of the server. It is told on B that both wait.
    assert_eq!(&recv_reply(&b), b"WAIT");
    assert_eq!(a.send(b"xy").expect("send should succeed"), 2);
    // Both wait again, now for the end of the connection.
    assert_eq!(&recv_reply(&b), b"WAIT");
    a.close();

    // After the end of the requests, the answer still arrives.
    assert_eq!(b.send(b"B3"), Ok(2));
    b.shutdown_send();
    assert_eq!(b.send(b"B4"), Err(NetError::BrokenPipe));
    assert_eq!(b.peek(&mut [0; 4]).map(|n| n > 0), Ok(true));
    assert_eq!(&recv_reply(&b), b"ALL!");
    assert_eq!(b.recv(&mut [0; 4]), Ok(0));

    b.close();
    serial_println!("api_net_client: success");
}
