//! Serves `api_net_client` over Packet networking.
//!
//! Together the two guests cover the TCP calls that the other Packet guests do
//! not use: the `try_*` variants, those with a time limit, `tcp_connect`,
//! `tcp_listen`, `connect_raw` and two open connections that are answered in the
//! opposite order.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream, tcp_listen};
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::spawn_closure;
use hyperflux_fluxos::time::{Instant, sleep};

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34008;

fn recv_request<const LEN: usize>(stream: &TcpStream) -> [u8; LEN] {
    let mut request = [0u8; LEN];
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

/// Lets two threads wait for data on `stream` and then tells the client on `other`.
/// Returns how much each thread got.
fn recv_on_two_threads(stream: &Arc<TcpStream>, other: &TcpStream) -> [usize; 2] {
    let threads = [(); 2].map(|()| {
        let stream = Arc::clone(stream);
        let received = Arc::new(AtomicUsize::new(usize::MAX));
        let result = Arc::clone(&received);
        let thread = spawn_closure(Box::new(move || {
            let n = stream.recv(&mut [0]).expect("recv should succeed");
            result.store(n, Ordering::Release);
        }))
        .expect("spawn a thread");
        (thread, received)
    });
    sleep(Duration::from_millis(50));
    assert_eq!(other.send(b"WAIT").expect("send should succeed"), 4);
    threads.map(|(thread, received)| {
        thread.join();
        received.load(Ordering::Acquire)
    })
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
    assert_eq!(listener.port(), Ok(PORT));
    // FluxOS picks a port for each of these.
    let any = [(); 2].map(|()| TcpListener::bind(0, 1).expect("bind to any port"));
    let ports = any.each_ref().map(|listener| listener.port().unwrap());
    assert!(ports[0] != 0 && ports[1] != 0 && ports[0] != ports[1]);
    drop(any);

    let start = Instant::now();
    let timeout = Duration::from_millis(100);
    assert!(
        listener
            .accept_timeout(timeout)
            .expect("accept_timeout should not fail")
            .is_none(),
        "accept_timeout should find no connection before the client starts"
    );
    assert!(start.elapsed() >= timeout);
    serial_println!("api_net_listener: listening");

    let mut a = listener.accept().expect("accept should succeed");
    let mut b = listener.accept().expect("accept should succeed");
    for stream in [&a, &b] {
        let local = stream.local_addr().expect("local address");
        assert_eq!(local, SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 24), PORT));
        let peer = stream.peer_addr().expect("peer address");
        assert_eq!(peer.ip(), Ipv4Addr::new(10, 77, 0, 25));
    }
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

    let mut left = u32::from_be_bytes(recv_request(&b)) as usize;
    let mut buf = [0u8; 4096];
    while left > 0 {
        let n = a.recv(&mut buf).expect("recv should succeed");
        assert!(n > 0 && n <= left, "got {} bytes with {} left", n, left);
        left -= n;
    }
    assert_eq!(a.send(b"DONE").expect("send should succeed"), 4);

    let a = Arc::new(a);
    assert_eq!(recv_on_two_threads(&a, &b), [1, 1]);
    assert_eq!(recv_on_two_threads(&a, &b), [0, 0], "the client has closed");

    assert_eq!(&recv_request(&b), b"B3");
    assert_eq!(b.recv(&mut [0]), Ok(0), "the client sends nothing more");
    assert_eq!(b.send(b"ALL!"), Ok(4));

    drop(a);
    b.close();
    listener.close();
    serial_println!("api_net_listener: success");
}
