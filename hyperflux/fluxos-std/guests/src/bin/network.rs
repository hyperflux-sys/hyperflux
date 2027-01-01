//! Checks `std::net` between two VMs. The argument says which of them this is.
//!
//! `fluxion/tests/packet_same_host.rs` runs it. The client makes the checks, one
//! after the other, and the server plays its part in each.

use hyperflux_fluxos as _;

use std::io::{self, ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const SERVER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 40);
const CLIENT: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 41);
/// No VM has this address.
const NOBODY: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 99);
const PORT: u16 = 8000;
const TIMEOUT: Duration = Duration::from_millis(100);
const THREADS: usize = 4;
/// More than the windows of both ends hold.
const LARGE: usize = 16 << 20;

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("server") => server(),
        Some("client") => client(),
        role => panic!("unknown role {role:?}"),
    }
}

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// Receives `data` until its end, without keeping it. Returns its length.
fn receive_data(mut stream: &TcpStream) -> usize {
    let mut buffer = vec![0; 64 << 10];
    let mut received = 0;
    loop {
        let more = stream.read(&mut buffer).unwrap();
        if more == 0 {
            return received;
        }
        let expected = (received..).map(|i| (i % 251) as u8);
        assert!(buffer[..more].iter().copied().eq(expected.take(more)));
        received += more;
    }
}

/// Sends `data` until both ends are full, because the peer does not receive. Returns how
/// much that was.
fn send_what_fits(stream: &mut TcpStream) -> usize {
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    // Each call sends what fits. The peer can make more room for a while.
    let all = data(LARGE);
    let mut sent = 0;
    let error = loop {
        match stream.write(&all[sent..]) {
            Ok(more) => sent += more,
            Err(error) => break error.kind(),
        }
    };
    assert_eq!(error, ErrorKind::WouldBlock);
    assert!(sent > 0 && sent < LARGE, "{sent}");
    sent
}

fn server() {
    listening();
    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).unwrap();
    println!("server: listening");
    let accept = || {
        let (stream, peer) = listener.accept().unwrap();
        assert_eq!(peer.ip(), CLIENT);
        assert_eq!(peer, stream.peer_addr().unwrap());
        assert_eq!(stream.local_addr().unwrap(), (SERVER, PORT).into());
        stream
    };
    let echo = |stream: TcpStream| io::copy(&mut &stream, &mut &stream).unwrap();

    // large_data
    assert_eq!(echo(accept()), LARGE as u64);

    // time_limits
    let mut stream = accept();
    let mut mark = [0];
    accept().read_exact(&mut mark).unwrap();
    stream.write_all(b"now").unwrap();
    let received = receive_data(&stream) as u32;
    stream.write_all(&received.to_be_bytes()).unwrap();
    drop(stream);

    // reset
    for _ in 0..2 {
        accept().read_exact(&mut mark).unwrap();
    }

    // several_threads
    thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| echo(accept()));
        }
    });

    // end_of_the_program
    let mut stream = accept();
    let unused = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    unused.set_nonblocking(true).unwrap();
    thread::spawn(move || {
        loop {
            // Another error if this goes on after the end of the program.
            assert_eq!(unused.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
            thread::sleep(Duration::from_millis(1));
        }
    });
    let sent = send_what_fits(&mut stream) as u32;
    accept().write_all(&sent.to_be_bytes()).unwrap();
    println!("server: done");
}

fn client() {
    let checks: &[(&str, fn())] = &[
        ("errors of connecting", errors_of_connecting),
        ("large data", large_data),
        ("time limits", time_limits),
        ("reset", reset),
        ("several threads", several_threads),
        ("end of the program", end_of_the_program),
    ];
    for (name, check) in checks {
        check();
        println!("ok: {name}");
    }
    println!("client: all checks passed");
}

fn connect() -> TcpStream {
    TcpStream::connect((SERVER, PORT)).unwrap()
}

/// Expects `wait` to fail with `kind` when its time is up.
fn check_timeout<T: std::fmt::Debug>(kind: ErrorKind, wait: impl FnOnce() -> io::Result<T>) {
    let start = Instant::now();
    assert_eq!(wait().unwrap_err().kind(), kind);
    let waited = start.elapsed();
    assert!(waited >= TIMEOUT && waited < 10 * TIMEOUT, "{waited:?}");
}

fn listening() {
    let error = |address: SocketAddr| TcpListener::bind(address).unwrap_err();
    for ip in [Ipv4Addr::LOCALHOST, NOBODY] {
        assert_eq!(error((ip, PORT).into()).kind(), ErrorKind::AddrNotAvailable);
    }
    let v6 = error((Ipv6Addr::UNSPECIFIED, PORT).into());
    assert_eq!(v6.kind(), ErrorKind::Unsupported);

    let listener = TcpListener::bind((SERVER, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    assert!(address.ip() == SERVER && address.port() != 0, "{address}");
    assert_eq!(
        format!("{listener:?}"),
        format!("TcpListener {{ addr: {address} }}")
    );
    assert_eq!(error(address).kind(), ErrorKind::AddrInUse);
    listener.set_nonblocking(true).unwrap();
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    // The port is free once nobody holds the listener.
    let clone = listener.try_clone().unwrap();
    drop(listener);
    assert_eq!(error(address).kind(), ErrorKind::AddrInUse);
    drop(clone);
    TcpListener::bind(address).unwrap();
}

fn errors_of_connecting() {
    let error = |address: SocketAddr| TcpStream::connect(address).unwrap_err();
    let refused = error((SERVER, PORT + 1).into());
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
    for ip in [Ipv4Addr::LOCALHOST, CLIENT] {
        let own = error((ip, PORT).into());
        assert_eq!(own.kind(), ErrorKind::AddrNotAvailable);
        assert!(own.to_string().contains("the VM it runs in"), "{own}");
    }
    let v6 = error((Ipv6Addr::LOCALHOST, PORT).into());
    assert_eq!(v6.kind(), ErrorKind::Unsupported);
    assert_eq!(
        error((NOBODY, PORT).into()).kind(),
        ErrorKind::HostUnreachable
    );
    let nobody = (NOBODY, PORT).into();
    check_timeout(ErrorKind::TimedOut, || {
        TcpStream::connect_timeout(&nobody, TIMEOUT)
    });
}

/// One thread sends while another receives.
fn large_data() {
    let stream = connect();
    let own = stream.local_addr().unwrap();
    assert_eq!(own.ip(), CLIENT);
    assert_eq!(
        format!("{stream:?}"),
        format!("TcpStream {{ addr: {own}, peer: {SERVER}:{PORT} }}")
    );
    stream.set_nodelay(true).unwrap();
    assert!(stream.nodelay().unwrap());

    let mut sender = stream.try_clone().unwrap();
    let sending = thread::spawn(move || {
        sender.write_all(&data(LARGE)).unwrap();
        sender.shutdown(Shutdown::Write).unwrap();
        sender.write(b"more").unwrap_err().kind()
    });
    let mut start = [0; 3];
    while stream.peek(&mut start).unwrap() < start.len() {}
    assert_eq!(start, [0, 1, 2]);
    assert_eq!(receive_data(&stream), LARGE);
    assert_eq!(sending.join().unwrap(), ErrorKind::BrokenPipe);
    assert!(stream.take_error().unwrap().is_none());
}

/// The server neither sends nor receives until it is told to.
fn time_limits() {
    let mut stream = connect();
    let limit = Some(TIMEOUT);
    stream.set_read_timeout(limit).unwrap();
    assert_eq!(stream.read_timeout().unwrap(), limit);
    let zero = stream.set_read_timeout(Some(Duration::ZERO));
    assert_eq!(zero.unwrap_err().kind(), ErrorKind::InvalidInput);

    check_timeout(ErrorKind::WouldBlock, || (&stream).read(&mut [0]));
    let sent = send_what_fits(&mut stream);

    stream.set_nonblocking(true).unwrap();
    let start = Instant::now();
    for result in [stream.read(&mut [0]), stream.write(b"x")] {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::WouldBlock);
    }
    assert!(start.elapsed() < TIMEOUT);
    connect().write_all(b"!").unwrap();
    let mut answer = [0; 3];
    let mut received = 0;
    while received < answer.len() {
        match stream.read(&mut answer[received..]) {
            Ok(n) => received += n,
            Err(error) => assert_eq!(error.kind(), ErrorKind::WouldBlock),
        }
        thread::yield_now();
    }
    assert_eq!(&answer, b"now");

    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(None).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut answer = [0; 4];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(u32::from_be_bytes(answer) as usize, sent);
}

/// The server closes the connection without receiving everything.
fn reset() {
    let mut stream = connect();
    stream.write_all(b"two").unwrap();
    let error = stream.read(&mut [0]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConnectionReset);

    let mut stream = connect();
    stream.write_all(b"two").unwrap();
    let error = loop {
        if let Some(error) = stream.take_error().unwrap() {
            break error;
        }
        thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(error.kind(), ErrorKind::ConnectionReset);
    assert!(
        stream.take_error().unwrap().is_none(),
        "it is reported once"
    );
}

/// Several threads of the server accept, and shutting down wakes a waiting thread.
fn several_threads() {
    let streams: Vec<_> = (0..THREADS).map(|_| Arc::new(connect())).collect();
    for (number, stream) in streams.iter().enumerate().rev() {
        let message = format!("message {number}");
        (&**stream).write_all(message.as_bytes()).unwrap();
        let mut answer = vec![0; message.len()];
        (&**stream).read_exact(&mut answer).unwrap();
        assert_eq!(answer, message.as_bytes());
    }
    for stream in streams {
        let waiting = thread::spawn({
            let stream = Arc::clone(&stream);
            move || (&*stream).read(&mut [0]).unwrap()
        });
        thread::sleep(Duration::from_millis(5));
        stream.shutdown(Shutdown::Both).unwrap();
        assert_eq!(waiting.join().unwrap(), 0);
    }
}

/// The server's program ends while much of what it sent has no room here yet, and while
/// another of its threads uses the network. FluxOS delivers all of it, and then the end.
fn end_of_the_program() {
    let stream = connect();
    let mut sent = [0; 4];
    connect().read_exact(&mut sent).unwrap();
    thread::sleep(TIMEOUT);
    assert_eq!(receive_data(&stream), u32::from_be_bytes(sent) as usize);
}
