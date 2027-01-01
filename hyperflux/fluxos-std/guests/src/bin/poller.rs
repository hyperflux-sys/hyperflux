//! Checks `std::os::fluxos::net`: one thread waits for many connections. The argument says
//! which part this is.
//!
//! `fluxion/tests/packet_same_host.rs` runs a server and a client in two VMs. The client
//! makes the checks, and the server sends back what it receives.
//! `hyperflux-vmm/tests/fluxos_std.rs` runs `alone` in a VM without a network.

use hyperflux_fluxos as _;

use std::io::{self, ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fluxos::net::{Event, Pollable, Poller, TcpStreamExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const SERVER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 48);
/// No VM has this address.
const NOBODY: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 99);
const PORT: u16 = 8000;
/// A connection to this port ends the server.
const STOP_PORT: u16 = 8001;
const IDLE: usize = 200;
const BUSY: usize = 4;
const ROUNDS: usize = 300;
const WRITERS: usize = 3;
const WRITER_LEN: usize = 2 << 20;
const TIMEOUT: Duration = Duration::from_millis(50);

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("server") => server(),
        Some("client") => client(),
        Some("alone") => {
            wakers_and_time_limits();
            println!("alone: all checks passed");
        }
        role => panic!("unknown role {role:?}"),
    }
}

/// Whether it was possible. If not, a poller reports when to try again.
fn possible<T>(result: io::Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) if error.kind() == ErrorKind::WouldBlock => None,
        Err(error) => panic!("{error}"),
    }
}

/// Waits until something is new. That never takes long in these checks.
#[track_caller]
fn events<'a>(poller: &Poller, events: &'a mut [Event]) -> &'a [Event] {
    let count = poller.wait(events, Some(Duration::from_secs(5))).unwrap();
    assert!(count > 0, "nothing was reported for 5 seconds");
    &events[..count]
}

/// A connection of the server.
struct Echo {
    stream: TcpStream,
    /// What it has received and not sent back yet.
    data: Vec<u8>,
}

impl Echo {
    /// Does what is possible now. Returns false at the end of the connection.
    fn go_on(&mut self, buffer: &mut [u8]) -> bool {
        loop {
            while !self.data.is_empty() {
                let Some(sent) = possible(self.stream.write(&self.data)) else {
                    return true;
                };
                self.data.drain(..sent);
            }
            match possible(self.stream.read(buffer)) {
                None => return true,
                Some(0) => return false,
                Some(received) => self.data.extend_from_slice(&buffer[..received]),
            }
        }
    }
}

fn server() {
    let poller = Poller::new().unwrap();
    let listen = |port, token| {
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener.register(&poller, token, true, false).unwrap();
        listener
    };
    let listener = listen(PORT, usize::MAX);
    let _stop = listen(STOP_PORT, usize::MAX - 1);
    println!("server: listening");

    let mut connections: Vec<Option<Echo>> = Vec::new();
    let mut buffer = vec![0; 64 << 10];
    let mut new = [Event::default(); 16];
    loop {
        // The client can take longer.
        let count = poller.wait(&mut new, None).unwrap();
        for event in &new[..count] {
            match event.token() {
                usize::MAX => {
                    while let Some((stream, _)) = possible(listener.accept()) {
                        stream.set_nonblocking(true).unwrap();
                        let token = connections.len();
                        stream.register(&poller, token, true, true).unwrap();
                        let data = Vec::new();
                        connections.push(Some(Echo { stream, data }));
                    }
                }
                token if token == usize::MAX - 1 => {
                    let open = connections.iter().flatten().count();
                    println!("server: done, {open} open");
                    return;
                }
                token => {
                    let connection = &mut connections[token];
                    let open = connection.as_mut().expect("it is open");
                    if !open.go_on(&mut buffer) {
                        *connection = None;
                    }
                }
            }
        }
    }
}

fn client() {
    let checks: &[(&str, fn())] = &[
        ("wakers and time limits", wakers_and_time_limits),
        ("connecting in steps", connecting_in_steps),
        ("errors of connecting", errors_of_connecting),
        ("registering", registering),
        ("many connections", many_connections),
        ("several writers", several_writers),
    ];
    for (name, check) in checks {
        check();
        println!("ok: {name}");
    }
    // The connections of the checks have ended by now.
    TcpStream::connect((SERVER, STOP_PORT)).unwrap();
    println!("client: all checks passed");
}

fn wakers_and_time_limits() {
    let poller = Poller::new().unwrap();
    let mut new = [Event::default(); 4];
    let start = Instant::now();
    assert_eq!(poller.wait(&mut new, Some(Duration::ZERO)).unwrap(), 0);
    assert!(start.elapsed() < TIMEOUT);
    assert_eq!(poller.wait(&mut new, Some(TIMEOUT)).unwrap(), 0);
    let waited = start.elapsed();
    assert!(waited >= TIMEOUT && waited < 10 * TIMEOUT, "{waited:?}");

    // Before the wait.
    let waker = Arc::new(poller.waker(7).unwrap());
    waker.wake().unwrap();
    waker.wake().unwrap();
    let woken = events(&poller, &mut new);
    assert_eq!((woken.len(), woken[0].token()), (1, 7));
    assert!(woken[0].is_readable() && !woken[0].is_writable());
    assert_eq!(poller.wait(&mut new, Some(Duration::ZERO)).unwrap(), 0);

    // During the wait, and while the thread is about to wait.
    for round in 0..200 {
        let waking = thread::spawn({
            let waker = Arc::clone(&waker);
            move || {
                if round % 20 == 0 {
                    thread::sleep(Duration::from_millis(2));
                }
                waker.wake().unwrap();
            }
        });
        assert_eq!(events(&poller, &mut new).len(), 1);
        waking.join().unwrap();
    }
}

fn start_connect(address: &SocketAddr) -> io::Result<TcpStream> {
    let stream = TcpStream::unconnected();
    stream.set_nonblocking(true)?;
    stream.start_connect(address)?;
    Ok(stream)
}

fn connecting_in_steps() {
    let mut stream = TcpStream::unconnected();
    for result in [stream.read(&mut [0]), stream.write(b"early")] {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::NotConnected);
    }
    let error = stream.peer_addr().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotConnected);
    let nothing = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
    assert_eq!(stream.local_addr().unwrap(), nothing);
    assert!(stream.take_error().unwrap().is_none());
    assert!(!stream.nonblocking());
    let error = stream.register(&Poller::new().unwrap(), 1, true, true);
    assert_eq!(error.unwrap_err().kind(), ErrorKind::NotConnected);

    // It waits like any other stream. The server sends everything back.
    let server = (SERVER, PORT).into();
    let clone = stream.try_clone().unwrap();
    clone.start_connect(&server).unwrap();
    let again = stream.start_connect(&server).unwrap_err();
    assert_eq!(again.kind(), ErrorKind::InvalidInput);
    stream.write_all(b"hello").unwrap();
    let mut answer = [0; 5];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"hello");
    assert_eq!(stream.peer_addr().unwrap(), server);
}

fn errors_of_connecting() {
    let poller = Poller::new().unwrap();
    let mut new = [Event::default(); 4];
    // Nothing listens there, and nobody has the address.
    for (address, expected) in [
        ((SERVER, PORT + 2), ErrorKind::ConnectionRefused),
        ((NOBODY, PORT), ErrorKind::HostUnreachable),
    ] {
        let mut stream = start_connect(&address.into()).unwrap();
        if expected == ErrorKind::HostUnreachable {
            let error = stream.peer_addr().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::NotConnected);
            assert!(possible(stream.write(b"early")).is_none());
            assert!(possible(stream.read(&mut [0])).is_none());
        }
        stream.register(&poller, 1, true, true).unwrap();
        let event = events(&poller, &mut new)[0];
        assert!(event.is_writable() && event.is_error(), "{event:?}");
        let error = stream.take_error().unwrap().unwrap();
        assert_eq!(error.kind(), expected);
    }
    let own = start_connect(&(Ipv4Addr::LOCALHOST, PORT).into()).unwrap_err();
    assert_eq!(own.kind(), ErrorKind::AddrNotAvailable);
}

fn registering() {
    let (poller, other) = (Poller::new().unwrap(), Poller::new().unwrap());
    let mut new = [Event::default(); 4];
    let mut stream = TcpStream::connect((SERVER, PORT)).unwrap();
    stream.set_nonblocking(true).unwrap();
    let kind = |result: io::Result<()>| result.unwrap_err().kind();
    assert_eq!(kind(stream.deregister(&poller)), ErrorKind::NotFound);
    stream.register(&poller, 1, true, false).unwrap();
    assert_eq!(
        kind(stream.register(&other, 1, true, false)),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        kind(stream.reregister(&other, 1, true, false)),
        ErrorKind::NotFound
    );
    assert_eq!(poller.wait(&mut new, Some(Duration::ZERO)).unwrap(), 0);
    stream.reregister(&poller, 2, true, true).unwrap();
    let event = events(&poller, &mut new)[0];
    assert!(event.token() == 2 && event.is_writable() && !event.is_readable());

    // The answer is reported to the next poller.
    stream.deregister(&poller).unwrap();
    stream.write_all(b"answer").unwrap();
    assert_eq!(poller.wait(&mut new, Some(TIMEOUT)).unwrap(), 0);
    stream.register(&other, 3, true, false).unwrap();
    assert!(events(&other, &mut new)[0].is_readable());
    assert_eq!(stream.read(&mut [0; 16]).unwrap(), 6);
}

/// A connection of the client, which sends messages and expects each one back.
struct Caller {
    stream: TcpStream,
    message: Vec<u8>,
    sent: usize,
    received: usize,
}

impl Caller {
    fn start(&mut self, number: usize, len: usize) {
        self.message = (0..len).map(|i| ((i + number) % 251) as u8).collect();
        (self.sent, self.received) = (0, 0);
        self.go_on(&mut [0; 16]);
    }

    /// Does what is possible now. Returns whether the whole message is back.
    fn go_on(&mut self, buffer: &mut [u8]) -> bool {
        while self.sent < self.message.len() {
            let Some(sent) = possible(self.stream.write(&self.message[self.sent..])) else {
                break;
            };
            self.sent += sent;
        }
        while let Some(received) = possible(self.stream.read(buffer)) {
            assert!(received > 0, "the connection is open");
            let expected = &self.message[self.received..][..received];
            assert_eq!(&buffer[..received], expected);
            self.received += received;
            // As `tokio` does: a read that does not fill the buffer has taken everything.
            if received < buffer.len() {
                break;
            }
        }
        self.received == self.message.len()
    }
}

fn many_connections() {
    let poller = Poller::new().unwrap();
    let server: SocketAddr = (SERVER, PORT).into();
    let mut callers: Vec<_> = (0..IDLE + BUSY)
        .map(|token| {
            let stream = start_connect(&server).unwrap();
            stream.register(&poller, token, true, true).unwrap();
            Caller {
                stream,
                message: Vec::new(),
                sent: 0,
                received: 0,
            }
        })
        .collect();
    let mut new = [Event::default(); 32];
    let mut connected = vec![false; callers.len()];
    while connected.contains(&false) {
        for event in events(&poller, &mut new) {
            assert!(event.is_writable() && !event.is_error(), "{event:?}");
            let stream = &callers[event.token()].stream;
            assert!(stream.take_error().unwrap().is_none());
            assert_eq!(stream.peer_addr().unwrap(), server);
            connected[event.token()] = true;
        }
    }

    // Only the busy ones are reported, whatever the size of their messages.
    let mut buffer = vec![0; 8 << 10];
    let mut rounds = [0; BUSY];
    let len = |round: usize| [1, 100, 5_000, 200_000][round % 4];
    for (number, caller) in callers[..BUSY].iter_mut().enumerate() {
        caller.start(number, len(number));
    }
    while rounds != [ROUNDS; BUSY] {
        for event in events(&poller, &mut new) {
            let number = event.token();
            assert!(number < BUSY, "{event:?}");
            let caller = &mut callers[number];
            while rounds[number] < ROUNDS && caller.go_on(&mut buffer) {
                rounds[number] += 1;
                if rounds[number] < ROUNDS {
                    caller.start(number, len(number + rounds[number]));
                }
            }
        }
    }

    // The idle ones still work.
    for (number, caller) in callers.iter_mut().enumerate().rev() {
        caller.start(number, 10);
    }
    while callers.iter().any(|caller| caller.received < 10) {
        for event in events(&poller, &mut new) {
            callers[event.token()].go_on(&mut buffer);
        }
    }

    // The server answers the end with the end.
    for caller in &callers {
        caller.stream.shutdown(Shutdown::Write).unwrap();
    }
    let mut open = callers.len();
    while open > 0 {
        for event in events(&poller, &mut new) {
            if event.is_read_closed() {
                let stream = &mut callers[event.token()].stream;
                assert_eq!(stream.read(&mut buffer).unwrap(), 0);
                stream.deregister(&poller).unwrap();
                open -= 1;
            }
        }
    }
}

/// Several threads write to one connection, as tasks of `tokio` do. Another thread reads
/// and tells them when they can go on.
fn several_writers() {
    let poller = Poller::new().unwrap();
    let mut stream = TcpStream::connect((SERVER, PORT)).unwrap();
    stream.set_nonblocking(true).unwrap();
    stream.register(&poller, 0, true, true).unwrap();
    let writable: [AtomicBool; WRITERS] = Default::default();
    thread::scope(|scope| {
        let threads: Vec<_> = writable
            .iter()
            .map(|writable| {
                let mut stream = stream.try_clone().unwrap();
                scope.spawn(move || {
                    let data = vec![1; 10_000];
                    let mut left = WRITER_LEN;
                    while left > 0 {
                        writable.store(false, Ordering::SeqCst);
                        match possible(stream.write(&data[..left.min(data.len())])) {
                            Some(sent) => left -= sent,
                            None => {
                                while !writable.load(Ordering::SeqCst) {
                                    thread::park();
                                }
                            }
                        }
                    }
                })
            })
            .collect();
        let mut received = 0;
        let mut buffer = vec![0; 64 << 10];
        let mut new = [Event::default(); 4];
        while received < WRITERS * WRITER_LEN {
            for event in events(&poller, &mut new) {
                if event.is_writable() {
                    for (writable, thread) in writable.iter().zip(&threads) {
                        writable.store(true, Ordering::SeqCst);
                        thread.thread().unpark();
                    }
                }
                while let Some(more) = possible(stream.read(&mut buffer)) {
                    assert!(buffer[..more].iter().all(|byte| *byte == 1));
                    received += more;
                }
            }
        }
        assert_eq!(received, WRITERS * WRITER_LEN);
    });
}
