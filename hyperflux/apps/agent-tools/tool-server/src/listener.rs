//! Accepts connections.

use std::io::{self, Read};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// How long to wait for the client to close a connection too.
const FAREWELL: Duration = Duration::from_secs(2);

/// Runs `handle` for every connection, each on a thread of its own. Returns only when
/// no more connections can be accepted.
///
/// Reading and writing fail when the client does nothing for `patience`.
pub fn serve(
    listener: &TcpListener,
    max_connections: usize,
    patience: Duration,
    handle: impl Fn(&mut TcpStream) -> io::Result<()> + Send + Sync + 'static,
) -> io::Error {
    // Each open connection holds one more reference.
    let handle = Arc::new(handle);
    // Report only the first of several, not to slow down the others.
    let mut reported = false;
    loop {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error) => return error,
        };
        let open = Arc::strong_count(&handle) - 1;
        let result = if open < max_connections {
            let handle = Arc::clone(&handle);
            // An error means that the connection is gone, which ends this thread.
            let thread = thread::Builder::new().spawn(move || {
                stream.set_read_timeout(Some(patience))?;
                stream.set_write_timeout(Some(patience))?;
                handle(&mut stream)?;
                finish(stream)
            });
            thread.map(drop)
        } else {
            Err(io::Error::other("that is the limit"))
        };
        if let Err(error) = &result
            && !reported
        {
            eprintln!("closed a new connection: {open} are open, and {error}");
        }
        reported = result.is_err();
    }
}

/// Closes the connection once the client has everything. If the client still sends
/// something, such as a request that was refused, closing at once would reset the
/// connection, and the client could lose the answer.
fn finish(mut stream: TcpStream) -> io::Result<()> {
    stream.shutdown(Shutdown::Write)?;
    stream.set_read_timeout(Some(FAREWELL))?;
    let start = Instant::now();
    while stream.read(&mut [0; 4096])? > 0 && start.elapsed() < FAREWELL {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::{Ipv4Addr, SocketAddr};

    /// Serves in the background, for as long as the tests run.
    fn start(
        max_connections: usize,
        patience: Duration,
        handle: impl Fn(&mut TcpStream) -> io::Result<()> + Send + Sync + 'static,
    ) -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || serve(&listener, max_connections, patience, handle));
        address
    }

    /// Answers each byte with the same one.
    fn echo(stream: &mut TcpStream) -> io::Result<()> {
        let mut byte = [0];
        while stream.read(&mut byte)? > 0 {
            stream.write_all(&byte)?;
        }
        Ok(())
    }

    fn is_served(stream: &mut TcpStream) -> bool {
        let mut answer = [0];
        stream.write_all(b"x").is_ok() && stream.read_exact(&mut answer).is_ok()
    }

    #[test]
    fn closes_connections_beyond_the_limit() {
        let address = start(2, Duration::from_secs(60), echo);
        let connect = || TcpStream::connect(address).unwrap();
        let mut open = [connect(), connect()];
        assert!(open.iter_mut().all(is_served));
        assert!(!is_served(&mut connect()));
        assert!(open.iter_mut().all(is_served));

        drop(open);
        // The threads of the closed connections need a moment to end.
        while !is_served(&mut connect()) {}
    }

    #[test]
    fn clients_that_do_nothing_make_room_for_others() {
        let address = start(1, Duration::from_millis(50), echo);
        let mut idle = TcpStream::connect(address).unwrap();
        assert!(is_served(&mut idle));
        assert_eq!(idle.read(&mut [0]).unwrap(), 0);

        // This one does not read what the server sends.
        let address = start(1, Duration::from_millis(50), |stream| {
            loop {
                stream.write_all(&[0; 1 << 16])?;
            }
        });
        let _unread = TcpStream::connect(address).unwrap();
        while TcpStream::connect(address)
            .unwrap()
            .read_exact(&mut [0])
            .is_err()
        {}
    }

    #[test]
    fn clients_get_the_answer_while_they_still_send() {
        let address = start(1, Duration::from_secs(60), |stream| {
            stream.read_exact(&mut [0])?;
            stream.write_all(b"no")
        });
        let mut stream = TcpStream::connect(address).unwrap();
        for _ in 0..100 {
            stream.write_all(&[0; 1 << 16]).unwrap();
        }
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        assert_eq!(answer, "no");
    }
}
