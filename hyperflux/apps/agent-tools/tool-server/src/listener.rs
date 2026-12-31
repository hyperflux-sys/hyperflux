//! Accepts connections.

use std::io;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

/// Runs `handle` for every connection, each on a thread of its own. Returns only when
/// no more connections can be accepted.
pub fn serve(
    listener: &TcpListener,
    max_connections: usize,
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
            // An error of `handle` means that the connection is gone, which ends this
            // thread.
            let thread = thread::Builder::new().spawn(move || handle(&mut stream));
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, SocketAddr};

    /// Serves in the background, for as long as the tests run.
    fn start(
        max_connections: usize,
        handle: impl Fn(&mut TcpStream) -> io::Result<()> + Send + Sync + 'static,
    ) -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || serve(&listener, max_connections, handle));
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
        let address = start(2, echo);
        let connect = || TcpStream::connect(address).unwrap();
        let mut open = [connect(), connect()];
        assert!(open.iter_mut().all(is_served));
        assert!(!is_served(&mut connect()));
        assert!(open.iter_mut().all(is_served));

        drop(open);
        // The threads of the closed connections need a moment to end.
        while !is_served(&mut connect()) {}
    }
}
