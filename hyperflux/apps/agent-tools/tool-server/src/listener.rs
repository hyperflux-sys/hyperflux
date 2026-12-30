//! Accepts connections, from FluxOS or from the standard library.

use std::io;

/// Runs `handle` for every connection, each on a thread of its own. Returns only when
/// no more connections can be accepted.
#[cfg(target_os = "fluxos")]
pub fn serve(
    port: u16,
    max_connections: usize,
    handle: impl Fn(&mut Stream) -> io::Result<()> + Send + Sync + 'static,
) -> io::Error {
    let listener = match hyperflux_fluxos::net::TcpListener::bind(port, max_connections as u32) {
        Ok(listener) => listener,
        Err(error) => return io::Error::other(error.to_string()),
    };
    println!("listening on port {port}");
    let error = listener.serve(max_connections, move |stream| {
        // An error means that the connection is gone, which ends this thread.
        let _ = handle(&mut Stream(stream));
    });
    io::Error::other(error.to_string())
}

#[cfg(target_os = "fluxos")]
pub struct Stream(hyperflux_fluxos::net::TcpStream);

#[cfg(target_os = "fluxos")]
impl io::Read for Stream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let received = self.0.recv(buffer);
        received.map_err(|error| io::Error::other(error.to_string()))
    }
}

#[cfg(target_os = "fluxos")]
impl io::Write for Stream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let sent = self.0.send(data);
        sent.map_err(|error| io::Error::other(error.to_string()))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `handle` for every connection, each on a thread of its own. Returns only when
/// no more connections can be accepted.
#[cfg(not(target_os = "fluxos"))]
pub fn serve(
    port: u16,
    max_connections: usize,
    handle: impl Fn(&mut std::net::TcpStream) -> io::Result<()> + Send + Sync + 'static,
) -> io::Error {
    let listener = match std::net::TcpListener::bind(("127.0.0.1", port)) {
        Ok(listener) => listener,
        Err(error) => return error,
    };
    println!("listening on port {port}");
    // Each open connection holds one more reference.
    let handle = std::sync::Arc::new(handle);
    loop {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error) => return error,
        };
        if std::sync::Arc::strong_count(&handle) > max_connections {
            continue;
        }
        let handle = std::sync::Arc::clone(&handle);
        std::thread::spawn(move || handle(&mut stream));
    }
}
