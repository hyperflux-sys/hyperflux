//! Accepts connections, and limits what clients can use up.

use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::timeout;
use tokio_io_timeout::TimeoutWriter;
use tower_http::timeout::RequestBodyTimeoutLayer;

/// How long to wait for the client to close a connection too.
const FAREWELL: Duration = Duration::from_secs(2);

/// Lets `router` answer the requests of every connection. Returns only when no more
/// connections can be accepted.
///
/// Connections beyond `max_connections` are closed at once. So is one whose client neither
/// sends nor receives for `patience`, unless it waits for an answer.
pub async fn serve(
    listener: TcpListener,
    max_connections: usize,
    patience: Duration,
    router: Router,
) -> io::Error {
    let router = router.layer(RequestBodyTimeoutLayer::new(patience));
    let free = Arc::new(Semaphore::new(max_connections));
    // Report only the first of several, not to slow down the others.
    let mut reported = false;
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => return error,
        };
        let Ok(permit) = Arc::clone(&free).try_acquire_owned() else {
            if !reported {
                eprintln!("closed a new connection: {max_connections} are open already");
            }
            reported = true;
            continue;
        };
        reported = false;
        let router = router.clone();
        tokio::spawn(async move {
            // An error means that the connection is gone.
            let _ = serve_connection(stream, patience, router).await;
            drop(permit);
        });
    }
}

async fn serve_connection(
    stream: TcpStream,
    patience: Duration,
    router: Router,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut stream = TimeoutWriter::new(stream);
    stream.set_timeout(Some(patience));
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        // Starts when the connection waits for a request.
        .header_read_timeout(patience)
        .serve_connection(
            TokioIo::new(Box::pin(stream)),
            TowerToHyperService::new(router),
        );
    let stream = connection.without_shutdown().await?.io.into_inner();
    Ok(finish(stream).await?)
}

/// Closes the connection once the client has everything. If the client still sends
/// something, such as a request that was refused, closing at once would reset the
/// connection, and the client could lose the answer.
async fn finish(stream: impl AsyncReadExt + AsyncWriteExt) -> io::Result<()> {
    let mut stream = pin!(stream);
    stream.shutdown().await?;
    let wait_for_end = async {
        while stream.read(&mut [0; 4096]).await? > 0 {}
        io::Result::Ok(())
    };
    timeout(FAREWELL, wait_for_end).await.unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream};
    use std::thread;

    use axum::routing::{get, post};

    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    /// Serves in the background, for as long as the tests run.
    fn start(max_connections: usize, patience: Duration) -> SocketAddr {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let wait = || async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            "done"
        };
        let router = Router::new()
            .route("/", get(|| async { "hello" }))
            .route("/wait", get(wait))
            .route("/large", get(|| async { "x".repeat(100 << 20) }))
            .route("/read", post(|body: String| async { body }))
            .route("/refuse", post(|| async { "no" }));
        thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let listener = TcpListener::from_std(listener).unwrap();
                serve(listener, max_connections, patience, router).await
            })
        });
        address
    }

    fn is_served(stream: &mut TcpStream) -> bool {
        let sent = stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        let mut answer = Vec::new();
        let mut byte = [0];
        while !answer.ends_with(b"hello") {
            if sent.is_err() || stream.read_exact(&mut byte).is_err() {
                return false;
            }
            answer.extend(byte);
        }
        true
    }

    /// What the server sends until it closes the connection.
    fn answer(mut stream: &TcpStream) -> String {
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    }

    #[test]
    fn closes_connections_beyond_the_limit() {
        let address = start(2, MINUTE);
        let connect = || TcpStream::connect(address).unwrap();
        let mut open = [connect(), connect()];
        assert!(open.iter_mut().all(is_served));
        assert!(!is_served(&mut connect()));
        assert!(open.iter_mut().all(is_served));

        drop(open);
        // The server needs a moment to notice.
        while !is_served(&mut connect()) {}
    }

    #[test]
    fn clients_that_do_nothing_make_room_for_others() {
        let address = start(1, Duration::from_millis(50));
        let connect = || {
            // Until the one before is gone.
            loop {
                let mut stream = TcpStream::connect(address).unwrap();
                if is_served(&mut stream) {
                    return stream;
                }
            }
        };
        assert_eq!(answer(&connect()), "");
        for unfinished in [
            "GET / HT",
            "POST /read HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\n\r\nhalf",
            // This one does not read what the server sends.
            "GET /large HTTP/1.1\r\nHost: x\r\n\r\n",
        ] {
            let mut stream = connect();
            stream.write_all(unfinished.as_bytes()).unwrap();
            connect();
        }
    }

    #[test]
    fn clients_can_wait_longer_for_an_answer() {
        let mut stream = TcpStream::connect(start(1, Duration::from_millis(50))).unwrap();
        let request = "GET /wait HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
        stream.write_all(request.as_bytes()).unwrap();
        assert!(answer(&stream).ends_with("done"));
    }

    #[test]
    fn clients_get_the_answer_while_they_still_send() {
        let mut stream = TcpStream::connect(start(1, MINUTE)).unwrap();
        let len = 100 << 16;
        write!(
            stream,
            "POST /refuse HTTP/1.1\r\nHost: x\r\nContent-Length: {len}\r\n\r\n"
        )
        .unwrap();
        for _ in 0..100 {
            stream.write_all(&[0; 1 << 16]).unwrap();
        }
        stream.shutdown(Shutdown::Write).unwrap();
        assert!(answer(&stream).ends_with("no"));
    }
}
