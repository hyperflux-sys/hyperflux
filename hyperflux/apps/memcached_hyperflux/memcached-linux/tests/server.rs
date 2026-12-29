//! Runs the server program and talks to it over TCP, for both models.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use memcached_common::protocol::{
    GET_FLAGS_EXTRAS_LEN, HEADER_LEN, ResponseHeader, Status, build_get_request,
    build_noop_request, build_quit_request, build_set_request, response_timing_from_body,
};

const MODELS: [&[&str]; 2] = [
    &["--model", "thread"],
    &["--model", "epoll", "--threads", "3"],
];

struct Server {
    process: Child,
    address: SocketAddr,
}

impl Server {
    fn start(args: &[&str]) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_memcached-linux"))
            .args(["--addr", "127.0.0.1", "--port", "0"])
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(process.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line
            .split_whitespace()
            .find_map(|word| word.parse().ok())
            .unwrap_or_else(|| panic!("no address in {line:?}"));
        Self { process, address }
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn receive(stream: &mut TcpStream) -> (ResponseHeader, Vec<u8>) {
    let mut header = [0u8; HEADER_LEN];
    stream.read_exact(&mut header).unwrap();
    let header = ResponseHeader::decode(&header).unwrap();
    let mut body = vec![0u8; header.total_body_len as usize];
    stream.read_exact(&mut body).unwrap();
    (header, body)
}

fn is_closed(stream: &mut TcpStream) -> bool {
    match stream.read(&mut [0u8; 1]) {
        Ok(len) => len == 0,
        Err(e) => e.kind() == std::io::ErrorKind::ConnectionReset,
    }
}

#[test]
fn connections_share_the_store() {
    for model in MODELS {
        let server = Server::start(model);
        let clients: Vec<_> = (0..16u32)
            .map(|id| {
                let mut stream = server.connect();
                std::thread::spawn(move || {
                    let value = vec![id as u8; 100 * id as usize];
                    for round in 0..200 {
                        let set = build_set_request(round, &id.to_le_bytes(), &value, id);
                        let get = build_get_request(round, &id.to_le_bytes());
                        stream.write_all(&[set, get].concat()).unwrap();
                        assert_eq!(receive(&mut stream).0.status, Status::NoError);
                        let (header, body) = receive(&mut stream);
                        assert_eq!((header.status, header.opaque), (Status::NoError, round));
                        assert_eq!(body[..GET_FLAGS_EXTRAS_LEN], id.to_be_bytes());
                        assert_eq!(body[header.extras_len as usize..], value);
                    }
                })
            })
            .collect();
        for client in clients {
            client.join().unwrap();
        }
        let mut stream = server.connect();
        stream
            .write_all(&build_get_request(1, &3u32.to_le_bytes()))
            .unwrap();
        assert_eq!(receive(&mut stream).0.status, Status::NoError);
    }
}

#[test]
fn a_client_that_reads_late_gets_every_reply() {
    const REQUESTS: u32 = 200;
    for model in MODELS {
        let server = Server::start(model);
        let mut stream = server.connect();
        let value = vec![9u8; 200_000];
        stream
            .write_all(&build_set_request(0, b"key", &value, 0))
            .unwrap();
        assert_eq!(receive(&mut stream).0.status, Status::NoError);

        // The replies are 40 MB, more than the socket buffers hold.
        for id in 0..REQUESTS {
            stream.write_all(&build_get_request(id, b"key")).unwrap();
        }
        // Meanwhile the server still answers others.
        let mut other = server.connect();
        other.write_all(&build_noop_request(7)).unwrap();
        assert_eq!(receive(&mut other).0.opaque, 7);

        for id in 0..REQUESTS {
            let (header, body) = receive(&mut stream);
            assert_eq!((header.status, header.opaque), (Status::NoError, id));
            assert!(body.ends_with(&value));
        }
    }
}

#[test]
fn quit_closes_the_connection() {
    for model in MODELS {
        let server = Server::start(model);
        let mut stream = server.connect();
        stream.write_all(&build_quit_request(1)).unwrap();
        assert_eq!(receive(&mut stream).0.opaque, 1);
        assert!(is_closed(&mut stream));
    }
}

#[test]
fn connections_over_the_limit_are_closed() {
    for model in MODELS {
        let server = Server::start(&[model, &["--max-connections", "1"]].concat());
        let mut first = server.connect();
        first.write_all(&build_noop_request(1)).unwrap();
        receive(&mut first);
        assert!(is_closed(&mut server.connect()));
        drop(first);

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let mut stream = server.connect();
            // The server may already have closed the connection.
            let _ = stream.write_all(&build_noop_request(2));
            if !is_closed(&mut stream) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the closed connection still counts"
            );
        }
    }
}

#[test]
fn replies_carry_times_in_order() {
    for model in MODELS {
        for rx_ready in ["read", "kernel"] {
            let server = Server::start(&[model, &["--rx-ready", rx_ready]].concat());
            let mut stream = server.connect();
            stream.write_all(&build_noop_request(1)).unwrap();
            let (header, body) = receive(&mut stream);
            let times = response_timing_from_body(header, &body).unwrap();
            assert!(times.rx_ready_tsc > 0);
            assert!(times.rx_ready_tsc <= times.recv_done_tsc);
            assert!(times.recv_done_tsc <= times.exec_start_tsc);
            assert!(times.exec_start_tsc <= times.exec_end_tsc);
            assert!(times.exec_end_tsc <= times.reply_start_tsc);
        }
        let server = Server::start(&[model, &["--timing", "0"]].concat());
        let mut stream = server.connect();
        stream.write_all(&build_noop_request(1)).unwrap();
        assert_eq!(receive(&mut stream).0.extras_len, 0);
    }
}
