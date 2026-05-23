use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::Duration;

use eval_memcached::client::MemcachedClient;
use eval_memcached::noop_server::{NoopServerConfig, run_noop_server_on_listener};
use memcached_common::protocol::Status;

#[test]
fn noop_server_speaks_timed_binary_protocol() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind noop listener");
    let addr = listener.local_addr().expect("noop listener addr");
    let server = thread::spawn(move || {
        run_noop_server_on_listener(
            listener,
            NoopServerConfig {
                addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                max_connections: 1,
                value_bytes: 96,
                seed: 7,
            },
        )
        .expect("noop server run");
    });

    let mut client =
        MemcachedClient::connect(&addr.to_string(), Duration::from_secs(5)).expect("connect noop");
    let set = client
        .set(1, b"user0000000000000001", b"ignored", 0xdead_beef)
        .expect("set");
    assert_eq!(set.status, Status::NoError);
    assert!(set.server_timing.is_some());

    let get = client.get(2, b"any-key").expect("get");
    assert_eq!(get.status, Status::NoError);
    assert_eq!(get.value.len(), 96);
    assert!(get.server_timing.is_some());

    let noop = client.noop(3).expect("noop");
    assert_eq!(noop.status, Status::NoError);
    assert!(noop.server_timing.is_some());

    let quit = client.quit(4).expect("quit");
    assert_eq!(quit.status, Status::NoError);
    server.join().expect("noop server thread");
}
