#![no_std]
#![no_main]

use hyperflux_fluxos::net::{TcpListener, tcp_listen};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const BIND_ONLY_PORTS: [u16; 4] = [32113, 32123, 32133, 32143];
const ACTIVE_PORTS: [u16; 4] = [32114, 32124, 32134, 32144];

fn main() {
    let mut bind_only = None;
    for port in BIND_ONLY_PORTS {
        match TcpListener::bind(port, 1) {
            Ok(listener) => {
                bind_only = Some(listener);
                break;
            }
            Err(_) => {}
        }
    }
    let bind_only = bind_only.expect("TcpListener::bind should work");
    bind_only.close();

    let mut listener = None;
    for port in ACTIVE_PORTS {
        match tcp_listen(port, 1) {
            Ok(bound_listener) => {
                listener = Some(bound_listener);
                break;
            }
            Err(_) => {}
        }
    }
    let listener = listener.expect("tcp_listen should work");
    assert!(
        listener
            .try_accept()
            .expect("try_accept should not fail")
            .is_none(),
        "try_accept should report pending before a host client connects"
    );

    let stream = listener.accept().expect("accept should succeed");
    let mut buf = [0u8; 32];
    let received = stream.recv(&mut buf).expect("recv should succeed");
    assert_eq!(&buf[..received], b"HELLO");
    assert_eq!(
        stream.try_send(b"WORLD").expect("try_send should succeed"),
        Some(5)
    );
    stream.close();
    listener.close();

    serial_println!("api_net_listener: success");
}
