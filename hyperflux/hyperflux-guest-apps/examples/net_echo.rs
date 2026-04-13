#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const ECHO_PORTS: [u16; 4] = [31999, 31989, 31979, 31969];

fn main() {
    serial_println!("net_echo: starting");

    let mut stream = None;
    for port in ECHO_PORTS {
        match TcpStream::connect(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), port)) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(_e) => {}
        }
    }
    let stream = match stream {
        Some(stream) => stream,
        None => {
            serial_println!("net_echo: connect failed");
            return;
        }
    };
    serial_println!("net_echo: connected");

    // Send PING
    match stream.send(b"PING") {
        Ok(n) => serial_println!("net_echo: sent {} bytes", n),
        Err(e) => {
            serial_println!("net_echo: send failed: {:?}", e);
            return;
        }
    }

    // Receive response
    let mut buf = [0u8; 64];
    match stream.recv(&mut buf) {
        Ok(n) => {
            let response = core::str::from_utf8(&buf[..n]).unwrap_or("<invalid utf8>");
            serial_println!("net_echo: sent PING, received: {}", response);
        }
        Err(e) => {
            serial_println!("net_echo: recv failed: {:?}", e);
        }
    }

    serial_println!("net_echo: done");
}
