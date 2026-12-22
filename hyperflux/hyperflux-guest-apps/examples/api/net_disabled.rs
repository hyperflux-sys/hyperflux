//! Without networking, connecting and listening fail at once.

#![no_std]
#![no_main]

use hyperflux_common::NetError;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, tcp_connect, tcp_listen};
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

fn main() {
    assert_eq!(
        tcp_connect(SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 1), 80)).err(),
        Some(NetError::NetworkUnreachable)
    );
    assert_eq!(tcp_listen(80, 1).err(), Some(NetError::NetworkUnreachable));
    serial_println!("api_net_disabled: success");
}
