#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34007;

fn main() {
    serial_println!("packet_wait_pressure_server: starting");
    let listener = TcpListener::bind(PORT, 1).expect("packet_wait_pressure_server bind");
    serial_println!("packet_wait_pressure_server: listening");

    let handle = spawn_closure(Box::new(move || {
        let stream = listener
            .accept()
            .expect("packet_wait_pressure_server accept");
        serial_println!("packet_wait_pressure_server: connected");

        let mut buf = [0u8; 1];
        let n = stream
            .recv(&mut buf)
            .expect("packet_wait_pressure_server recv");
        assert_eq!(n, 1);
        assert_eq!(buf[0], 0x42);
        let written = stream
            .send(&[0x24])
            .expect("packet_wait_pressure_server send");
        assert_eq!(written, 1);

        stream.close();
        listener.close();
    }))
    .expect("packet_wait_pressure_server spawn accept worker");
    handle.join();
    serial_println!("packet_wait_pressure_server: success");
}
