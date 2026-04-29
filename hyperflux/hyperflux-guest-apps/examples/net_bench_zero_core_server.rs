#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const DEFAULT_PORT: u16 = 34101;

fn env_u16(key: &str, default: u16) -> u16 {
    runtime::env_var(key)
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(default)
}

fn main() {
    let port = env_u16("HF_NET_BENCH_PORT", DEFAULT_PORT);
    serial_println!("net_bench_zero_core_server: starting");
    let listener = TcpListener::bind(port, 1).expect("net_bench_zero_core_server bind");
    serial_println!("net_bench_zero_core_server: listening");
    let stream = listener
        .accept()
        .expect("net_bench_zero_core_server accept");
    serial_println!("net_bench_zero_core_server: connected");
    let mut payload = [0u8; 1];
    let read = stream
        .recv(&mut payload)
        .expect("net_bench_zero_core_server recv");
    assert_eq!(read, 1);
    assert_eq!(payload[0], 0xa5);
    let written = stream
        .send(&[0x5a])
        .expect("net_bench_zero_core_server send");
    assert_eq!(written, 1);
    stream.close();
    listener.close();
    serial_println!("net_bench_zero_core_server: success");
}
