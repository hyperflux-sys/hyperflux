//! Integration test for FluxOS network layer.
//!
//! Verifies guest→VMM TCP data transfer via the `net_echo` guest app.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

/// Port hardcoded in the `net_echo` guest app.
const NET_ECHO_PORT: u16 = 19999;

#[test]
fn test_guest_net_echo() {
    init_tracing();

    let binary = match load_guest_app_binary("net_echo") {
        Some(b) => b,
        None => {
            info!("net_echo binary not found, skipping test");
            return;
        }
    };

    // Bind TCP listener on the well-known port before launching the VM.
    // Use SO_REUSEADDR to handle rapid test re-runs.
    let listener = TcpListener::bind(format!("127.0.0.1:{NET_ECHO_PORT}"))
        .expect("Failed to bind net_echo listener");

    // Set a timeout on accept to prevent hangs if the guest never connects.
    listener
        .set_nonblocking(false)
        .expect("Failed to set blocking mode");

    // Run the guest app in a separate thread so we can accept connections.
    let vm_thread = std::thread::spawn(move || run_app_all_active(&binary, 1));

    // Accept with timeout — give the VM up to 10 seconds to connect.
    listener
        .set_nonblocking(false)
        .expect("Failed to set blocking");
    let accept_deadline = std::time::Instant::now() + Duration::from_secs(10);
    listener
        .set_nonblocking(true)
        .expect("Failed to set non-blocking");

    let mut stream = loop {
        match listener.accept() {
            Ok((stream, peer)) => {
                info!(%peer, "Accepted connection from guest");
                break stream;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() > accept_deadline {
                    panic!("Timed out waiting for guest to connect on port {NET_ECHO_PORT}");
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => panic!("Accept failed: {e}"),
        }
    };

    // Read PING from guest
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut buf = [0u8; 64];
    let n = stream
        .read(&mut buf)
        .expect("Failed to read from guest stream");
    let received = std::str::from_utf8(&buf[..n]).unwrap_or("<invalid>");
    info!(received, "Received from guest");

    // Only attempt the response if the guest sent application data.
    if received == "PING" {
        stream.write_all(b"PONG").expect("Failed to write PONG");
        stream.flush().expect("Failed to flush");
        info!("Sent PONG to guest");
    }
    drop(stream);

    // Wait for VM to finish
    let output = vm_thread.join().expect("VM thread panicked");
    info!(
        serial = %output.serial_output.replace('\n', "\\n"),
        "VM serial output"
    );

    assert_eq!(
        received, "PING",
        "Expected 'PING' from guest, got '{received}'. Guest output: '{}'",
        output.serial_output
    );
    assert!(
        output
            .serial_output
            .contains("net_echo: sent PING, received: PONG"),
        "Serial output should contain echo result. Got: '{}'",
        output.serial_output
    );
}
