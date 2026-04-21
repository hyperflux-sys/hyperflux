//! Integration test for FluxOS network layer.
//!
//! Verifies guest→VMM TCP data transfer via the `net_echo` guest app.

use std::any::Any;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

use hyperflux_vmm::VCpu;
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

const NET_ECHO_PORTS: &[u16] = &[31999, 31989, 31979, 31969];
const API_NET_CLIENT_WRAPPER_PORTS: &[u16] = &[32011, 32021, 32031, 32041];
const API_NET_CLIENT_RAW_PORTS: &[u16] = &[32012, 32022, 32032, 32042];
const API_NET_LISTENER_ACTIVE_PORTS: &[u16] = &[32114, 32124, 32134, 32144];
const API_NET_MULTI_A_PORTS: &[u16] = &[32051, 32061, 32071, 32081];
const API_NET_MULTI_B_PORTS: &[u16] = &[32052, 32062, 32072, 32082];
const LC_MICROSERVICE_SKELETON_PORTS: &[u16] = &[32201, 32211, 32221, 32231];

fn bind_first_available(ports: &[u16]) -> (TcpListener, u16) {
    for &port in ports {
        match TcpListener::bind(format!("127.0.0.1:{port}")) {
            Ok(listener) => {
                listener
                    .set_nonblocking(true)
                    .expect("Failed to set listener nonblocking");
                return (listener, port);
            }
            Err(_) => continue,
        }
    }
    panic!(
        "Failed to bind any candidate listener port from {:?}",
        ports
    );
}

fn accept_with_timeout(listener: &TcpListener, port: u16, timeout: Duration) -> TcpStream {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, peer)) => {
                info!(%peer, port, "Accepted connection");
                return stream;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() > deadline {
                    panic!("Timed out waiting for connection on port {port}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("Accept failed on port {port}: {e}"),
        }
    }
}

fn connect_any_with_timeout(ports: &[u16], timeout: Duration) -> (TcpStream, u16) {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        for &port in ports {
            let addr: SocketAddr = format!("127.0.0.1:{port}")
                .parse()
                .expect("loopback socket address should parse");
            if let Ok(stream) = TcpStream::connect(addr) {
                return (stream, port);
            }
        }

        if std::time::Instant::now() > deadline {
            panic!("Timed out connecting to any port in {:?}", ports);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn read_exact_with_timeout(stream: &mut TcpStream, expected: &[u8]) {
    let mut buf = vec![0u8; expected.len()];
    stream
        .read_exact(&mut buf)
        .expect("Failed to read expected bytes");
    assert_eq!(buf, expected, "Unexpected payload from peer");
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        (*msg).to_string()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn normalize_host_affinity() {
    VCpu::unpin().expect("failed to restore host thread affinity before net test");
}

fn spawn_task<T, F>(task: F) -> mpsc::Receiver<Result<T, String>>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        normalize_host_affinity();
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)).map_err(panic_message);
        let _ = tx.send(result);
    });
    rx
}

fn recv_task<T>(label: &str, rx: mpsc::Receiver<Result<T, String>>, timeout: Duration) -> T {
    match rx.recv_timeout(timeout) {
        Ok(Ok(value)) => value,
        Ok(Err(err)) => panic!("{label} panicked: {err}"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{label} timed out after {:?}", timeout)
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            panic!("{label} exited without reporting a result")
        }
    }
}

#[test]
fn test_guest_net_echo() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("net_echo") {
        Some(b) => b,
        None => {
            info!("net_echo binary not found, skipping test");
            return;
        }
    };

    let (listener, echo_port) = bind_first_available(NET_ECHO_PORTS);

    // Set a timeout on accept to prevent hangs if the guest never connects.
    listener
        .set_nonblocking(false)
        .expect("Failed to set blocking mode");

    // Run the guest app in a separate thread so we can accept connections.
    let vm_rx = spawn_task(move || run_app_all_active(&binary, 1));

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
                    panic!("Timed out waiting for guest to connect on port {echo_port}");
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
    let output = recv_task("guest net_echo VM", vm_rx, Duration::from_secs(10));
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

#[test]
fn test_api_net_client() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("api_net_client") {
        Some(b) => b,
        None => {
            info!("api_net_client binary not found, skipping test");
            return;
        }
    };

    let (wrapper_listener, wrapper_port) = bind_first_available(API_NET_CLIENT_WRAPPER_PORTS);
    let (raw_listener, raw_port) = bind_first_available(API_NET_CLIENT_RAW_PORTS);

    let wrapper_server = spawn_task(move || {
        let mut stream =
            accept_with_timeout(&wrapper_listener, wrapper_port, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for wrapper stream");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for wrapper stream");
        read_exact_with_timeout(&mut stream, b"PING");
        stream.write_all(b"PONG").expect("write wrapper response");
        stream.flush().expect("flush wrapper response");

        let mut eof = [0u8; 1];
        let n = stream.read(&mut eof).expect("read wrapper EOF");
        assert_eq!(n, 0, "guest should close the wrapper-side connection");
    });

    let raw_server = spawn_task(move || {
        let mut stream = accept_with_timeout(&raw_listener, raw_port, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for raw stream");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for raw stream");
        read_exact_with_timeout(&mut stream, b"RAW");
        stream.write_all(b"ACK").expect("write raw response");
        stream.flush().expect("flush raw response");

        let mut eof = [0u8; 1];
        let n = stream.read(&mut eof).expect("read raw EOF");
        assert_eq!(n, 0, "guest should close the raw connection");
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));
    let output = recv_task("api_net_client guest VM", guest_vm, Duration::from_secs(10));
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "api_net_client output"
    );

    recv_task(
        "wrapper host server",
        wrapper_server,
        Duration::from_secs(10),
    );
    recv_task("raw host server", raw_server, Duration::from_secs(10));

    assert!(
        output.serial_output.contains("api_net_client: success"),
        "Expected client success marker. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_api_net_listener() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("api_net_listener") {
        Some(b) => b,
        None => {
            info!("api_net_listener binary not found, skipping test");
            return;
        }
    };

    let host_client = spawn_task(move || {
        let (mut stream, _port) =
            connect_any_with_timeout(API_NET_LISTENER_ACTIVE_PORTS, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for listener client");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for listener client");

        stream.write_all(b"HELLO").expect("write HELLO to guest");
        stream.flush().expect("flush HELLO");
        read_exact_with_timeout(&mut stream, b"WORLD");

        stream
            .shutdown(Shutdown::Write)
            .expect("shutdown host write half after receiving WORLD");
        let mut eof = [0u8; 1];
        let n = stream.read(&mut eof).expect("read guest EOF");
        assert_eq!(n, 0, "guest should close the listener-side stream");
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));
    recv_task("listener host client", host_client, Duration::from_secs(10));
    let output = recv_task(
        "api_net_listener guest VM",
        guest_vm,
        Duration::from_secs(10),
    );
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "api_net_listener output"
    );
    assert!(
        output.serial_output.contains("api_net_listener: success"),
        "Expected listener success marker. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_api_net_multi_client_demuxes_two_connections() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("api_net_multi_client") {
        Some(b) => b,
        None => {
            info!("api_net_multi_client binary not found, skipping test");
            return;
        }
    };

    let (listener_a, port_a) = bind_first_available(API_NET_MULTI_A_PORTS);
    let (listener_b, port_b) = bind_first_available(API_NET_MULTI_B_PORTS);

    let server_a = spawn_task(move || {
        let mut stream = accept_with_timeout(&listener_a, port_a, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for stream A");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for stream A");
        read_exact_with_timeout(&mut stream, b"A1");
        std::thread::sleep(Duration::from_millis(50));
        stream.write_all(b"A-OK").expect("write A response");
        stream.flush().expect("flush A response");
        let mut eof = [0u8; 1];
        let n = stream.read(&mut eof).expect("read A EOF");
        assert_eq!(n, 0, "guest should close stream A");
    });

    let server_b = spawn_task(move || {
        let mut stream = accept_with_timeout(&listener_b, port_b, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for stream B");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for stream B");
        read_exact_with_timeout(&mut stream, b"B1");
        stream.write_all(b"B-OK").expect("write B response");
        stream.flush().expect("flush B response");
        let mut eof = [0u8; 1];
        let n = stream.read(&mut eof).expect("read B EOF");
        assert_eq!(n, 0, "guest should close stream B");
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));
    let output = recv_task(
        "api_net_multi_client guest VM",
        guest_vm,
        Duration::from_secs(10),
    );
    recv_task("multi server A", server_a, Duration::from_secs(10));
    recv_task("multi server B", server_b, Duration::from_secs(10));

    assert!(
        output.serial_output.contains("api_net_multi_client: success"),
        "Expected multi-client success marker. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn lc_microservice_skeleton_smoke() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_skeleton") {
        Some(b) => b,
        None => {
            info!("lc_microservice_skeleton binary not found, skipping test");
            return;
        }
    };

    const NUM_REQUESTS: usize = 3;
    const ITERATIONS: u32 = 10_000;

    let host_client = spawn_task(move || {
        let mut cycle_samples = Vec::with_capacity(NUM_REQUESTS);
        for i in 0..NUM_REQUESTS {
            let (mut stream, port) = connect_any_with_timeout(
                LC_MICROSERVICE_SKELETON_PORTS,
                Duration::from_secs(10),
            );
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("set_read_timeout for lc client");
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .expect("set_write_timeout for lc client");

            stream
                .write_all(&ITERATIONS.to_le_bytes())
                .expect("write iteration count");
            stream.flush().expect("flush iteration count");

            let mut reply = [0u8; 8];
            stream
                .read_exact(&mut reply)
                .expect("read cycle reply");
            let cycles = u64::from_le_bytes(reply);

            // Drain any trailing bytes (FIN from guest).
            let mut eof = [0u8; 1];
            let _ = stream.read(&mut eof);

            info!(request = i, port, cycles, "lc_microservice reply");
            cycle_samples.push(cycles);
        }
        cycle_samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task("lc_microservice host client", host_client, Duration::from_secs(30));
    let output = recv_task(
        "lc_microservice_skeleton guest VM",
        guest_vm,
        Duration::from_secs(30),
    );
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "lc_microservice_skeleton output"
    );

    assert_eq!(
        samples.len(),
        NUM_REQUESTS,
        "expected {} cycle samples, got {}",
        NUM_REQUESTS,
        samples.len()
    );
    for (i, cycles) in samples.iter().enumerate() {
        assert!(
            *cycles > 0,
            "sample {} had zero cycles (compute likely elided). Guest output: '{}'",
            i,
            output.serial_output
        );
        assert!(
            *cycles < 1_000_000_000,
            "sample {} had implausibly large cycle count {} for {} iterations. Guest output: '{}'",
            i,
            cycles,
            ITERATIONS,
            output.serial_output
        );
    }

    assert!(
        output
            .serial_output
            .contains("lc_microservice_skeleton: success"),
        "Expected success marker. Got: '{}'",
        output.serial_output
    );
}
