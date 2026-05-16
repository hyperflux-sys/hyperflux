//! Host-side binary protocol integration test for the HyperFlux-native memcached guest.
//!
//! The server is benchmark-oriented and normally runs forever. This test
//! validates the binary protocol path and treats guest termination as best-effort.

use std::any::Any;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_vmm::{VCpu, Vm, VmConfig, VmOutput};
use memcached_common::protocol::{
    HEADER_LEN, ResponseHeader, Status, build_delete_request, build_get_request,
    build_noop_request, build_quit_request, build_set_request,
};

const MEMCACHED_PORT: u16 = 11211;
const MEMCACHED_CONNECTIONS: usize = 4;
static MEMCACHED_TEST_LOCK: Mutex<()> = Mutex::new(());

fn acquire_test_lock() -> MutexGuard<'static, ()> {
    MEMCACHED_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn load_memcached_binary() -> Option<Vec<u8>> {
    if let Ok(path) = std::env::var("MEMCACHED_HYPERFLUX_PATH") {
        let path = PathBuf::from(path);
        if path.exists() {
            return fs::read(path).ok();
        }
        eprintln!(
            "MEMCACHED_HYPERFLUX_PATH={} not found, skipping",
            path.display()
        );
        return None;
    }

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("target/x86_64-unknown-none/release/memcached_hyperflux");
    if path.exists() {
        fs::read(path).ok()
    } else {
        eprintln!(
            "{} not found, skipping memcached integration test",
            path.display()
        );
        None
    }
}

fn port_is_available(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

fn normalize_host_affinity() {
    VCpu::unpin()
        .expect("failed to restore host thread affinity before memcached integration test");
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

fn spawn_task<T, F>(task: F) -> mpsc::Receiver<Result<T, String>>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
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
        Ok(Err(error)) => panic!("{label} panicked: {error}"),
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{label} timed out after {:?}", timeout),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            panic!("{label} exited without reporting a result")
        }
    }
}

fn connect_with_timeout(port: u16, timeout: Duration) -> Result<TcpStream, String> {
    let deadline = Instant::now() + timeout;
    let addr: SocketAddr = format!("127.0.0.1:{port}")
        .parse()
        .expect("loopback socket address should parse");
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => {
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .map_err(|e| format!("set read timeout: {e}"))?;
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .map_err(|e| format!("set write timeout: {e}"))?;
                stream.set_nodelay(true).ok();
                return Ok(stream);
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(10)),
            Err(e) => return Err(format!("connect to 127.0.0.1:{port} failed: {e}")),
        }
    }
}

fn request(stream: &mut TcpStream, bytes: &[u8]) -> Result<(ResponseHeader, Vec<u8>), String> {
    stream
        .write_all(bytes)
        .map_err(|e| format!("write request failed: {e}"))?;
    read_response(stream)
}

fn read_response(stream: &mut TcpStream) -> Result<(ResponseHeader, Vec<u8>), String> {
    let mut header_bytes = [0u8; HEADER_LEN];
    stream
        .read_exact(&mut header_bytes)
        .map_err(|e| format!("read response header failed: {e}"))?;
    let header = ResponseHeader::decode(&header_bytes)
        .map_err(|e| format!("decode response header failed: {e:?}"))?;
    let mut body = vec![0u8; header.total_body_len as usize];
    stream
        .read_exact(&mut body)
        .map_err(|e| format!("read response body failed: {e}"))?;
    Ok((header, body))
}

fn assert_status(header: &ResponseHeader, expected: Status) -> Result<(), String> {
    if header.status == expected {
        Ok(())
    } else {
        Err(format!(
            "unexpected status: got {} expected {}",
            header.status.as_str(),
            expected.as_str()
        ))
    }
}

fn assert_get_value(
    header: &ResponseHeader,
    body: &[u8],
    expected_value: &[u8],
) -> Result<(), String> {
    assert_status(header, Status::NoError)?;
    let extras_len = header.extras_len as usize;
    if body.len() < extras_len {
        return Err("GET response body shorter than extras".to_string());
    }
    let value = &body[extras_len..];
    if value == expected_value {
        Ok(())
    } else {
        Err(format!(
            "GET value mismatch: got {:?} expected {:?}",
            value, expected_value
        ))
    }
}

fn assert_get_value_is_one_of(
    header: &ResponseHeader,
    body: &[u8],
    expected_values: &[&[u8]],
) -> Result<(), String> {
    assert_status(header, Status::NoError)?;
    let extras_len = header.extras_len as usize;
    if body.len() < extras_len {
        return Err("GET response body shorter than extras".to_string());
    }
    let value = &body[extras_len..];
    if expected_values.iter().any(|expected| value == *expected) {
        Ok(())
    } else {
        Err(format!("GET value was not coherent: got {:?}", value))
    }
}

fn run_guest(binary: &[u8]) -> VmOutput {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x1000_0000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("failed to create memcached integration VM");
    let loaded = vm
        .load_elf(binary)
        .expect("failed to load memcached_hyperflux ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("failed to setup memcached integration vCPUs");
    vm.activate_on_core(0, 0);
    vm.run().expect("failed to run memcached integration VM")
}

fn run_host_client() -> Result<(), String> {
    thread::sleep(Duration::from_secs(1));
    let mut streams = Vec::with_capacity(MEMCACHED_CONNECTIONS);
    for _ in 0..MEMCACHED_CONNECTIONS {
        streams.push(connect_with_timeout(
            MEMCACHED_PORT,
            Duration::from_secs(60),
        )?);
    }

    let (header, _) = request(
        &mut streams[0],
        &build_set_request(1, b"alpha", b"one", 0xfeed),
    )?;
    assert_status(&header, Status::NoError)?;
    let (header, body) = request(&mut streams[0], &build_get_request(2, b"alpha"))?;
    assert_get_value(&header, &body, b"one")?;
    let (header, _) = request(&mut streams[0], &build_get_request(3, b"missing"))?;
    assert_status(&header, Status::KeyNotFound)?;
    let (header, _) = request(&mut streams[0], &build_noop_request(4))?;
    assert_status(&header, Status::NoError)?;
    let (header, _) = request(
        &mut streams[0],
        &build_set_request(5, b"alpha", b"two", 0xbeef),
    )?;
    assert_status(&header, Status::NoError)?;
    let (header, body) = request(&mut streams[0], &build_get_request(6, b"alpha"))?;
    assert_get_value(&header, &body, b"two")?;
    let (header, _) = request(&mut streams[0], &build_delete_request(7, b"alpha"))?;
    assert_status(&header, Status::NoError)?;
    let (header, _) = request(&mut streams[0], &build_get_request(8, b"alpha"))?;
    assert_status(&header, Status::KeyNotFound)?;

    streams[0]
        .write_all(&build_set_request(20, b"pipe", b"v", 0))
        .map_err(|e| format!("pipeline set write failed: {e}"))?;
    streams[0]
        .write_all(&build_get_request(21, b"pipe"))
        .map_err(|e| format!("pipeline get write failed: {e}"))?;
    let (header, _) = read_response(&mut streams[0])?;
    assert_status(&header, Status::NoError)?;
    let (header, body) = read_response(&mut streams[0])?;
    assert_get_value(&header, &body, b"v")?;

    for (idx, stream) in streams.iter_mut().enumerate().skip(1) {
        let key = format!("conn{idx}");
        let value = format!("value{idx}");
        let opaque = 10 + idx as u32;
        let (header, _) = request(
            stream,
            &build_set_request(opaque, key.as_bytes(), value.as_bytes(), 0),
        )?;
        assert_status(&header, Status::NoError)?;
        let (header, body) = request(stream, &build_get_request(opaque + 100, key.as_bytes()))?;
        assert_get_value(&header, &body, value.as_bytes())?;
    }

    let mut workers = Vec::new();
    for idx in 0..MEMCACHED_CONNECTIONS {
        workers.push(thread::spawn(move || -> Result<(), String> {
            normalize_host_affinity();
            let mut stream = connect_with_timeout(MEMCACHED_PORT, Duration::from_secs(10))?;
            let key = format!("parallel{idx}");
            let value = format!("value{idx}");
            let base = 2000 + idx as u32 * 100;
            let (header, _) = request(
                &mut stream,
                &build_set_request(base, key.as_bytes(), value.as_bytes(), 0),
            )?;
            assert_status(&header, Status::NoError)?;
            for iter in 0..32 {
                let (header, body) = request(
                    &mut stream,
                    &build_get_request(base + 1 + iter, key.as_bytes()),
                )?;
                assert_get_value(&header, &body, value.as_bytes())?;
            }
            let (header, _) = request(&mut stream, &build_quit_request(base + 99))?;
            assert_status(&header, Status::NoError)
        }));
    }
    for worker in workers {
        match worker.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(payload) => {
                return Err(format!(
                    "parallel client panicked: {}",
                    panic_message(payload)
                ));
            }
        }
    }

    let churn_key = b"churn";
    let short_value = b"short-value";
    let long_value = b"long-value-with-a-distinct-length-and-content";
    let (header, _) = request(
        &mut streams[0],
        &build_set_request(3000, churn_key, short_value, 0),
    )?;
    assert_status(&header, Status::NoError)?;

    let writer = thread::spawn(move || -> Result<(), String> {
        normalize_host_affinity();
        let mut stream = connect_with_timeout(MEMCACHED_PORT, Duration::from_secs(10))?;
        for iter in 0..64u32 {
            let value = if iter % 2 == 0 {
                long_value.as_slice()
            } else {
                short_value.as_slice()
            };
            let (header, _) = request(
                &mut stream,
                &build_set_request(3100 + iter * 2, churn_key, value, 0),
            )?;
            assert_status(&header, Status::NoError)?;
            if iter % 8 == 7 {
                let (header, _) = request(
                    &mut stream,
                    &build_delete_request(3100 + iter * 2 + 1, churn_key),
                )?;
                assert_status(&header, Status::NoError)?;
                let (header, _) = request(
                    &mut stream,
                    &build_set_request(3100 + iter * 2 + 2, churn_key, short_value, 0),
                )?;
                assert_status(&header, Status::NoError)?;
            }
        }
        let (header, _) = request(&mut stream, &build_quit_request(3999))?;
        assert_status(&header, Status::NoError)
    });

    let mut reader = connect_with_timeout(MEMCACHED_PORT, Duration::from_secs(10))?;
    for iter in 0..128u32 {
        let (header, body) = request(&mut reader, &build_get_request(4000 + iter, churn_key))?;
        match header.status {
            Status::NoError => {
                assert_get_value_is_one_of(&header, &body, &[short_value, long_value])?;
            }
            Status::KeyNotFound => {
                let extras_len = header.extras_len as usize;
                if body.len() != extras_len {
                    return Err(format!(
                        "GET miss returned value bytes: body_len={} extras_len={extras_len}",
                        body.len()
                    ));
                }
            }
            other => return Err(format!("unexpected churn GET status: {}", other.as_str())),
        }
    }
    match writer.join() {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return Err(error),
        Err(payload) => {
            return Err(format!("churn writer panicked: {}", panic_message(payload)));
        }
    }
    let (header, _) = request(&mut reader, &build_quit_request(4099))?;
    assert_status(&header, Status::NoError)?;

    for (idx, stream) in streams.iter_mut().enumerate() {
        let (header, _) = request(stream, &build_quit_request(1000 + idx as u32))?;
        assert_status(&header, Status::NoError)?;
    }
    Ok(())
}

#[test]
fn memcached_hyperflux_binary_protocol_integration() {
    let _lock = acquire_test_lock();
    normalize_host_affinity();

    let binary = match load_memcached_binary() {
        Some(binary) => binary,
        None => return,
    };
    if !port_is_available(MEMCACHED_PORT) {
        eprintln!("port {MEMCACHED_PORT} unavailable, skipping memcached integration test");
        return;
    }

    let host_client = spawn_task(run_host_client);
    let guest_vm = spawn_task({
        let binary = binary.clone();
        move || run_guest(&binary)
    });

    let host_result = recv_task(
        "memcached_hyperflux host client",
        host_client,
        Duration::from_secs(60),
    );
    host_result.unwrap_or_else(|error| panic!("{error}"));

    match guest_vm.recv_timeout(Duration::from_secs(2)) {
        Ok(Ok(output)) => {
            assert!(
                output
                    .serial_output
                    .contains("memcached_hyperflux: starting"),
                "expected memcached startup marker. Guest output: '{}'",
                output.serial_output
            );
            assert!(
                !output.serial_output.contains("bind failed"),
                "memcached bind failed. Guest output: '{}'",
                output.serial_output
            );
        }
        Ok(Err(error)) => panic!("memcached_hyperflux guest VM panicked: {error}"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            eprintln!("memcached guest stayed alive after protocol integration test");
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            panic!("memcached_hyperflux guest VM exited without reporting a result");
        }
    }
}
