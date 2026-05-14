#![cfg(feature = "legacy-host-socket-tests")]

//! Host-side smoke test for `lc_microservice_pattern_c`.
//!
//! Pattern C uses exactly four persistent connections. Each connection
//! can pipeline requests, and the guest spawns one short-lived uThread
//! per request, so replies may be returned in completion order rather
//! than request order.

use std::collections::HashSet;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::{Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_vmm::{VCpu, Vm, VmConfig, VmOutput};
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary};

const LC_PATTERN_C_PORTS: &[u16] = &[32501, 32511, 32521, 32531];
const PATTERN_C_CONNECTIONS: usize = 4;
const PIPELINE_PER_CONNECTION: usize = 16;
const TEST_ITERATIONS: u32 = 1_000;
static LC_PATTERN_C_TEST_LOCK: Mutex<()> = Mutex::new(());

fn acquire_test_lock() -> MutexGuard<'static, ()> {
    LC_PATTERN_C_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn normalize_host_affinity() {
    VCpu::unpin().expect("failed to restore host thread affinity before pattern-c test");
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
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
        Ok(Err(msg)) => panic!("{label} panicked: {msg}"),
        Err(e) => panic!("{label} recv timeout: {e}"),
    }
}

fn run_pattern_c_app(binary: &[u8]) -> VmOutput {
    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x4000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("failed to create Pattern C VM");
    let loaded = vm.load_elf(binary).expect("failed to load Pattern C ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("failed to setup Pattern C vCPUs");
    for vcpu_id in 0..4 {
        vm.activate_on_core(vcpu_id, vcpu_id);
    }
    vm.run().expect("failed to run Pattern C VM")
}

fn connect_port_with_timeout(port: u16, timeout: Duration) -> TcpStream {
    let deadline = Instant::now() + timeout;
    let addr: SocketAddr = format!("127.0.0.1:{port}")
        .parse()
        .expect("loopback socket address should parse");
    loop {
        if let Ok(stream) = TcpStream::connect(addr) {
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set_read_timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(30)))
                .expect("set_write_timeout");
            return stream;
        }
        if Instant::now() > deadline {
            panic!("timed out connecting to 127.0.0.1:{port}");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn write_header(stream: &mut TcpStream, iterations: u32, request_id: u32) {
    let mut header = [0u8; 8];
    header[0..4].copy_from_slice(&iterations.to_le_bytes());
    header[4..8].copy_from_slice(&request_id.to_le_bytes());
    stream.write_all(&header).expect("write request header");
    stream.flush().expect("flush request header");
}

fn read_reply(stream: &mut TcpStream) -> Result<(u32, [u64; 5]), String> {
    let mut reply = [0u8; 48];
    stream
        .read_exact(&mut reply)
        .map_err(|e| format!("read pattern-c reply: {e}"))?;
    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let recv_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let worker_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());
    Ok((
        rid,
        [
            recv_tsc,
            worker_start_tsc,
            compute_start_tsc,
            compute_end_tsc,
            reply_done_tsc,
        ],
    ))
}

fn close_write_halves(streams: &mut [TcpStream]) {
    for stream in streams {
        let _ = stream.shutdown(Shutdown::Write);
    }
}

#[test]
fn lc_pattern_c_four_persistent_pipelined_smoke() {
    let _test_lock = acquire_test_lock();
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_c") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_c binary not found, skipping test");
            return;
        }
    };

    let host_client = spawn_task(move || -> Result<usize, String> {
        thread::sleep(Duration::from_millis(200));
        let streams: Vec<TcpStream> = LC_PATTERN_C_PORTS
            .iter()
            .copied()
            .map(|port| connect_port_with_timeout(port, Duration::from_secs(10)))
            .collect();

        let mut seen = HashSet::new();
        thread::scope(|scope| -> Result<(), String> {
            let mut handles = Vec::with_capacity(PATTERN_C_CONNECTIONS);
            for (conn_idx, mut stream) in streams.into_iter().enumerate() {
                handles.push(scope.spawn(move || -> Result<HashSet<u32>, String> {
                    for slot in 0..PIPELINE_PER_CONNECTION {
                        let request_id =
                            10_000 + (conn_idx * PIPELINE_PER_CONNECTION + slot) as u32;
                        write_header(&mut stream, TEST_ITERATIONS, request_id);
                    }

                    let mut conn_seen = HashSet::new();
                    for _ in 0..PIPELINE_PER_CONNECTION {
                        let (request_id, ts) = match read_reply(&mut stream) {
                            Ok(reply) => reply,
                            Err(error) => {
                                close_write_halves(core::slice::from_mut(&mut stream));
                                return Err(format!("conn {conn_idx}: {error}"));
                            }
                        };
                        if !conn_seen.insert(request_id) {
                            close_write_halves(core::slice::from_mut(&mut stream));
                            return Err(format!(
                                "duplicate Pattern C reply id {request_id} on conn {conn_idx}"
                            ));
                        }
                        if ts.contains(&0) {
                            close_write_halves(core::slice::from_mut(&mut stream));
                            return Err(format!(
                                "reply {request_id} has zero timing field: {ts:?}"
                            ));
                        }
                        if ts[3] < ts[2] {
                            close_write_halves(core::slice::from_mut(&mut stream));
                            return Err(format!(
                                "reply {request_id} compute_end_tsc precedes compute_start_tsc: {ts:?}"
                            ));
                        }
                    }

                    assert_eq!(conn_seen.len(), PIPELINE_PER_CONNECTION);
                    close_write_halves(core::slice::from_mut(&mut stream));
                    Ok(conn_seen)
                }));
            }

            for handle in handles {
                let conn_seen = handle
                    .join()
                    .map_err(|_| "pattern-c per-connection thread panicked".to_string())??;
                for request_id in conn_seen {
                    if !seen.insert(request_id) {
                        return Err(format!("duplicate global reply id {request_id}"));
                    }
                }
            }
            Ok(())
        })?;

        Ok(seen.len())
    });

    let guest_vm = spawn_task(move || run_pattern_c_app(&binary));

    let host_result = recv_task(
        "lc_pattern_c pipelined host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_c pipelined guest VM",
        guest_vm,
        Duration::from_secs(120),
    );

    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_c: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
    let replies = host_result
        .unwrap_or_else(|error| panic!("{error}. Guest output: '{}'", output.serial_output));
    assert_eq!(replies, PATTERN_C_CONNECTIONS * PIPELINE_PER_CONNECTION);
}
