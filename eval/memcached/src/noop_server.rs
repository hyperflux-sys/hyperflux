use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::OnceLock;
use std::thread;

use memcached_common::protocol::{
    HEADER_LEN, Opcode, ProtocolError, Request, RequestHeader, ResponseTiming, Status,
    build_response, build_timed_get_response, build_timed_response, overwrite_response_timing,
    parse_request,
};
use memcached_common::workload::value_for_key;
use memcached_common::{DEFAULT_SEED, DEFAULT_VALUE_BYTES};

#[derive(Debug, Clone)]
pub struct NoopServerConfig {
    pub addr: SocketAddr,
    pub max_connections: usize,
    pub value_bytes: usize,
    pub seed: u64,
}

impl Default for NoopServerConfig {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([0, 0, 0, 0], 11211)),
            max_connections: 4096,
            value_bytes: DEFAULT_VALUE_BYTES,
            seed: DEFAULT_SEED,
        }
    }
}

pub fn run_noop_server(cfg: NoopServerConfig) -> std::io::Result<()> {
    let listener = TcpListener::bind(cfg.addr)?;
    run_noop_server_on_listener(listener, cfg)
}

pub fn run_noop_server_on_listener(
    listener: TcpListener,
    cfg: NoopServerConfig,
) -> std::io::Result<()> {
    if cfg.max_connections == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "max_connections must be > 0",
        ));
    }
    let value = Arc::new(value_for_key(0, cfg.value_bytes, cfg.seed));
    let mut handles = Vec::with_capacity(cfg.max_connections.min(1024));
    let mut accepted = 0usize;
    while accepted < cfg.max_connections {
        let (stream, _peer) = listener.accept()?;
        stream.set_nodelay(true).ok();
        let value_for_conn = Arc::clone(&value);
        handles.push(thread::spawn(move || {
            serve_connection(stream, value_for_conn)
        }));
        accepted += 1;
    }
    for handle in handles {
        let _ = handle.join();
    }
    Ok(())
}

fn serve_connection(mut stream: TcpStream, value: Arc<Vec<u8>>) {
    loop {
        let mut header_bytes = [0u8; HEADER_LEN];
        if stream.read_exact(&mut header_bytes).is_err() {
            return;
        }
        let header = match RequestHeader::decode(&header_bytes) {
            Ok(header) => header,
            Err(ProtocolError::BadMagic) => return,
            Err(_) => {
                let _ = stream.write_all(&build_response(
                    0,
                    Status::InvalidArguments,
                    0,
                    &[],
                    &[],
                    &[],
                ));
                return;
            }
        };

        let mut body = vec![0u8; header.total_body_len as usize];
        if stream.read_exact(&mut body).is_err() {
            return;
        }
        let rx_ready_tsc = take_rx_ready_timestamp(&stream);
        let recv_done_tsc = read_timing_counter();
        let request = match parse_request(header, &body) {
            Ok(request) => request,
            Err(_) => {
                let exec_tsc = read_timing_counter();
                let mut rsp = build_timed_response(
                    header.opcode,
                    Status::InvalidArguments,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_tsc, exec_tsc),
                );
                let _ = send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_tsc,
                    exec_tsc,
                );
                continue;
            }
        };

        let exec_start_tsc = read_timing_counter();
        match request {
            Request::Get { .. } => {
                let exec_end_tsc = read_timing_counter();
                let mut rsp = build_timed_get_response(
                    Status::NoError,
                    header.opaque,
                    0,
                    value.as_ref(),
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                ) {
                    return;
                }
            }
            Request::Set { .. } | Request::Delete { .. } => {
                let exec_end_tsc = read_timing_counter();
                let mut rsp = build_timed_response(
                    header.opcode,
                    Status::NoError,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                ) {
                    return;
                }
            }
            Request::Noop => {
                let exec_end_tsc = read_timing_counter();
                let mut rsp = build_timed_response(
                    Opcode::Noop as u8,
                    Status::NoError,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                ) {
                    return;
                }
            }
            Request::Quit => {
                let exec_end_tsc = read_timing_counter();
                let mut rsp = build_timed_response(
                    Opcode::Quit as u8,
                    Status::NoError,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                let _ = send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                );
                return;
            }
            Request::Unknown => {
                let exec_end_tsc = read_timing_counter();
                let mut rsp = build_timed_response(
                    header.opcode,
                    Status::UnknownCommand,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &mut stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                ) {
                    return;
                }
            }
        }
    }
}

fn response_timing(
    rx_ready_tsc: u64,
    recv_done_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
) -> ResponseTiming {
    ResponseTiming {
        rx_ready_tsc,
        recv_done_tsc,
        exec_start_tsc,
        exec_end_tsc,
        reply_start_tsc: 0,
    }
}

fn send_timed_response(
    stream: &mut TcpStream,
    response: &mut [u8],
    rx_ready_tsc: u64,
    recv_done_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
) -> bool {
    let reply_start_tsc = read_timing_counter();
    let _ = overwrite_response_timing(
        response,
        ResponseTiming {
            rx_ready_tsc,
            recv_done_tsc,
            exec_start_tsc,
            exec_end_tsc,
            reply_start_tsc,
        },
    );
    stream.write_all(response).is_ok()
}

fn timing_ns_mode() -> bool {
    static MODE: OnceLock<bool> = OnceLock::new();
    *MODE.get_or_init(|| {
        std::env::var("MEMCACHED_NOOP_TIMING_NS")
            .map(|v| {
                let v = v.trim();
                !(v.is_empty()
                    || v == "0"
                    || v.eq_ignore_ascii_case("false")
                    || v.eq_ignore_ascii_case("no"))
            })
            .unwrap_or(false)
    })
}

fn read_timing_counter() -> u64 {
    if timing_ns_mode() {
        return read_realtime_ns();
    }
    read_tsc()
}

fn read_realtime_ns() -> u64 {
    #[cfg(target_os = "linux")]
    {
        linux_realtime_ns().unwrap_or(0)
    }

    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

fn take_rx_ready_timestamp(stream: &TcpStream) -> u64 {
    if !timing_ns_mode() {
        return 0;
    }

    #[cfg(target_os = "linux")]
    {
        linux_socket_timestamp_ns(stream).unwrap_or_else(|| read_realtime_ns())
    }

    #[cfg(not(target_os = "linux"))]
    {
        read_realtime_ns()
    }
}

#[cfg(target_os = "linux")]
fn linux_realtime_ns() -> Option<u64> {
    let mut ts = LinuxTimespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes to the provided valid timespec pointer.
    let rc = unsafe { clock_gettime(CLOCK_REALTIME, &mut ts as *mut LinuxTimespec) };
    if rc == 0 {
        Some((ts.tv_sec as u64).saturating_mul(1_000_000_000) + ts.tv_nsec as u64)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn linux_socket_timestamp_ns(stream: &TcpStream) -> Option<u64> {
    let mut ts = LinuxTimespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ioctl writes a timespec for SIOCGSTAMPNS when the fd is a socket.
    let rc = unsafe {
        ioctl(
            stream.as_raw_fd(),
            SIOCGSTAMPNS,
            &mut ts as *mut LinuxTimespec,
        )
    };
    if rc == 0 {
        Some((ts.tv_sec as u64).saturating_mul(1_000_000_000) + ts.tv_nsec as u64)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct LinuxTimespec {
    tv_sec: i64,
    tv_nsec: i64,
}

#[cfg(target_os = "linux")]
const CLOCK_REALTIME: i32 = 0;

#[cfg(target_os = "linux")]
const SIOCGSTAMPNS: u64 = 0x8907;

#[cfg(target_os = "linux")]
unsafe extern "C" {
    fn clock_gettime(clockid: i32, tp: *mut LinuxTimespec) -> i32;
    fn ioctl(fd: i32, request: u64, ...) -> i32;
}

#[cfg(target_arch = "x86_64")]
fn read_tsc() -> u64 {
    // SAFETY: reading the timestamp counter has no memory safety preconditions.
    unsafe { std::arch::x86_64::_rdtsc() }
}

#[cfg(target_arch = "x86")]
fn read_tsc() -> u64 {
    // SAFETY: reading the timestamp counter has no memory safety preconditions.
    unsafe { std::arch::x86::_rdtsc() as u64 }
}

#[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
fn read_tsc() -> u64 {
    0
}
