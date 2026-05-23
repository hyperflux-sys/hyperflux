#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::experimental::{net as net_timing, read_tsc_serialized};
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println, spawn_closure};
mod concurrent_store;
use concurrent_store::{ConcurrentStore, StoreGet};
use memcached_common::protocol::ResponseTiming;
use memcached_common::protocol::{
    HEADER_LEN, Opcode, ProtocolError, Request, RequestHeader, Status, build_response,
    build_timed_get_response, build_timed_response, overwrite_response_timing, parse_request,
};
use memcached_common::store::{HASHPOWER_DEFAULT, ITEM_LOCK_POWER_DEFAULT, murmur3_32};
use memcached_common::{
    DEFAULT_CACHE_MB, DEFAULT_MAX_CONNECTIONS, DEFAULT_PORT, RunConfig, parse_run_cfg,
};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;

struct ServerState {
    store: ConcurrentStore,
}

impl ServerState {
    fn new(cfg: RunConfig) -> Self {
        let total_bytes = cfg.cache_mb.saturating_mul(1024 * 1024);
        Self {
            store: ConcurrentStore::new(total_bytes, cfg.hashpower, cfg.item_lock_power),
        }
    }
}

fn main() {
    let cfg = load_config();
    serial_println!(
        "memcached_hyperflux: starting port={} cache_mb={} hashpower={} item_lock_power={} max_connections={}",
        DEFAULT_PORT,
        cfg.cache_mb,
        cfg.hashpower,
        cfg.item_lock_power,
        cfg.max_connections
    );

    let state = Arc::new(ServerState::new(cfg));
    let listener = match TcpListener::bind(DEFAULT_PORT, LISTEN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("memcached_hyperflux: bind failed: {:?}", e);
            return;
        }
    };

    let mut handles = Vec::new();
    let mut accepted = 0usize;
    while accepted < cfg.max_connections {
        let stream = match listener.accept() {
            Ok(stream) => stream,
            Err(e) => {
                serial_println!("memcached_hyperflux: accept failed: {:?}", e);
                break;
            }
        };
        let state_for_conn = state.clone();
        match spawn_closure(Box::new(move || {
            serve_connection(stream, state_for_conn);
        })) {
            Ok(handle) => {
                handles.push(handle);
                accepted += 1;
            }
            Err(e) => {
                serial_println!("memcached_hyperflux: spawn failed: {:?}", e);
                break;
            }
        }
    }

    for handle in handles {
        handle.join();
    }
}

fn load_config() -> RunConfig {
    let mut cfg = read_attached_run_cfg().unwrap_or_else(RunConfig::default);
    cfg.cache_mb = cfg.cache_mb.max(1);
    if cfg.hashpower == 0 {
        cfg.hashpower = HASHPOWER_DEFAULT;
    }
    if cfg.item_lock_power == 0 || cfg.item_lock_power >= cfg.hashpower {
        cfg.item_lock_power = ITEM_LOCK_POWER_DEFAULT.min(cfg.hashpower.saturating_sub(1).max(1));
    }
    if cfg.cache_mb == 0 {
        cfg.cache_mb = DEFAULT_CACHE_MB;
    }
    if cfg.max_connections == 0 {
        cfg.max_connections = DEFAULT_MAX_CONNECTIONS;
    }
    cfg
}

fn read_attached_run_cfg() -> Option<RunConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match parse_run_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!("memcached_hyperflux: ignoring invalid run.cfg: {}", e);
            None
        }
    }
}

fn serve_connection(stream: TcpStream, state: Arc<ServerState>) {
    loop {
        let mut header_bytes = [0u8; HEADER_LEN];
        let mut rx_ready_tsc = net_timing::take_rx_ready_tsc(&stream).unwrap_or(0);
        if !recv_exact(&stream, &mut header_bytes) {
            return;
        }
        if rx_ready_tsc == 0 {
            rx_ready_tsc = net_timing::take_rx_ready_tsc(&stream).unwrap_or(0);
        }
        let header = match RequestHeader::decode(&header_bytes) {
            Ok(header) => header,
            Err(ProtocolError::BadMagic) => {
                return;
            }
            Err(_) => {
                let _ = send_all(
                    &stream,
                    &build_response(0, Status::InvalidArguments, 0, &[], &[], &[]),
                );
                return;
            }
        };

        let mut body = vec![0u8; header.total_body_len as usize];
        if !recv_exact(&stream, &mut body) {
            return;
        }
        if rx_ready_tsc == 0 {
            rx_ready_tsc = net_timing::take_rx_ready_tsc(&stream).unwrap_or(0);
        }
        let recv_done_tsc = read_tsc_serialized();

        let request = match parse_request(header, &body) {
            Ok(request) => request,
            Err(_) => {
                let rsp = build_response(
                    header.opcode,
                    Status::InvalidArguments,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                );
                let _ = send_all(&stream, &rsp);
                continue;
            }
        };

        let exec_start_tsc = read_tsc_serialized();
        match request {
            Request::Get { key } => {
                let hash = murmur3_32(key, 0);
                match state.store.get(key, hash) {
                    StoreGet::Hit { flags, value } => {
                        let exec_end_tsc = read_tsc_serialized();
                        let mut rsp = build_timed_get_response(
                            Status::NoError,
                            header.opaque,
                            flags,
                            value.as_ref(),
                            response_timing(
                                rx_ready_tsc,
                                recv_done_tsc,
                                exec_start_tsc,
                                exec_end_tsc,
                            ),
                        );
                        if !send_timed_response(
                            &stream,
                            &mut rsp,
                            rx_ready_tsc,
                            recv_done_tsc,
                            exec_start_tsc,
                            exec_end_tsc,
                        ) {
                            return;
                        }
                    }
                    StoreGet::Miss => {
                        let exec_end_tsc = read_tsc_serialized();
                        let mut rsp = build_timed_get_response(
                            Status::KeyNotFound,
                            header.opaque,
                            0,
                            &[],
                            response_timing(
                                rx_ready_tsc,
                                recv_done_tsc,
                                exec_start_tsc,
                                exec_end_tsc,
                            ),
                        );
                        if !send_timed_response(
                            &stream,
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
            Request::Set {
                key,
                value,
                flags,
                expiration,
            } => {
                let hash = murmur3_32(key, 0);
                let status = state.store.set(key, value, flags, expiration, hash);
                let exec_end_tsc = read_tsc_serialized();
                let mut rsp = build_timed_response(
                    header.opcode,
                    status,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                ) {
                    return;
                }
            }
            Request::Delete { key } => {
                let hash = murmur3_32(key, 0);
                let status = state.store.delete(key, hash);
                let exec_end_tsc = read_tsc_serialized();
                let mut rsp = build_timed_response(
                    Opcode::Delete as u8,
                    status,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &stream,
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
                let exec_end_tsc = read_tsc_serialized();
                let mut rsp = build_timed_response(
                    Opcode::Noop as u8,
                    Status::NoError,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &stream,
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
                let exec_end_tsc = read_tsc_serialized();
                let mut rsp = build_timed_response(
                    Opcode::Quit as u8,
                    Status::NoError,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                let _ = send_timed_response(
                    &stream,
                    &mut rsp,
                    rx_ready_tsc,
                    recv_done_tsc,
                    exec_start_tsc,
                    exec_end_tsc,
                );
                return;
            }
            Request::Unknown => {
                let exec_end_tsc = read_tsc_serialized();
                let mut rsp = build_timed_response(
                    header.opcode,
                    Status::UnknownCommand,
                    header.opaque,
                    response_timing(rx_ready_tsc, recv_done_tsc, exec_start_tsc, exec_end_tsc),
                );
                if !send_timed_response(
                    &stream,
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

fn recv_exact(stream: &TcpStream, mut buf: &mut [u8]) -> bool {
    while !buf.is_empty() {
        match stream.recv(buf) {
            Ok(0) => return false,
            Ok(n) => {
                let tmp = buf;
                buf = &mut tmp[n..];
            }
            Err(e) => {
                serial_println!("memcached_hyperflux: recv failed: {:?}", e);
                return false;
            }
        }
    }
    true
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

fn send_all(stream: &TcpStream, mut buf: &[u8]) -> bool {
    while !buf.is_empty() {
        match stream.send(buf) {
            Ok(0) => return false,
            Ok(n) => buf = &buf[n..],
            Err(e) => {
                serial_println!("memcached_hyperflux: send failed: {:?}", e);
                return false;
            }
        }
    }
    true
}

fn send_timed_response(
    stream: &TcpStream,
    response: &mut [u8],
    rx_ready_tsc: u64,
    recv_done_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
) -> bool {
    let reply_start_tsc = read_tsc_serialized();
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
    send_all(stream, response)
}
