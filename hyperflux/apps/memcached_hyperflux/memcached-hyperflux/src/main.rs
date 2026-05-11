#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::Mutex;
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println, spawn_closure};
use memcached_common::protocol::{
    HEADER_LEN, Opcode, ProtocolError, Request, RequestHeader, Status, build_get_response,
    build_response, parse_request,
};
use memcached_common::store::{MemcacheStore, murmur3_32};
use memcached_common::{
    DEFAULT_CACHE_MB, DEFAULT_MAX_CONNECTIONS, DEFAULT_PORT, RunConfig, parse_run_cfg,
};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;
const DEFAULT_BUCKETS_PER_SHARD: usize = 4096;

struct ServerState {
    shards: Vec<Mutex<MemcacheStore>>,
}

impl ServerState {
    fn new(cfg: RunConfig) -> Self {
        let shard_count = cfg.shards.max(1);
        let total_bytes = cfg.cache_mb.saturating_mul(1024 * 1024);
        let shard_bytes = (total_bytes / shard_count).max(1024 * 1024);
        let mut shards = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            shards.push(Mutex::new(MemcacheStore::new(
                shard_bytes,
                cfg.buckets_per_shard.max(1),
            )));
        }
        Self { shards }
    }

    fn shard_for(&self, hash: u32) -> &Mutex<MemcacheStore> {
        let idx = hash as usize % self.shards.len();
        &self.shards[idx]
    }
}

fn main() {
    let cfg = load_config();
    serial_println!(
        "memcached_hyperflux: starting port={} cache_mb={} shards={} buckets_per_shard={} max_connections={}",
        DEFAULT_PORT,
        cfg.cache_mb,
        cfg.shards,
        cfg.buckets_per_shard,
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
    cfg.shards = cfg.shards.max(runtime::configured_vcpus().max(1));
    if cfg.buckets_per_shard == 0 {
        cfg.buckets_per_shard = DEFAULT_BUCKETS_PER_SHARD;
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
        if !recv_exact(&stream, &mut header_bytes) {
            return;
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

        match request {
            Request::Get { key } => {
                let hash = murmur3_32(key, 0);
                let mut shard = state.shard_for(hash).lock();
                let got = shard.get(key, hash);
                let rsp = build_get_response(got.status, header.opaque, got.flags, &got.value);
                drop(shard);
                if !send_all(&stream, &rsp) {
                    return;
                }
            }
            Request::Set {
                key,
                value,
                flags,
                expiration,
            } => {
                let hash = murmur3_32(key, 0);
                let mut shard = state.shard_for(hash).lock();
                let status = shard.set(key, value, flags, expiration, hash);
                drop(shard);
                let rsp = build_response(header.opcode, status, header.opaque, &[], &[], &[]);
                if !send_all(&stream, &rsp) {
                    return;
                }
            }
            Request::Delete { key } => {
                let hash = murmur3_32(key, 0);
                let mut shard = state.shard_for(hash).lock();
                let status = shard.delete(key, hash);
                drop(shard);
                let rsp =
                    build_response(Opcode::Delete as u8, status, header.opaque, &[], &[], &[]);
                if !send_all(&stream, &rsp) {
                    return;
                }
            }
            Request::Noop => {
                let rsp = build_response(
                    Opcode::Noop as u8,
                    Status::NoError,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                );
                if !send_all(&stream, &rsp) {
                    return;
                }
            }
            Request::Quit => {
                let rsp = build_response(
                    Opcode::Quit as u8,
                    Status::NoError,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                );
                let _ = send_all(&stream, &rsp);
                return;
            }
            Request::Unknown => {
                let rsp = build_response(
                    header.opcode,
                    Status::UnknownCommand,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                );
                if !send_all(&stream, &rsp) {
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
