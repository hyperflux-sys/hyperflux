#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use hyperflux_fluxos::sync::Mutex;
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println, spawn_closure, time};
use memcached_common::loadgen::{
    DRAIN_RECORD_LEN, DrainHeader, DrainRecord, LoadgenConfig, connection_rate_spans,
    encode_drain_header, encode_drain_record, rate_for_elapsed_ns,
};
use memcached_common::protocol::{
    HEADER_LEN, ResponseHeader, ResponseTiming, Status, build_get_request, build_noop_request,
    build_set_request, response_timing_from_body,
};
use memcached_common::workload::{
    Operation, OperationGenerator, OperationKind, XorShift64, count_unsent_arrivals,
    default_zipf_theta, key_for_id, poisson_interval_ns, value_for_key, warmup_key_count,
};

hyperflux_fluxos::entry!(main);

const DRAIN_BACKLOG: u32 = 1;
const CONNECT_RETRY_SLEEP: Duration = Duration::from_millis(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const RECORD_CHUNK_CAPACITY: usize = 4096;

type RecordChunks = Vec<Vec<DrainRecord>>;
type ConnectionRecords = Vec<Option<RecordChunks>>;

#[derive(Clone, Copy)]
struct ClientResponse {
    opaque: u32,
    status: Status,
    bytes: u64,
    timing: Option<ResponseTiming>,
}

fn main() {
    let cfg = load_config();
    if cfg.pipeline_window != 1 {
        serial_println!(
            "memcached_loadgen_hyperflux: unsupported pipeline_window={} (only 1 is implemented)",
            cfg.pipeline_window
        );
        return;
    }

    serial_println!(
        "memcached_loadgen_hyperflux: server={}.{}.{}.{}:{} drain_port={} profile={} keyspace={} value_bytes={} connections={} rate_rps={} duration_ns={} seed={}",
        cfg.server_ip[0],
        cfg.server_ip[1],
        cfg.server_ip[2],
        cfg.server_ip[3],
        cfg.server_port,
        cfg.drain_port,
        cfg.profile.as_str(),
        cfg.keyspace,
        cfg.value_bytes,
        cfg.connections,
        cfg.rate_rps,
        cfg.effective_duration_ns(),
        cfg.seed
    );
    if !run_warmup(&cfg) {
        serial_println!("memcached_loadgen_hyperflux: warmup failed");
        return;
    }

    let cfg = Arc::new(cfg);
    let mut record_slots = Vec::with_capacity(cfg.connections);
    for _ in 0..cfg.connections {
        record_slots.push(None);
    }
    let records = Arc::new(Mutex::new(record_slots));
    let next_request_id = Arc::new(AtomicU64::new(1));
    let unsent_arrivals = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    // Connecting and setting up a generator take milliseconds: do both before the
    // clock starts.
    let mut connections = Vec::with_capacity(cfg.connections);
    for connection_idx in 0..cfg.connections {
        let Some(stream) = connect_server(&cfg) else {
            serial_println!(
                "memcached_loadgen_hyperflux: failed to establish load connection {}/{}",
                connection_idx + 1,
                cfg.connections
            );
            return;
        };
        let seed = cfg
            .seed
            .wrapping_add((connection_idx as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let op_gen = OperationGenerator::new(cfg.profile, cfg.keyspace, seed, default_zipf_theta());
        connections.push((stream, op_gen));
    }
    let started_at = time::Instant::now();

    for (connection_idx, (stream, op_gen)) in connections.into_iter().enumerate() {
        let cfg_t = cfg.clone();
        let records_t = records.clone();
        let next_request_id_t = next_request_id.clone();
        let unsent_arrivals_t = unsent_arrivals.clone();
        match spawn_closure(Box::new(move || {
            run_connection(
                connection_idx,
                stream,
                op_gen,
                cfg_t,
                records_t,
                next_request_id_t,
                unsent_arrivals_t,
                started_at,
            );
        })) {
            Ok(handle) => handles.push(handle),
            Err(e) => {
                serial_println!("memcached_loadgen_hyperflux: spawn failed: {:?}", e);
                return;
            }
        }
    }

    for handle in handles {
        handle.join();
    }
    let elapsed_ns = duration_ns(started_at.elapsed());

    let guard = records.lock();
    let record_count = total_record_count(&guard);
    serial_println!(
        "memcached_loadgen_hyperflux: measured records={} elapsed_ns={} waiting for drain on port {}",
        record_count,
        elapsed_ns,
        cfg.drain_port
    );
    drain_records(
        cfg.drain_port,
        &guard,
        elapsed_ns,
        unsent_arrivals.load(Ordering::Relaxed),
    );
}

fn load_config() -> LoadgenConfig {
    match read_attached_loadgen_cfg() {
        Some(cfg) => cfg,
        None => LoadgenConfig::default(),
    }
}

fn read_attached_loadgen_cfg() -> Option<LoadgenConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match memcached_common::loadgen::parse_loadgen_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!(
                "memcached_loadgen_hyperflux: ignoring invalid run.cfg: {}",
                e
            );
            None
        }
    }
}

fn run_warmup(cfg: &LoadgenConfig) -> bool {
    let Some(stream) = connect_server(cfg) else {
        return false;
    };
    let count = warmup_key_count(cfg.keyspace, cfg.warmup_ops);
    for i in 0..count {
        let key_id = i % cfg.keyspace;
        let key = key_for_id(key_id);
        let value = value_for_key(key_id, cfg.value_bytes, cfg.seed);
        let request = build_set_request(i as u32, &key, &value, 0);
        if !send_all(&stream, &request) {
            serial_println!(
                "memcached_loadgen_hyperflux: warmup send failed key_id={}",
                key_id
            );
            return false;
        }
        let Some(response) = read_response(&stream) else {
            serial_println!(
                "memcached_loadgen_hyperflux: warmup read failed key_id={}",
                key_id
            );
            return false;
        };
        if response.status != Status::NoError {
            serial_println!(
                "memcached_loadgen_hyperflux: warmup key_id={} status={}",
                key_id,
                response.status.as_str()
            );
            return false;
        }
    }

    let request = build_noop_request(0);
    send_all(&stream, &request) && read_response(&stream).is_some()
}

fn run_connection(
    connection_idx: usize,
    stream: TcpStream,
    mut op_gen: OperationGenerator,
    cfg: Arc<LoadgenConfig>,
    records: Arc<Mutex<ConnectionRecords>>,
    next_request_id: Arc<AtomicU64>,
    unsent_arrivals: Arc<AtomicU64>,
    started_at: time::Instant,
) {
    let mut rng = XorShift64::new(cfg.seed ^ connection_idx as u64 ^ 0xa5a5_5a5a);
    let mut local_records = RecordChunks::with_capacity(record_chunk_capacity_hint(&cfg));

    let spans = connection_rate_spans(&cfg);
    let mut unsent = vec![0u64; spans.len()];
    let mut next_send_ns = 0u64;
    loop {
        let elapsed_ns = duration_ns(started_at.elapsed());
        let Some(rate) = rate_for_elapsed_ns(&cfg, elapsed_ns) else {
            break;
        };
        next_send_ns = next_send_ns
            .saturating_add(poisson_interval_ns(rate / cfg.connections as f64, &mut rng));
        sleep_until_elapsed(started_at, next_send_ns);
        if duration_ns(started_at.elapsed()) >= cfg.effective_duration_ns() {
            // The request that this connection was about to send, if it was due.
            for (span, count) in spans.iter().zip(&mut unsent) {
                if span.measured && (span.start_ns..span.end_ns).contains(&next_send_ns) {
                    *count += 1;
                }
            }
            break;
        }

        let request_id = next_request_id.fetch_add(1, Ordering::Relaxed);
        let op = op_gen.next(request_id);
        push_record_chunked(
            &mut local_records,
            issue_request(&stream, &cfg, started_at, next_send_ns, op),
        );
    }
    count_unsent_arrivals(
        &spans,
        next_send_ns,
        cfg.effective_duration_ns(),
        &mut rng,
        &mut unsent,
    );
    unsent_arrivals.fetch_add(unsent.iter().sum(), Ordering::Relaxed);

    records.lock()[connection_idx] = Some(local_records);
}

fn issue_request(
    stream: &TcpStream,
    cfg: &LoadgenConfig,
    started_at: time::Instant,
    scheduled_ns: u64,
    op: Operation,
) -> DrainRecord {
    let request = operation_request(&op, cfg.value_bytes, cfg.seed);
    let submit_at = time::Instant::now();
    let wire_submit_at = time::Instant::now();
    if !send_all(stream, &request) {
        serial_println!(
            "memcached_loadgen_hyperflux: send failed request_id={}",
            op.request_id
        );
        return error_record(
            started_at,
            scheduled_ns,
            op,
            submit_at,
            wire_submit_at,
            Status::UnknownCommand,
        );
    }
    let Some(response) = read_response(stream) else {
        serial_println!(
            "memcached_loadgen_hyperflux: response failed request_id={}",
            op.request_id
        );
        return error_record(
            started_at,
            scheduled_ns,
            op,
            submit_at,
            wire_submit_at,
            Status::UnknownCommand,
        );
    };
    let complete_at = time::Instant::now();
    if response.opaque != op.request_id as u32 {
        serial_println!(
            "memcached_loadgen_hyperflux: opaque mismatch request_id={} got={}",
            op.request_id,
            response.opaque
        );
        return error_record(
            started_at,
            scheduled_ns,
            op,
            submit_at,
            wire_submit_at,
            Status::InvalidArguments,
        );
    }

    let timing = response.timing.unwrap_or_default();
    DrainRecord {
        request_id: op.request_id,
        op: op.kind,
        key_id: op.key_id,
        scheduled_ns,
        submit_ns: duration_ns(submit_at.duration_since(started_at)),
        wire_submit_ns: duration_ns(wire_submit_at.duration_since(started_at)),
        complete_ns: duration_ns(complete_at.duration_since(started_at)),
        rtt_ns: duration_ns(complete_at.duration_since(submit_at)),
        pipeline_wait_ns: duration_ns(wire_submit_at.duration_since(submit_at)),
        wire_rtt_ns: duration_ns(complete_at.duration_since(wire_submit_at)),
        server_recv_done_tsc: timing.recv_done_tsc,
        server_exec_start_tsc: timing.exec_start_tsc,
        server_exec_end_tsc: timing.exec_end_tsc,
        server_reply_start_tsc: timing.reply_start_tsc,
        server_rx_ready_tsc: timing.rx_ready_tsc,
        status: response.status,
        bytes: response.bytes,
    }
}

fn error_record(
    started_at: time::Instant,
    scheduled_ns: u64,
    op: Operation,
    submit_at: time::Instant,
    wire_submit_at: time::Instant,
    status: Status,
) -> DrainRecord {
    let complete_at = time::Instant::now();
    DrainRecord {
        request_id: op.request_id,
        op: op.kind,
        key_id: op.key_id,
        scheduled_ns,
        submit_ns: duration_ns(submit_at.duration_since(started_at)),
        wire_submit_ns: duration_ns(wire_submit_at.duration_since(started_at)),
        complete_ns: duration_ns(complete_at.duration_since(started_at)),
        rtt_ns: duration_ns(complete_at.duration_since(submit_at)),
        pipeline_wait_ns: duration_ns(wire_submit_at.duration_since(submit_at)),
        wire_rtt_ns: duration_ns(complete_at.duration_since(wire_submit_at)),
        server_recv_done_tsc: 0,
        server_exec_start_tsc: 0,
        server_exec_end_tsc: 0,
        server_reply_start_tsc: 0,
        server_rx_ready_tsc: 0,
        status,
        bytes: 0,
    }
}

fn operation_request(op: &Operation, value_bytes: usize, seed: u64) -> Vec<u8> {
    let opaque = op.request_id as u32;
    match op.kind {
        OperationKind::Get => {
            let key = key_for_id(op.key_id);
            build_get_request(opaque, &key)
        }
        OperationKind::Set => {
            let key = key_for_id(op.key_id);
            let value = value_for_key(op.key_id, value_bytes, seed);
            build_set_request(opaque, &key, &value, 0)
        }
        OperationKind::Noop => build_noop_request(opaque),
    }
}

fn read_response(stream: &TcpStream) -> Option<ClientResponse> {
    let mut header_bytes = [0u8; HEADER_LEN];
    if !recv_exact(stream, &mut header_bytes) {
        return None;
    }
    let header = match ResponseHeader::decode(&header_bytes) {
        Ok(header) => header,
        Err(e) => {
            serial_println!("memcached_loadgen_hyperflux: bad response header: {:?}", e);
            return None;
        }
    };
    let mut body = vec![0u8; header.total_body_len as usize];
    if !recv_exact(stream, &mut body) {
        return None;
    }
    let bytes = body.len().saturating_sub(header.extras_len as usize) as u64;
    Some(ClientResponse {
        opaque: header.opaque,
        status: header.status,
        bytes,
        timing: response_timing_from_body(header, &body),
    })
}

fn connect_server(cfg: &LoadgenConfig) -> Option<TcpStream> {
    let ip = cfg.server_ip;
    let addr = SocketAddrV4::new(Ipv4Addr::new(ip[0], ip[1], ip[2], ip[3]), cfg.server_port);
    let deadline = time::Instant::now().checked_add(CONNECT_TIMEOUT)?;
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => return Some(stream),
            Err(e) => {
                if time::Instant::now() >= deadline {
                    serial_println!("memcached_loadgen_hyperflux: connect failed: {:?}", e);
                    return None;
                }
                time::sleep(CONNECT_RETRY_SLEEP);
            }
        }
    }
}

fn drain_records(port: u16, records: &ConnectionRecords, elapsed_ns: u64, unsent_arrivals: u64) {
    let listener = match TcpListener::bind(port, DRAIN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("memcached_loadgen_hyperflux: drain bind failed: {:?}", e);
            return;
        }
    };
    let stream = match listener.accept() {
        Ok(stream) => stream,
        Err(e) => {
            serial_println!("memcached_loadgen_hyperflux: drain accept failed: {:?}", e);
            return;
        }
    };
    let header = encode_drain_header(DrainHeader {
        record_count: total_record_count(records).min(u32::MAX as usize) as u32,
        elapsed_ns,
        unsent_arrivals,
    });
    if !send_all(&stream, &header) {
        return;
    }
    let mut cursors = Vec::with_capacity(records.len());
    for _ in 0..records.len() {
        cursors.push(0usize);
    }
    let mut sent = 0usize;
    while sent < u32::MAX as usize {
        let Some((connection_idx, record)) = next_sorted_record(records, &cursors) else {
            break;
        };
        cursors[connection_idx] += 1;
        let encoded = encode_drain_record(record);
        if encoded.len() != DRAIN_RECORD_LEN || !send_all(&stream, &encoded) {
            return;
        }
        sent += 1;
    }
    serial_println!(
        "memcached_loadgen_hyperflux: drained records={}",
        total_record_count(records)
    );
}

fn push_record_chunked(chunks: &mut RecordChunks, record: DrainRecord) {
    if chunks
        .last()
        .map(|chunk| chunk.len() >= RECORD_CHUNK_CAPACITY)
        .unwrap_or(true)
    {
        chunks.push(Vec::with_capacity(RECORD_CHUNK_CAPACITY));
    }
    chunks.last_mut().expect("record chunk exists").push(record);
}

fn total_record_count(records: &ConnectionRecords) -> usize {
    records
        .iter()
        .filter_map(|chunks| chunks.as_ref())
        .map(|chunks| chunks.iter().map(Vec::len).sum::<usize>())
        .sum()
}

fn chunked_record_at(chunks: &RecordChunks, index: usize) -> Option<DrainRecord> {
    let chunk_idx = index / RECORD_CHUNK_CAPACITY;
    let record_idx = index % RECORD_CHUNK_CAPACITY;
    chunks.get(chunk_idx)?.get(record_idx).copied()
}

fn next_sorted_record(
    records: &ConnectionRecords,
    cursors: &[usize],
) -> Option<(usize, DrainRecord)> {
    let mut best: Option<(usize, DrainRecord)> = None;
    for (connection_idx, chunks) in records.iter().enumerate() {
        let Some(chunks) = chunks.as_ref() else {
            continue;
        };
        let Some(record) = chunked_record_at(chunks, cursors[connection_idx]) else {
            continue;
        };
        let replace = best
            .map(|(_, current)| {
                (record.submit_ns, record.request_id) < (current.submit_ns, current.request_id)
            })
            .unwrap_or(true);
        if replace {
            best = Some((connection_idx, record));
        }
    }
    best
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
                serial_println!("memcached_loadgen_hyperflux: recv failed: {:?}", e);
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
                serial_println!("memcached_loadgen_hyperflux: send failed: {:?}", e);
                return false;
            }
        }
    }
    true
}

fn sleep_until_elapsed(started_at: time::Instant, target_ns: u64) {
    let elapsed_ns = duration_ns(started_at.elapsed());
    if target_ns > elapsed_ns {
        time::sleep(Duration::from_nanos(target_ns - elapsed_ns));
    }
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

fn record_chunk_capacity_hint(cfg: &LoadgenConfig) -> usize {
    let seconds = cfg.effective_duration_ns() as f64 / 1_000_000_000.0;
    let per_connection = seconds * cfg.rate_rps / cfg.connections.max(1) as f64;
    let records = (per_connection * 1.25).min(1_000_000.0) as usize;
    records.div_ceil(RECORD_CHUNK_CAPACITY).max(1)
}
