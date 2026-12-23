use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use x264_common::{
    DEFAULT_FRAMES, DEFAULT_HEIGHT, DEFAULT_PORT, DEFAULT_QP, DEFAULT_SEARCH_RANGE, DEFAULT_WIDTH,
    EncodeReply, EncodeRequest, REPLY_LEN, REQUEST_LEN, build_request, parse_reply,
};

#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub addr: String,
    pub duration: Duration,
    pub connections: usize,
    pub width: u16,
    pub height: u16,
    pub frames: u16,
    pub qp: u8,
    pub search_range: u8,
    pub seed: u64,
    pub backend_label: String,
    pub out_dir: PathBuf,
    pub summary_json: Option<PathBuf>,
    pub telemetry_log: Option<PathBuf>,
    pub stop_flag: Option<Arc<AtomicBool>>,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            addr: format!("127.0.0.1:{DEFAULT_PORT}"),
            duration: Duration::from_secs(10),
            connections: 4,
            width: DEFAULT_WIDTH,
            height: DEFAULT_HEIGHT,
            frames: DEFAULT_FRAMES,
            qp: DEFAULT_QP,
            search_range: DEFAULT_SEARCH_RANGE,
            seed: 1,
            backend_label: "linux".to_string(),
            out_dir: PathBuf::from("results/x264"),
            summary_json: None,
            telemetry_log: None,
            stop_flag: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LatencyRecord {
    pub request_id: u64,
    pub connection_id: usize,
    pub submit_ns: u128,
    pub complete_ns: u128,
    pub submit_tsc: u64,
    pub complete_tsc: u64,
    pub exec_start_tsc: u64,
    pub exec_end_tsc: u64,
    pub reply_tsc: u64,
    pub rtt_ns: u64,
    pub server_exec_cycles: u64,
    pub encoded_bytes: u64,
    pub macroblocks: u64,
    pub checksum: u64,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub backend_label: String,
    pub addr: String,
    pub duration_s: f64,
    pub connections: usize,
    pub width: u16,
    pub height: u16,
    pub frames: u16,
    pub qp: u8,
    pub search_range: u8,
    pub seed: u64,
    pub successful_requests: u64,
    pub errors: u64,
    pub throughput_req_s: f64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub max_ns: u64,
    pub server_exec_p50_cycles: u64,
    pub server_exec_p99_cycles: u64,
    pub encoded_bytes_avg: u64,
}

pub fn run_closed_loop(cfg: &DriverConfig) -> Result<RunSummary, String> {
    let (summary, _) = run_closed_loop_with_records(cfg)?;
    Ok(summary)
}

pub fn run_closed_loop_with_records(
    cfg: &DriverConfig,
) -> Result<(RunSummary, Vec<LatencyRecord>), String> {
    validate_config(cfg)?;
    fs::create_dir_all(cfg.out_dir.join("raw"))
        .map_err(|e| format!("create {} failed: {e}", cfg.out_dir.display()))?;

    let run_start = Instant::now();
    let deadline = run_start + cfg.duration;
    let next_request_id = Arc::new(AtomicU64::new(1));
    let records = Arc::new(Mutex::new(Vec::new()));
    let errors = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::with_capacity(cfg.connections);

    for connection_id in 0..cfg.connections {
        let cfg_t = cfg.clone();
        let next_t = next_request_id.clone();
        let records_t = records.clone();
        let errors_t = errors.clone();
        handles.push(thread::spawn(move || {
            if let Err(e) = run_connection(
                connection_id,
                &cfg_t,
                run_start,
                deadline,
                next_t,
                records_t,
            ) {
                eprintln!("x264-driver: connection {connection_id} stopped: {e}");
                errors_t.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    for handle in handles {
        let _ = handle.join();
    }

    let mut records = Arc::try_unwrap(records)
        .map_err(|_| "records still shared after workers joined".to_string())?
        .into_inner()
        .map_err(|_| "records mutex poisoned".to_string())?;
    records.sort_by_key(|r| r.rtt_ns);
    let summary = summarize(
        cfg,
        run_start.elapsed(),
        &records,
        errors.load(Ordering::Relaxed),
    );
    write_outputs(cfg, &summary, &records)?;
    Ok((summary, records))
}

fn run_connection(
    connection_id: usize,
    cfg: &DriverConfig,
    run_start: Instant,
    deadline: Instant,
    next_request_id: Arc<AtomicU64>,
    records: Arc<Mutex<Vec<LatencyRecord>>>,
) -> Result<(), String> {
    let mut stream =
        TcpStream::connect(&cfg.addr).map_err(|e| format!("connect {} failed: {e}", cfg.addr))?;
    stream
        .set_nodelay(true)
        .map_err(|e| format!("set TCP_NODELAY failed: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set read timeout failed: {e}"))?;

    while Instant::now() < deadline && !should_stop(cfg) {
        let request_id = take_request_id(&next_request_id);
        let submit_tsc = timestamp_ticks();
        let req = EncodeRequest {
            request_id: request_id as u32,
            width: cfg.width,
            height: cfg.height,
            frames: cfg.frames,
            qp: cfg.qp,
            search_range: cfg.search_range,
            seed: cfg.seed ^ request_id,
            submit_tsc,
            flags: 0,
        };
        let submit = Instant::now();
        stream
            .write_all(&build_request(req))
            .map_err(|e| format!("request write failed: {e}"))?;
        let mut reply_buf = [0u8; REPLY_LEN];
        read_exact(&mut stream, &mut reply_buf).map_err(|e| format!("reply read failed: {e}"))?;
        let complete = Instant::now();
        let complete_tsc = timestamp_ticks();
        let reply = parse_reply(&reply_buf).map_err(|e| format!("parse reply failed: {e}"))?;
        validate_reply(request_id, reply)?;
        let rtt_ns = complete.duration_since(submit).as_nanos() as u64;
        records
            .lock()
            .map_err(|_| "records mutex poisoned".to_string())?
            .push(LatencyRecord {
                request_id,
                connection_id,
                submit_ns: submit.duration_since(run_start).as_nanos(),
                complete_ns: complete.duration_since(run_start).as_nanos(),
                submit_tsc,
                complete_tsc,
                exec_start_tsc: reply.exec_start_tsc,
                exec_end_tsc: reply.exec_end_tsc,
                reply_tsc: reply.reply_tsc,
                rtt_ns,
                server_exec_cycles: reply.exec_end_tsc.saturating_sub(reply.exec_start_tsc),
                encoded_bytes: reply.encoded_bytes,
                macroblocks: reply.macroblocks,
                checksum: reply.checksum,
            });
    }
    Ok(())
}

/// The server takes `SHUTDOWN_SENTINEL` as a request to close the connection,
/// so no encode request may carry it.
fn take_request_id(next: &AtomicU64) -> u64 {
    loop {
        let request_id = next.fetch_add(1, Ordering::Relaxed);
        if request_id as u32 != x264_common::SHUTDOWN_SENTINEL {
            return request_id;
        }
    }
}

fn should_stop(cfg: &DriverConfig) -> bool {
    cfg.stop_flag
        .as_ref()
        .is_some_and(|flag| flag.load(Ordering::Relaxed))
}

fn validate_reply(request_id: u64, reply: EncodeReply) -> Result<(), String> {
    if reply.request_id != request_id as u32 {
        return Err(format!(
            "reply request_id mismatch: got {}, expected {}",
            reply.request_id, request_id
        ));
    }
    if reply.status != 0 {
        return Err(format!("server returned status {}", reply.status));
    }
    if reply.macroblocks == 0 || reply.encoded_bytes == 0 {
        return Err("server returned empty encode result".to_string());
    }
    Ok(())
}

fn summarize(
    cfg: &DriverConfig,
    elapsed: Duration,
    records: &[LatencyRecord],
    errors: u64,
) -> RunSummary {
    let mut exec_cycles: Vec<u64> = records.iter().map(|r| r.server_exec_cycles).collect();
    exec_cycles.sort_unstable();
    let encoded_bytes_avg = if records.is_empty() {
        0
    } else {
        records.iter().map(|r| r.encoded_bytes).sum::<u64>() / records.len() as u64
    };
    RunSummary {
        backend_label: cfg.backend_label.clone(),
        addr: cfg.addr.clone(),
        duration_s: elapsed.as_secs_f64(),
        connections: cfg.connections,
        width: cfg.width,
        height: cfg.height,
        frames: cfg.frames,
        qp: cfg.qp,
        search_range: cfg.search_range,
        seed: cfg.seed,
        successful_requests: records.len() as u64,
        errors,
        throughput_req_s: if elapsed.as_secs_f64() > 0.0 {
            records.len() as f64 / elapsed.as_secs_f64()
        } else {
            0.0
        },
        p50_ns: percentile_records(records, 50.0),
        p95_ns: percentile_records(records, 95.0),
        p99_ns: percentile_records(records, 99.0),
        p999_ns: percentile_records(records, 99.9),
        max_ns: records.last().map(|r| r.rtt_ns).unwrap_or(0),
        server_exec_p50_cycles: percentile_values(&exec_cycles, 50.0),
        server_exec_p99_cycles: percentile_values(&exec_cycles, 99.0),
        encoded_bytes_avg,
    }
}

fn write_outputs(
    cfg: &DriverConfig,
    summary: &RunSummary,
    records: &[LatencyRecord],
) -> Result<(), String> {
    let raw_path = cfg.out_dir.join("raw/latencies.csv");
    let mut raw = File::create(&raw_path)
        .map_err(|e| format!("create {} failed: {e}", raw_path.display()))?;
    writeln!(
        raw,
        "request_id,connection_id,submit_ns,complete_ns,submit_tsc,complete_tsc,exec_start_tsc,exec_end_tsc,reply_tsc,rtt_ns,server_exec_cycles,encoded_bytes,macroblocks,checksum"
    )
    .map_err(|e| format!("write {} failed: {e}", raw_path.display()))?;
    for r in records {
        writeln!(
            raw,
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            r.request_id,
            r.connection_id,
            r.submit_ns,
            r.complete_ns,
            r.submit_tsc,
            r.complete_tsc,
            r.exec_start_tsc,
            r.exec_end_tsc,
            r.reply_tsc,
            r.rtt_ns,
            r.server_exec_cycles,
            r.encoded_bytes,
            r.macroblocks,
            r.checksum
        )
        .map_err(|e| format!("write {} failed: {e}", raw_path.display()))?;
    }

    let summary_path = cfg
        .summary_json
        .clone()
        .unwrap_or_else(|| cfg.out_dir.join("summary.json"));
    fs::write(&summary_path, summary_json(summary))
        .map_err(|e| format!("write {} failed: {e}", summary_path.display()))?;

    if let Some(path) = &cfg.telemetry_log {
        let mut f =
            File::create(path).map_err(|e| format!("create {} failed: {e}", path.display()))?;
        for r in records {
            writeln!(
                f,
                "{{\"workload\":\"x264_be\",\"request_id\":{},\"connection_id\":{},\"submit_ns\":{},\"complete_ns\":{},\"submit_tsc\":{},\"complete_tsc\":{},\"exec_start_tsc\":{},\"exec_end_tsc\":{},\"reply_tsc\":{},\"rtt_ns\":{},\"server_exec_cycles\":{},\"encoded_bytes\":{},\"macroblocks\":{},\"checksum\":{}}}",
                r.request_id,
                r.connection_id,
                r.submit_ns,
                r.complete_ns,
                r.submit_tsc,
                r.complete_tsc,
                r.exec_start_tsc,
                r.exec_end_tsc,
                r.reply_tsc,
                r.rtt_ns,
                r.server_exec_cycles,
                r.encoded_bytes,
                r.macroblocks,
                r.checksum
            )
            .map_err(|e| format!("write {} failed: {e}", path.display()))?;
        }
    }
    Ok(())
}

fn summary_json(s: &RunSummary) -> String {
    format!(
        "{{\n  \"backend_label\": \"{}\",\n  \"addr\": \"{}\",\n  \"duration_s\": {:.6},\n  \"connections\": {},\n  \"width\": {},\n  \"height\": {},\n  \"frames\": {},\n  \"qp\": {},\n  \"search_range\": {},\n  \"seed\": {},\n  \"successful_requests\": {},\n  \"errors\": {},\n  \"throughput_req_s\": {:.6},\n  \"p50_ns\": {},\n  \"p95_ns\": {},\n  \"p99_ns\": {},\n  \"p999_ns\": {},\n  \"max_ns\": {},\n  \"server_exec_p50_cycles\": {},\n  \"server_exec_p99_cycles\": {},\n  \"encoded_bytes_avg\": {}\n}}\n",
        json_escape(&s.backend_label),
        json_escape(&s.addr),
        s.duration_s,
        s.connections,
        s.width,
        s.height,
        s.frames,
        s.qp,
        s.search_range,
        s.seed,
        s.successful_requests,
        s.errors,
        s.throughput_req_s,
        s.p50_ns,
        s.p95_ns,
        s.p99_ns,
        s.p999_ns,
        s.max_ns,
        s.server_exec_p50_cycles,
        s.server_exec_p99_cycles,
        s.encoded_bytes_avg
    )
}

fn json_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn validate_config(cfg: &DriverConfig) -> Result<(), String> {
    if cfg.connections == 0 {
        return Err("--connections must be positive".to_string());
    }
    if cfg.duration.is_zero() {
        return Err("--duration-sec must be positive".to_string());
    }
    Ok(())
}

fn read_exact(stream: &mut TcpStream, buf: &mut [u8; REPLY_LEN]) -> std::io::Result<()> {
    let mut got = 0usize;
    while got < buf.len() {
        let n = stream.read(&mut buf[got..])?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short reply",
            ));
        }
        got += n;
    }
    Ok(())
}

fn percentile_records(records: &[LatencyRecord], p: f64) -> u64 {
    if records.is_empty() {
        return 0;
    }
    let idx = percentile_index(records.len(), p);
    records[idx].rtt_ns
}

fn percentile_values(values: &[u64], p: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    values[percentile_index(values.len(), p)]
}

fn percentile_index(len: usize, p: f64) -> usize {
    let rank = ((p / 100.0) * len as f64).ceil() as usize;
    rank.saturating_sub(1).min(len - 1)
}

#[inline]
fn timestamp_ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }
}

#[allow(dead_code)]
fn _request_len_guard() {
    let _ = REQUEST_LEN;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_ids_skip_the_shutdown_sentinel() {
        let sentinel = u64::from(x264_common::SHUTDOWN_SENTINEL);
        let next = AtomicU64::new(sentinel - 1);
        assert_eq!(take_request_id(&next), sentinel - 1);
        assert_eq!(take_request_id(&next), sentinel + 1);
    }
}
