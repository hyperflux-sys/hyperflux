//! eval/tpch shared types: wire-protocol parsers and TelemetrySink trait.
//!
//! Shared by the `tpch-driver` binary, the telemetry wiring,
//! and integration tests.
//!
//! ## Wire protocols
//!
//! ### Q1 (port 9091)
//! Request  (12 bytes LE): `u32 query_id` + `u64 submit_tsc`
//! Reply   (264 bytes LE): `u32 query_id` + `u64 submit_tsc` (echoed) +
//!                          `u64 exec_start_tsc` + `u64 exec_end_tsc` +
//!                          `u64 reply_tsc` + `u32 result_count` (=4) +
//!                          result_count × { u8 returnflag, u8 linestatus,
//!                            u16 _pad, u32 _pad2, u64×6 aggregates }
//!
//! ### Q6 (port 9092)
//! Request   (8 bytes LE): `u32 query_id` + `u32 _pad=0`
//! Reply    (48 bytes LE): `u64 submit_tsc` (guest TSC at accept) +
//!                          `u64 exec_start_tsc` + `u64 exec_end_tsc` +
//!                          `u64 reply_tsc` + `u64 result_lo` + `u64 result_hi`
//!
//! Shutdown sentinel for both queries: `query_id == 0xFFFF`.

pub mod reference;

use std::time::Duration;

// ── Parsed reply structures ───────────────────────────────────────────────────

/// Parsed reply from any TPC-H guest query.
#[derive(Debug, Clone)]
pub struct QueryReply {
    /// Query ID echoed from request (Q1 only; set to 0 for Q6 which does not
    /// echo it).
    pub query_id: u32,
    /// Symbolic target name from the scenario config (e.g. "q1", "q6").
    pub target: String,
    /// Wall-clock round-trip time measured by the driver around the TCP
    /// send→recv pair.
    pub rtt: Duration,
    /// Guest-side TSC when the guest accepted the TCP connection (Q6) or the
    /// host-supplied submit TSC echoed back (Q1).
    pub submit_tsc: u64,
    /// Guest-side TSC immediately before the query computation began.
    pub exec_start_tsc: u64,
    /// Guest-side TSC immediately after the query computation finished.
    pub exec_end_tsc: u64,
    /// Guest-side TSC immediately before the reply was sent over TCP.
    pub reply_tsc: u64,
    /// Query-specific result payload.
    pub payload: QueryPayload,
}

/// Query-specific result payload.
#[derive(Debug, Clone)]
pub enum QueryPayload {
    Q1(Vec<Q1Group>),
    Q6(u128),
}

/// One `(returnflag, linestatus)` aggregate group from a Q1 reply.
#[derive(Debug, Clone)]
pub struct Q1Group {
    pub returnflag: u8,
    pub linestatus: u8,
    /// Σ l_quantity (×100 scaled).
    pub sum_qty: u64,
    /// Σ l_extendedprice (×100 scaled).
    pub sum_base_price: u64,
    /// Σ l_extendedprice × (100 − l_discount); divide by 10 000 for real value.
    pub sum_disc_price: u64,
    /// Σ l_extendedprice × (100 − l_disc) × (100 + l_tax); ÷ 1 000 000.
    pub sum_charge: u64,
    /// Σ l_discount (×100 scaled).
    pub sum_disc: u64,
    pub count: u64,
}

// ── Reply parsers ─────────────────────────────────────────────────────────────

/// Parse a Q1 reply payload (must be exactly 264 bytes, little-endian).
///
/// Returns `None` if `buf.len() != 264`.
pub fn parse_q1_reply(buf: &[u8], target: &str, rtt: Duration) -> Option<QueryReply> {
    if buf.len() != 264 {
        return None;
    }

    let mut off = 0usize;

    // Inline little-endian read helpers. Bounds are guaranteed by the length
    // check above + deterministic offset arithmetic.
    macro_rules! r32 {
        () => {{
            let v = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap());
            off += 4;
            v
        }};
    }
    macro_rules! r64 {
        () => {{
            let v = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
            off += 8;
            v
        }};
    }

    let query_id = r32!(); // off=4
    let submit_tsc = r64!(); // off=12
    let exec_start_tsc = r64!(); // off=20
    let exec_end_tsc = r64!(); // off=28
    let reply_tsc = r64!(); // off=36
    let result_count = r32!(); // off=40

    let mut groups = Vec::with_capacity(result_count as usize);
    for _ in 0..result_count {
        // Layout per group: u8 returnflag + u8 linestatus + u16 _pad + u32 _pad2
        //                   + u64 × 6 aggregates  = 56 bytes.
        let returnflag = buf[off];
        let linestatus = buf[off + 1];
        off += 4; // skip returnflag, linestatus, u16 _pad
        off += 4; // skip u32 _pad2
        let sum_qty = r64!();
        let sum_base_price = r64!();
        let sum_disc_price = r64!();
        let sum_charge = r64!();
        let sum_disc = r64!();
        let count = r64!();
        groups.push(Q1Group {
            returnflag,
            linestatus,
            sum_qty,
            sum_base_price,
            sum_disc_price,
            sum_charge,
            sum_disc,
            count,
        });
    }
    // off = 40 + result_count × 56 = 40 + 4 × 56 = 264 ✓

    Some(QueryReply {
        query_id,
        target: target.to_string(),
        rtt,
        submit_tsc,
        exec_start_tsc,
        exec_end_tsc,
        reply_tsc,
        payload: QueryPayload::Q1(groups),
    })
}

/// Parse a Q6 reply payload (must be exactly 48 bytes, little-endian).
///
/// Q6 does not echo the host-side `query_id`; the field is set to 0.
/// `submit_tsc` is the guest's own TSC at accept time.
///
/// Returns `None` if `buf.len() != 48`.
pub fn parse_q6_reply(buf: &[u8], target: &str, rtt: Duration) -> Option<QueryReply> {
    if buf.len() != 48 {
        return None;
    }

    let r64 = |o: usize| -> u64 { u64::from_le_bytes(buf[o..o + 8].try_into().unwrap()) };

    let submit_tsc = r64(0);
    let exec_start_tsc = r64(8);
    let exec_end_tsc = r64(16);
    let reply_tsc = r64(24);
    let result_lo = r64(32);
    let result_hi = r64(40);
    let result = ((result_hi as u128) << 64) | (result_lo as u128);

    Some(QueryReply {
        query_id: 0, // Q6 protocol does not echo query_id
        target: target.to_string(),
        rtt,
        submit_tsc,
        exec_start_tsc,
        exec_end_tsc,
        reply_tsc,
        payload: QueryPayload::Q6(result),
    })
}

// ── TelemetrySink ─────────────────────────────────────────────────────────────

/// Callback trait for per-reply telemetry emission.
///
/// Called once per successfully parsed [`QueryReply`] from the driver loop.
/// Implementations MUST be `Send + Sync`; the driver may call `on_reply` from
/// multiple threads in future iterations.
///
/// Wired to `JsonlSink::emit_metric(&WorkloadMetric { … })` in
/// `hyperflux-common`.
pub trait TelemetrySink: Send + Sync {
    fn on_reply(&self, reply: &QueryReply);
}

/// No-op sink used when `--telemetry-log` is not supplied.
pub struct NullSink;

impl TelemetrySink for NullSink {
    #[inline]
    fn on_reply(&self, _reply: &QueryReply) {}
}

// ── WorkloadMetric ─────────────────────────────────────────────────────
//
// Mirrors `hyperflux-common::telemetry::WorkloadMetric` on the eval side.
// Uses serde derive (serde_json is available here) for the round-trip test.
// The NDJSON format is identical to what hyperflux-common's hand-rolled
// serializer produces so a single log file can contain both HarvestEvent and
// WorkloadMetric records.

/// Schema version for WorkloadMetric NDJSON records (must equal
/// `hyperflux_common::telemetry::WORKLOAD_METRIC_SCHEMA_VERSION`).
pub const WORKLOAD_METRIC_SCHEMA_VERSION: u32 = 1;

/// WorkloadMetric record as produced by the tpch-driver (eval side).
///
/// Serializes to/from the same NDJSON format as the hyperflux-common variant:
/// `{"kind":"workload_metric","schema_version":1,...}`.
///
/// Derives `serde::Serialize`/`Deserialize` so the round-trip test can
/// parse records back without a hand-rolled parser.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkloadMetric {
    /// Discriminator; always `"workload_metric"`.
    pub kind: String,
    /// Schema version; always [`WORKLOAD_METRIC_SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Host TSC (or 0 as a placeholder) sampled at emission time.
    pub rdtsc_at_emit: u64,
    /// Query target label (e.g. `"q1"`, `"q6"`).
    pub target: String,
    /// Query ID from the request (0 for Q6 which does not echo it).
    pub query_id: u32,
    /// Wall-clock round-trip latency in nanoseconds.
    pub rtt_ns: u64,
    /// Guest TSC at accept / echoed host submit_tsc.
    pub submit_tsc: u64,
    /// Guest TSC immediately before computation.
    pub exec_start_tsc: u64,
    /// Guest TSC immediately after computation.
    pub exec_end_tsc: u64,
    /// Guest TSC immediately before the reply was sent.
    pub reply_tsc: u64,
}

impl WorkloadMetric {
    /// Construct from a parsed query reply. `rdtsc_at_emit` is caller-supplied
    /// (0 is a valid placeholder when a host TSC primitive is unavailable).
    pub fn from_reply(reply: &QueryReply, rdtsc_at_emit: u64) -> Self {
        Self {
            kind: "workload_metric".to_string(),
            schema_version: WORKLOAD_METRIC_SCHEMA_VERSION,
            rdtsc_at_emit,
            target: reply.target.clone(),
            query_id: reply.query_id,
            rtt_ns: reply.rtt.as_nanos() as u64,
            submit_tsc: reply.submit_tsc,
            exec_start_tsc: reply.exec_start_tsc,
            exec_end_tsc: reply.exec_end_tsc,
            reply_tsc: reply.reply_tsc,
        }
    }
}

// ── WorkloadMetricFileSink ────────────────────────────────────────────────────

/// File-backed [`TelemetrySink`] that converts each [`QueryReply`] into a
/// `WorkloadMetric` NDJSON record and appends it to a log file.
///
/// Creates parent directories on construction; flushes per record.
/// Compatible with hyperflux-common's `JsonlSink` log format: both record types
/// use `"kind"` as the discriminator so they can coexist in one `.jsonl` file.
pub struct WorkloadMetricFileSink {
    inner: std::sync::Mutex<std::io::BufWriter<std::fs::File>>,
}

impl WorkloadMetricFileSink {
    /// Open (or create) the telemetry log at `path` in append mode.
    pub fn new<P: AsRef<std::path::Path>>(path: P) -> std::io::Result<Self> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)?;
        Ok(Self {
            inner: std::sync::Mutex::new(std::io::BufWriter::new(file)),
        })
    }
}

impl TelemetrySink for WorkloadMetricFileSink {
    fn on_reply(&self, reply: &QueryReply) {
        use std::io::Write as _;
        // rdtsc_at_emit: 0 as a placeholder (no host TSC API in this crate).
        let metric = WorkloadMetric::from_reply(reply, 0);
        let line = match serde_json::to_string(&metric) {
            Ok(mut s) => {
                s.push('\n');
                s
            }
            Err(e) => {
                eprintln!("WorkloadMetricFileSink: serialization error: {}", e);
                return;
            }
        };
        let mut guard = self
            .inner
            .lock()
            .expect("WorkloadMetricFileSink mutex poisoned");
        let _ = guard.write_all(line.as_bytes());
        let _ = guard.flush();
    }
}

// ── Mode B drain helpers ──────────────────────────────────────────────────────
//
// Extracted from `eval/tpch/src/bin/selfloop_driver.rs` so that the scenario
// adapter (`eval/scenarios/src/workloads/tpch.rs`) and the standalone
// `tpch-selfloop-driver` binary share one implementation.

/// One parsed `PerQueryMetric` record extracted from a Mode B drain packet.
///
/// Mirrors the guest's `tpch_common::PerQueryMetric` layout but on the host
/// side where it is deserialized from the binary TCP stream.
#[derive(Debug, Clone)]
pub struct DrainRecord {
    /// Sequential query index within the run (0-based).
    pub seq: u32,
    /// Guest TSC at the moment the query was submitted.
    pub submit_tsc: u64,
    /// Guest TSC immediately before the scan began.
    pub exec_start_tsc: u64,
    /// Guest TSC immediately after the scan returned.
    pub exec_end_tsc: u64,
}

/// Result of a complete Mode B drain operation (one guest self-loop run).
#[derive(Debug)]
pub struct DrainResult {
    /// `QUERY_KIND_Q1` (1) or `QUERY_KIND_Q6` (2).
    pub query_kind: u32,
    /// Total elapsed TSC ticks for the self-loop run.
    pub total_wall_tsc: u64,
    /// Per-query timing records in sequence order.
    pub records: Vec<DrainRecord>,
}

// Internal constants — mirror `tpch_common` and `selfloop_driver.rs`.
// Schema v2 adds a mandatory 1-byte host→guest `STOP_DRAIN_OPCODE`
// prefix sent before the guest writes the DrainHeader. See
// `tpch_common` on the guest side.
const SELFLOOP_DRAIN_MAGIC: &[u8] = b"SELFLOOP";
const SELFLOOP_DRAIN_SCHEMA_VERSION: u32 = 2;

/// Connect to `127.0.0.1:port` by polling every 50 ms until connected or
/// `timeout` elapses.
///
/// Returns `None` if no connection could be established within `timeout`.
pub fn connect_drain(port: u16, timeout: std::time::Duration) -> Option<std::net::TcpStream> {
    use std::net::SocketAddr;
    use std::time::Instant;

    let addr: SocketAddr = format!("127.0.0.1:{}", port)
        .parse()
        .expect("loopback addr");
    let deadline = Instant::now() + timeout;
    loop {
        match std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(50)) {
            Ok(s) => return Some(s),
            Err(_) => {}
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Parse a complete Mode B drain packet from an already-connected `TcpStream`.
///
/// Reads the 32-byte `DrainHeader`, verifies magic + schema version, then
/// reads `record_count × 32-byte PerQueryMetric` records.
///
/// Returns `Err(String)` on short read, bad magic, or unsupported schema.
pub fn read_drain(stream: &mut std::net::TcpStream) -> Result<DrainResult, String> {
    let mut hdr = [0u8; 32];
    if !drain_read_exact(stream, &mut hdr) {
        return Err("failed to read 32-byte drain header".into());
    }

    if &hdr[0..8] != SELFLOOP_DRAIN_MAGIC {
        return Err(format!("bad drain magic: {:?}", &hdr[0..8]));
    }
    let schema_version = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
    if schema_version != SELFLOOP_DRAIN_SCHEMA_VERSION {
        return Err(format!(
            "drain schema_version mismatch: expected {}, got {} (v1 guest binaries are not accepted by this host; rebuild the guest)",
            SELFLOOP_DRAIN_SCHEMA_VERSION, schema_version
        ));
    }
    let query_kind = u32::from_le_bytes(hdr[12..16].try_into().unwrap());
    let record_count = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
    // hdr[20..24] = _pad (ignored)
    let total_wall_tsc = u64::from_le_bytes(hdr[24..32].try_into().unwrap());

    let mut records = Vec::with_capacity(record_count as usize);
    for record_idx in 0..record_count {
        let mut rec = [0u8; 32];
        if !drain_read_exact(stream, &mut rec) {
            return Err(format!(
                "failed to read PerQueryMetric record {}/{}",
                record_idx, record_count
            ));
        }
        let seq = u32::from_le_bytes(rec[0..4].try_into().unwrap());
        // rec[4..8] = _pad (ignored)
        let submit_tsc = u64::from_le_bytes(rec[8..16].try_into().unwrap());
        let exec_start_tsc = u64::from_le_bytes(rec[16..24].try_into().unwrap());
        let exec_end_tsc = u64::from_le_bytes(rec[24..32].try_into().unwrap());
        records.push(DrainRecord {
            seq,
            submit_tsc,
            exec_start_tsc,
            exec_end_tsc,
        });
    }

    Ok(DrainResult {
        query_kind,
        total_wall_tsc,
        records,
    })
}

/// Read exactly `buf.len()` bytes from the stream. Returns `false` on EOF or error.
fn drain_read_exact(stream: &mut std::net::TcpStream, buf: &mut [u8]) -> bool {
    use std::io::Read;
    let mut got = 0;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) | Err(_) => return false,
            Ok(n) => got += n,
        }
    }
    true
}
