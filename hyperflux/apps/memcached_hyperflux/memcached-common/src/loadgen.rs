use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;

use crate::protocol::Status;
use crate::workload::{OperationKind, RateSpan, WorkloadProfile};
use crate::{DEFAULT_CACHE_MB, DEFAULT_KEYSPACE, DEFAULT_SEED, DEFAULT_VALUE_BYTES};

pub const DEFAULT_SERVER_IP: [u8; 4] = [10, 77, 0, 40];
pub const DEFAULT_LOADGEN_IP: [u8; 4] = [10, 77, 0, 41];
pub const DEFAULT_DRAIN_PORT: u16 = 11212;
pub const DEFAULT_CONNECTIONS: usize = 16;
pub const DEFAULT_RATE_RPS: f64 = 64_000.0;
pub const DEFAULT_DURATION_NS: u64 = 10_000_000_000;

pub const DRAIN_MAGIC: [u8; 8] = *b"HFMCLOAD";
pub const DRAIN_SCHEMA_VERSION: u32 = 2;
pub const DRAIN_HEADER_LEN: usize = 32;
pub const DRAIN_RECORD_LEN: usize = 128;

#[derive(Debug, Clone, PartialEq)]
pub struct LoadgenRatePhase {
    pub name: String,
    pub duration_ns: u64,
    pub rate_rps: f64,
    pub measured: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LoadgenConfig {
    pub server_ip: [u8; 4],
    pub server_port: u16,
    pub drain_port: u16,
    pub profile: WorkloadProfile,
    pub keyspace: u64,
    pub value_bytes: usize,
    pub cache_mb: usize,
    pub connections: usize,
    pub pipeline_window: usize,
    pub rate_rps: f64,
    pub rate_phases: Vec<LoadgenRatePhase>,
    pub duration_ns: u64,
    pub warmup_ops: u64,
    pub seed: u64,
}

impl Default for LoadgenConfig {
    fn default() -> Self {
        Self {
            server_ip: DEFAULT_SERVER_IP,
            server_port: crate::DEFAULT_PORT,
            drain_port: DEFAULT_DRAIN_PORT,
            profile: WorkloadProfile::YcsbB,
            keyspace: DEFAULT_KEYSPACE,
            value_bytes: DEFAULT_VALUE_BYTES,
            cache_mb: DEFAULT_CACHE_MB,
            connections: DEFAULT_CONNECTIONS,
            pipeline_window: 1,
            rate_rps: DEFAULT_RATE_RPS,
            rate_phases: Vec::new(),
            duration_ns: DEFAULT_DURATION_NS,
            warmup_ops: 0,
            seed: DEFAULT_SEED,
        }
    }
}

impl LoadgenConfig {
    pub fn server_ip_string(&self) -> String {
        ipv4_to_string(self.server_ip)
    }

    pub fn effective_duration_ns(&self) -> u64 {
        if self.rate_phases.is_empty() {
            self.duration_ns
        } else {
            self.rate_phases
                .iter()
                .fold(0u64, |sum, phase| sum.saturating_add(phase.duration_ns))
        }
    }

    pub fn effective_duration(&self) -> Duration {
        Duration::from_nanos(self.effective_duration_ns())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainHeader {
    pub record_count: u32,
    pub elapsed_ns: u64,
    /// Requests that were due in measured time but never sent.
    pub unsent_arrivals: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainRecord {
    pub request_id: u64,
    pub op: OperationKind,
    pub key_id: u64,
    /// When the schedule wanted the request sent.
    pub scheduled_ns: u64,
    pub submit_ns: u64,
    pub wire_submit_ns: u64,
    pub complete_ns: u64,
    pub rtt_ns: u64,
    pub pipeline_wait_ns: u64,
    pub wire_rtt_ns: u64,
    pub server_recv_done_tsc: u64,
    pub server_exec_start_tsc: u64,
    pub server_exec_end_tsc: u64,
    pub server_reply_start_tsc: u64,
    pub server_rx_ready_tsc: u64,
    pub status: Status,
    pub bytes: u64,
}

pub fn parse_loadgen_cfg(bytes: &[u8]) -> Result<LoadgenConfig, &'static str> {
    let text = core::str::from_utf8(bytes).map_err(|_| "loadgen run.cfg is not utf-8")?;
    let mut cfg = LoadgenConfig::default();
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err("loadgen run.cfg line must be key=value");
        };
        let key = key.trim();
        let value = value.trim();
        match key {
            "server_ip" => cfg.server_ip = parse_ipv4(value)?,
            "server_port" => cfg.server_port = parse_u16(value)?,
            "drain_port" => cfg.drain_port = parse_u16(value)?,
            "profile" => {
                cfg.profile = WorkloadProfile::parse(value).ok_or("invalid profile")?;
            }
            "keyspace" => cfg.keyspace = parse_u64(value)?,
            "value_bytes" => cfg.value_bytes = parse_usize(value)?,
            "cache_mb" => cfg.cache_mb = parse_usize(value)?,
            "connections" => cfg.connections = parse_usize(value)?,
            "pipeline_window" => cfg.pipeline_window = parse_usize(value)?,
            "rate_rps" => cfg.rate_rps = parse_f64(value)?,
            "duration_s" => cfg.duration_ns = seconds_to_ns(parse_f64(value)?)?,
            "duration_ms" => cfg.duration_ns = parse_u64(value)?.saturating_mul(1_000_000),
            "warmup_ops" => cfg.warmup_ops = parse_u64(value)?,
            "seed" => cfg.seed = parse_u64(value)?,
            "rate_phase" => cfg.rate_phases.push(parse_rate_phase(value)?),
            _ => return Err("unknown loadgen run.cfg key"),
        }
    }
    validate_loadgen_cfg(&cfg)?;
    Ok(cfg)
}

pub fn validate_loadgen_cfg(cfg: &LoadgenConfig) -> Result<(), &'static str> {
    if cfg.server_port == 0 {
        return Err("server_port must be > 0");
    }
    if cfg.drain_port == 0 {
        return Err("drain_port must be > 0");
    }
    if cfg.keyspace == 0 {
        return Err("keyspace must be > 0");
    }
    if cfg.value_bytes == 0 {
        return Err("value_bytes must be > 0");
    }
    if cfg.cache_mb == 0 {
        return Err("cache_mb must be > 0");
    }
    if cfg.connections == 0 {
        return Err("connections must be > 0");
    }
    if cfg.pipeline_window == 0 {
        return Err("pipeline_window must be > 0");
    }
    if !cfg.rate_rps.is_finite() || cfg.rate_rps <= 0.0 {
        return Err("rate_rps must be finite and > 0");
    }
    if cfg.duration_ns == 0 {
        return Err("duration must be > 0");
    }
    for phase in &cfg.rate_phases {
        if phase.name.is_empty() {
            return Err("rate_phase name must be nonempty");
        }
        if phase.duration_ns == 0 {
            return Err("rate_phase duration must be > 0");
        }
        if !phase.rate_rps.is_finite() || phase.rate_rps <= 0.0 {
            return Err("rate_phase rate_rps must be finite and > 0");
        }
    }
    Ok(())
}

pub fn rate_for_elapsed_ns(cfg: &LoadgenConfig, elapsed_ns: u64) -> Option<f64> {
    if cfg.rate_phases.is_empty() {
        return (elapsed_ns < cfg.duration_ns).then_some(cfg.rate_rps);
    }
    let mut cursor = 0u64;
    for phase in &cfg.rate_phases {
        let end = cursor.saturating_add(phase.duration_ns);
        if elapsed_ns < end {
            return Some(phase.rate_rps);
        }
        cursor = end;
    }
    None
}

/// The schedule of one connection.
pub fn connection_rate_spans(cfg: &LoadgenConfig) -> Vec<RateSpan> {
    let connections = cfg.connections as f64;
    if cfg.rate_phases.is_empty() {
        return alloc::vec![RateSpan {
            start_ns: 0,
            end_ns: cfg.duration_ns,
            rate_rps: cfg.rate_rps / connections,
            measured: true,
        }];
    }
    let mut start_ns = 0u64;
    cfg.rate_phases
        .iter()
        .map(|phase| {
            let span = RateSpan {
                start_ns,
                end_ns: start_ns.saturating_add(phase.duration_ns),
                rate_rps: phase.rate_rps / connections,
                measured: phase.measured,
            };
            start_ns = span.end_ns;
            span
        })
        .collect()
}

pub fn encode_drain_header(header: DrainHeader) -> [u8; DRAIN_HEADER_LEN] {
    let mut out = [0u8; DRAIN_HEADER_LEN];
    out[0..8].copy_from_slice(&DRAIN_MAGIC);
    out[8..12].copy_from_slice(&DRAIN_SCHEMA_VERSION.to_le_bytes());
    out[12..16].copy_from_slice(&header.record_count.to_le_bytes());
    out[16..24].copy_from_slice(&header.elapsed_ns.to_le_bytes());
    out[24..32].copy_from_slice(&header.unsent_arrivals.to_le_bytes());
    out
}

pub fn decode_drain_header(bytes: &[u8]) -> Result<DrainHeader, &'static str> {
    if bytes.len() < DRAIN_HEADER_LEN {
        return Err("short drain header");
    }
    if bytes[0..8] != DRAIN_MAGIC {
        return Err("bad drain magic");
    }
    let schema = u32::from_le_bytes(bytes[8..12].try_into().map_err(|_| "bad schema")?);
    if schema != DRAIN_SCHEMA_VERSION {
        return Err("unsupported drain schema");
    }
    Ok(DrainHeader {
        record_count: u32::from_le_bytes(bytes[12..16].try_into().map_err(|_| "bad record_count")?),
        elapsed_ns: get_u64(bytes, 16)?,
        unsent_arrivals: get_u64(bytes, 24)?,
    })
}

pub fn encode_drain_record(record: DrainRecord) -> [u8; DRAIN_RECORD_LEN] {
    let mut out = [0u8; DRAIN_RECORD_LEN];
    put_u64(&mut out, 0, record.request_id);
    out[8] = op_to_u8(record.op);
    put_u16(&mut out, 10, record.status as u16);
    put_u64(&mut out, 16, record.key_id);
    put_u64(&mut out, 24, record.submit_ns);
    put_u64(&mut out, 32, record.wire_submit_ns);
    put_u64(&mut out, 40, record.complete_ns);
    put_u64(&mut out, 48, record.rtt_ns);
    put_u64(&mut out, 56, record.pipeline_wait_ns);
    put_u64(&mut out, 64, record.wire_rtt_ns);
    put_u64(&mut out, 72, record.server_recv_done_tsc);
    put_u64(&mut out, 80, record.server_exec_start_tsc);
    put_u64(&mut out, 88, record.server_exec_end_tsc);
    put_u64(&mut out, 96, record.server_reply_start_tsc);
    put_u64(&mut out, 104, record.bytes);
    put_u64(&mut out, 112, record.server_rx_ready_tsc);
    put_u64(&mut out, 120, record.scheduled_ns);
    out
}

pub fn decode_drain_record(bytes: &[u8]) -> Result<DrainRecord, &'static str> {
    if bytes.len() < DRAIN_RECORD_LEN {
        return Err("short drain record");
    }
    Ok(DrainRecord {
        request_id: get_u64(bytes, 0)?,
        op: op_from_u8(bytes[8])?,
        status: Status::from_u16(get_u16(bytes, 10)?).ok_or("invalid status")?,
        key_id: get_u64(bytes, 16)?,
        submit_ns: get_u64(bytes, 24)?,
        wire_submit_ns: get_u64(bytes, 32)?,
        complete_ns: get_u64(bytes, 40)?,
        rtt_ns: get_u64(bytes, 48)?,
        pipeline_wait_ns: get_u64(bytes, 56)?,
        wire_rtt_ns: get_u64(bytes, 64)?,
        server_recv_done_tsc: get_u64(bytes, 72)?,
        server_exec_start_tsc: get_u64(bytes, 80)?,
        server_exec_end_tsc: get_u64(bytes, 88)?,
        server_reply_start_tsc: get_u64(bytes, 96)?,
        bytes: get_u64(bytes, 104)?,
        server_rx_ready_tsc: get_u64(bytes, 112)?,
        scheduled_ns: get_u64(bytes, 120)?,
    })
}

pub fn ipv4_to_string(ip: [u8; 4]) -> String {
    use alloc::format;
    format!("{}.{}.{}.{}", ip[0], ip[1], ip[2], ip[3])
}

fn parse_rate_phase(value: &str) -> Result<LoadgenRatePhase, &'static str> {
    let mut parts = value.split(':');
    let name = parts.next().ok_or("rate_phase missing name")?;
    let seconds = parts.next().ok_or("rate_phase missing seconds")?;
    let rate = parts.next().ok_or("rate_phase missing rate")?;
    let measured = parts.next().unwrap_or("true");
    if parts.next().is_some() {
        return Err("rate_phase must be NAME:SECONDS:RPS[:MEASURED]");
    }
    let measured = match measured {
        "1" | "true" | "yes" | "measured" => true,
        "0" | "false" | "no" | "unmeasured" => false,
        _ => return Err("invalid rate_phase measured flag"),
    };
    Ok(LoadgenRatePhase {
        name: name.to_string(),
        duration_ns: seconds_to_ns(parse_f64(seconds)?)?,
        rate_rps: parse_f64(rate)?,
        measured,
    })
}

fn seconds_to_ns(seconds: f64) -> Result<u64, &'static str> {
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err("duration seconds must be finite and > 0");
    }
    Ok((seconds * 1_000_000_000.0).min(u64::MAX as f64) as u64)
}

fn parse_ipv4(value: &str) -> Result<[u8; 4], &'static str> {
    let mut out = [0u8; 4];
    let mut parts = value.split('.');
    for slot in &mut out {
        *slot = parse_u8(parts.next().ok_or("invalid IPv4 address")?)?;
    }
    if parts.next().is_some() {
        return Err("invalid IPv4 address");
    }
    Ok(out)
}

fn parse_u8(value: &str) -> Result<u8, &'static str> {
    parse_u64(value)?
        .try_into()
        .map_err(|_| "integer value out of u8 range")
}

fn parse_u16(value: &str) -> Result<u16, &'static str> {
    parse_u64(value)?
        .try_into()
        .map_err(|_| "integer value out of u16 range")
}

fn parse_usize(value: &str) -> Result<usize, &'static str> {
    parse_u64(value)?
        .try_into()
        .map_err(|_| "integer value out of usize range")
}

fn parse_u64(value: &str) -> Result<u64, &'static str> {
    if value.is_empty() {
        return Err("empty integer value");
    }
    let mut out = 0u64;
    for b in value.bytes() {
        if !b.is_ascii_digit() {
            return Err("integer value contains non-digit");
        }
        out = out
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as u64))
            .ok_or("integer value overflow")?;
    }
    Ok(out)
}

fn parse_f64(value: &str) -> Result<f64, &'static str> {
    value.parse::<f64>().map_err(|_| "invalid float value")
}

fn op_to_u8(op: OperationKind) -> u8 {
    match op {
        OperationKind::Get => 1,
        OperationKind::Set => 2,
        OperationKind::Noop => 3,
    }
}

fn op_from_u8(value: u8) -> Result<OperationKind, &'static str> {
    match value {
        1 => Ok(OperationKind::Get),
        2 => Ok(OperationKind::Set),
        3 => Ok(OperationKind::Noop),
        _ => Err("invalid operation kind"),
    }
}

fn put_u16(out: &mut [u8], offset: usize, value: u16) {
    out[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut [u8], offset: usize, value: u64) {
    out[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn get_u16(bytes: &[u8], offset: usize) -> Result<u16, &'static str> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or("short u16")?
            .try_into()
            .map_err(|_| "bad u16")?,
    ))
}

fn get_u64(bytes: &[u8], offset: usize) -> Result<u64, &'static str> {
    Ok(u64::from_le_bytes(
        bytes
            .get(offset..offset + 8)
            .ok_or("short u64")?
            .try_into()
            .map_err(|_| "bad u64")?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workload::{XorShift64, poisson_interval_ns};

    #[test]
    fn parses_loadgen_cfg_with_phase() {
        let cfg = parse_loadgen_cfg(
            b"server_ip=10.77.0.40\nconnections=4\nrate_rps=64000\nrate_phase=warmup:1:10000:false\n",
        )
        .unwrap();
        assert_eq!(cfg.server_ip, [10, 77, 0, 40]);
        assert_eq!(cfg.connections, 4);
        assert_eq!(cfg.rate_rps, 64_000.0);
        assert_eq!(cfg.rate_phases.len(), 1);
        assert!(!cfg.rate_phases[0].measured);
    }

    #[test]
    fn rate_spans_split_the_rate_over_the_connections() {
        let cfg = parse_loadgen_cfg(
            b"connections=4\nrate_phase=warmup:1:10000:false\nrate_phase=high:2:40000\n",
        )
        .unwrap();
        let span = |start_ns, end_ns, rate_rps, measured| RateSpan {
            start_ns,
            end_ns,
            rate_rps,
            measured,
        };
        assert_eq!(
            connection_rate_spans(&cfg),
            [
                span(0, 1_000_000_000, 2_500.0, false),
                span(1_000_000_000, 3_000_000_000, 10_000.0, true),
            ]
        );
    }

    #[test]
    fn drain_header_round_trips() {
        let header = DrainHeader {
            record_count: 3,
            elapsed_ns: 4,
            unsent_arrivals: 5,
        };
        assert_eq!(
            decode_drain_header(&encode_drain_header(header)).unwrap(),
            header
        );
    }

    #[test]
    fn drain_record_round_trips() {
        let record = DrainRecord {
            request_id: 7,
            op: OperationKind::Get,
            key_id: 9,
            scheduled_ns: 14,
            submit_ns: 1,
            wire_submit_ns: 2,
            complete_ns: 3,
            rtt_ns: 4,
            pipeline_wait_ns: 5,
            wire_rtt_ns: 6,
            server_recv_done_tsc: 10,
            server_exec_start_tsc: 11,
            server_exec_end_tsc: 12,
            server_reply_start_tsc: 13,
            server_rx_ready_tsc: 9,
            status: Status::NoError,
            bytes: 256,
        };
        assert_eq!(
            decode_drain_record(&encode_drain_record(record)).unwrap(),
            record
        );
    }

    #[test]
    fn poisson_interval_is_deterministic() {
        let mut a = XorShift64::new(11);
        let mut b = XorShift64::new(11);
        assert_eq!(
            poisson_interval_ns(10_000.0, &mut a),
            poisson_interval_ns(10_000.0, &mut b)
        );
    }
}
