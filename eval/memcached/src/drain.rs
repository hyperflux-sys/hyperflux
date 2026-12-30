use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

use memcached_common::loadgen::{
    DRAIN_HEADER_LEN, DRAIN_RECORD_LEN, DrainHeader, DrainRecord, LoadgenConfig,
    decode_drain_header, decode_drain_record,
};

use crate::driver::{DriverConfig, LatencyRecord, RatePhase};

pub fn read_drain_records<R: Read>(
    reader: &mut R,
) -> Result<(DrainHeader, Vec<DrainRecord>), String> {
    let mut header_bytes = [0u8; DRAIN_HEADER_LEN];
    reader
        .read_exact(&mut header_bytes)
        .map_err(|e| format!("read drain header failed: {e}"))?;
    let header = decode_drain_header(&header_bytes).map_err(|e| e.to_string())?;
    let mut records = Vec::with_capacity(header.record_count as usize);
    for idx in 0..header.record_count {
        let mut record_bytes = [0u8; DRAIN_RECORD_LEN];
        reader
            .read_exact(&mut record_bytes)
            .map_err(|e| format!("read drain record {idx} failed: {e}"))?;
        records.push(decode_drain_record(&record_bytes).map_err(|e| e.to_string())?);
    }
    Ok((header, records))
}

pub fn latency_records_from_drain(records: &[DrainRecord]) -> Vec<LatencyRecord> {
    records
        .iter()
        .map(|record| {
            let server_recv_to_reply_start_cycles = record
                .server_reply_start_tsc
                .saturating_sub(record.server_recv_done_tsc);
            let server_rx_ready_to_reply_start_cycles = if record.server_rx_ready_tsc != 0 {
                record
                    .server_reply_start_tsc
                    .saturating_sub(record.server_rx_ready_tsc)
            } else {
                0
            };
            let server_exec_cycles = record
                .server_exec_end_tsc
                .saturating_sub(record.server_exec_start_tsc);
            LatencyRecord {
                request_id: record.request_id,
                op: record.op,
                key_id: record.key_id,
                submit_ns: record.submit_ns as u128,
                wire_submit_ns: record.wire_submit_ns as u128,
                complete_ns: record.complete_ns as u128,
                rtt_ns: record.rtt_ns,
                pipeline_wait_ns: record.pipeline_wait_ns,
                wire_rtt_ns: record.wire_rtt_ns,
                server_rx_ready_tsc: record.server_rx_ready_tsc,
                server_recv_done_tsc: record.server_recv_done_tsc,
                server_exec_start_tsc: record.server_exec_start_tsc,
                server_exec_end_tsc: record.server_exec_end_tsc,
                server_reply_start_tsc: record.server_reply_start_tsc,
                server_rx_ready_to_reply_start_cycles,
                server_recv_to_reply_start_cycles,
                server_exec_cycles,
                status: record.status,
                bytes: record.bytes as usize,
                scheduled_ns: record.scheduled_ns as u128,
                scheduled_latency_ns: record.complete_ns.saturating_sub(record.scheduled_ns),
            }
        })
        .collect()
}

pub fn driver_config_from_loadgen(
    cfg: &LoadgenConfig,
    out_dir: PathBuf,
    backend_label: String,
    server_tsc_khz: Option<u64>,
) -> DriverConfig {
    DriverConfig {
        addr: format!("{}:{}", cfg.server_ip_string(), cfg.server_port),
        profile: cfg.profile,
        keyspace: cfg.keyspace,
        value_bytes: cfg.value_bytes,
        cache_mb: cfg.cache_mb,
        connections: cfg.connections,
        local_port_base: None,
        pipeline_window: cfg.pipeline_window,
        rate_rps: cfg.rate_rps,
        rate_phases: cfg
            .rate_phases
            .iter()
            .map(|phase| RatePhase {
                name: phase.name.clone(),
                duration: Duration::from_nanos(phase.duration_ns),
                rate_rps: phase.rate_rps,
                measured: phase.measured,
            })
            .collect(),
        duration: Duration::from_nanos(cfg.duration_ns),
        warmup_ops: cfg.warmup_ops,
        seed: cfg.seed,
        backend_label,
        out_dir,
        server_tsc_khz,
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use memcached_common::loadgen::{DrainHeader, DrainRecord, encode_drain_header};
    use memcached_common::protocol::Status;
    use memcached_common::workload::OperationKind;

    use super::*;

    #[test]
    fn drain_parser_decodes_binary_records() {
        let record = DrainRecord {
            request_id: 1,
            op: OperationKind::Get,
            key_id: 9,
            scheduled_ns: 5,
            submit_ns: 10,
            wire_submit_ns: 12,
            complete_ns: 42,
            rtt_ns: 32,
            pipeline_wait_ns: 2,
            wire_rtt_ns: 30,
            server_recv_done_tsc: 100,
            server_exec_start_tsc: 110,
            server_exec_end_tsc: 150,
            server_reply_start_tsc: 170,
            server_rx_ready_tsc: 90,
            status: Status::NoError,
            bytes: 256,
        };
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&encode_drain_header(DrainHeader {
            record_count: 1,
            elapsed_ns: 1000,
            unsent_arrivals: 3,
        }));
        bytes.extend_from_slice(&memcached_common::loadgen::encode_drain_record(record));

        let (header, decoded) = read_drain_records(&mut Cursor::new(bytes)).unwrap();
        assert_eq!(header.elapsed_ns, 1000);
        assert_eq!(header.unsent_arrivals, 3);
        assert_eq!(decoded, vec![record]);

        let latency = latency_records_from_drain(&decoded);
        assert_eq!(latency[0].server_recv_to_reply_start_cycles, 70);
        assert_eq!(latency[0].server_rx_ready_to_reply_start_cycles, 80);
        assert_eq!(latency[0].server_exec_cycles, 40);
        assert_eq!(latency[0].scheduled_latency_ns, 37);
    }
}
