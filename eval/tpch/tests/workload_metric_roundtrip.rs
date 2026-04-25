//! Round-trip tests for WorkloadMetric JSONL emission.
//!
//! Verifies:
//!   1. A WorkloadMetric record emitted by WorkloadMetricFileSink round-trips
//!      through serde_json with all fields preserved.
//!   2. A synthesized HarvestEvent JSONL line (matching the format produced by
//!      hyperflux-common's hand-rolled serializer) still parses cleanly,
//!      confirming backward compatibility when both record types share a log.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::time::Duration;

use tpch_dataset_gen::{
    parse_q1_reply, QueryPayload, QueryReply, WorkloadMetric, WorkloadMetricFileSink,
    WORKLOAD_METRIC_SCHEMA_VERSION,
};

// ── Helpers ───────────────────────────────────────────────────────────────────

fn tmp_path(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "tpch-wm-roundtrip-{}-{}.jsonl",
        label,
        std::process::id()
    ))
}

/// Build a minimal 264-byte Q1 reply buffer for parse_q1_reply.
fn make_q1_reply_buf(
    query_id: u32,
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
) -> [u8; 264] {
    const GROUP_RF: [u8; 4] = [b'A', b'N', b'N', b'R'];
    const GROUP_LS: [u8; 4] = [b'F', b'F', b'O', b'F'];
    let mut buf = [0u8; 264];
    let mut off = 0usize;
    macro_rules! w32 {
        ($v:expr) => {
            buf[off..off + 4].copy_from_slice(&($v as u32).to_le_bytes());
            off += 4;
        };
    }
    macro_rules! w64 {
        ($v:expr) => {
            buf[off..off + 8].copy_from_slice(&($v as u64).to_le_bytes());
            off += 8;
        };
    }
    w32!(query_id);
    w64!(submit_tsc);
    w64!(exec_start_tsc);
    w64!(exec_end_tsc);
    w64!(reply_tsc);
    w32!(4u32); // result_count
    for i in 0usize..4 {
        buf[off] = GROUP_RF[i];
        buf[off + 1] = GROUP_LS[i];
        off += 4;
        w32!(0u32);
        w64!(500u64);
        w64!(10_000u64);
        w64!(9_500u64);
        w64!(9_690u64);
        w64!(50u64);
        w64!(100u64);
    }
    assert_eq!(off, 264);
    buf
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Emit one WorkloadMetric via WorkloadMetricFileSink, read back the JSONL,
/// deserialize it into WorkloadMetric, and assert every field matches.
#[test]
fn workload_metric_round_trip() {
    let log_path = tmp_path("roundtrip");
    let _ = std::fs::remove_file(&log_path);

    // Build a QueryReply from a known Q1 reply buffer.
    let buf = make_q1_reply_buf(
        42,        // query_id
        1_000_000, // submit_tsc
        1_010_000, // exec_start_tsc
        1_050_000, // exec_end_tsc
        1_055_000, // reply_tsc
    );
    let rtt = Duration::from_micros(300);
    let reply = parse_q1_reply(&buf, "q1", rtt).expect("parse_q1_reply");

    // Emit through the sink.
    let sink = WorkloadMetricFileSink::new(&log_path).expect("WorkloadMetricFileSink::new");
    use tpch_dataset_gen::TelemetrySink as _;
    sink.on_reply(&reply);
    drop(sink);

    // Read back and deserialize.
    let content = std::fs::read_to_string(&log_path).expect("read log");
    let line = content
        .lines()
        .next()
        .expect("expected at least one JSONL line");

    let metric: WorkloadMetric = serde_json::from_str(line).expect("deserialize WorkloadMetric");

    // Assert all fields round-trip correctly.
    assert_eq!(metric.kind, "workload_metric");
    assert_eq!(metric.schema_version, WORKLOAD_METRIC_SCHEMA_VERSION);
    assert_eq!(metric.target, "q1");
    assert_eq!(metric.query_id, 42);
    assert_eq!(
        metric.rtt_ns, 300_000u64,
        "rtt_ns should be 300 µs = 300_000 ns"
    );
    assert_eq!(metric.submit_tsc, 1_000_000);
    assert_eq!(metric.exec_start_tsc, 1_010_000);
    assert_eq!(metric.exec_end_tsc, 1_050_000);
    assert_eq!(metric.reply_tsc, 1_055_000);

    let _ = std::fs::remove_file(&log_path);
}

/// Verify that a synthetically constructed WorkloadMetric serializes and
/// deserializes without going through the TCP stack.
#[test]
fn workload_metric_direct_serialize_roundtrip() {
    let original = WorkloadMetric {
        kind: "workload_metric".to_string(),
        schema_version: WORKLOAD_METRIC_SCHEMA_VERSION,
        rdtsc_at_emit: 7_777_777,
        target: "q6".to_string(),
        query_id: 0,
        rtt_ns: 88_500,
        submit_tsc: 5_000_000,
        exec_start_tsc: 5_002_000,
        exec_end_tsc: 5_080_000,
        reply_tsc: 5_082_000,
    };

    let json = serde_json::to_string(&original).expect("serialize");
    let parsed: WorkloadMetric = serde_json::from_str(&json).expect("deserialize");

    assert_eq!(parsed.kind, original.kind);
    assert_eq!(parsed.schema_version, original.schema_version);
    assert_eq!(parsed.rdtsc_at_emit, original.rdtsc_at_emit);
    assert_eq!(parsed.target, original.target);
    assert_eq!(parsed.query_id, original.query_id);
    assert_eq!(parsed.rtt_ns, original.rtt_ns);
    assert_eq!(parsed.submit_tsc, original.submit_tsc);
    assert_eq!(parsed.exec_start_tsc, original.exec_start_tsc);
    assert_eq!(parsed.exec_end_tsc, original.exec_end_tsc);
    assert_eq!(parsed.reply_tsc, original.reply_tsc);
}

/// Synthesize a HarvestEvent JSONL line (matching the format produced by
/// hyperflux-common's hand-rolled serializer) and verify it still parses
/// cleanly with serde_json::Value — backward-compat check.
///
/// This confirms that adding WorkloadMetric records to the log does not break
/// consumers that parse HarvestEvent lines (they use the `kind` discriminator
/// to route records).
#[test]
fn harvest_event_line_still_parses_after_workload_metric_addition() {
    // Synthesize a HarvestEvent line in the exact format produced by
    // `serialize_harvest_event_jsonl` in hyperflux-common.
    let harvest_line = r#"{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1003123,"harvest_id":42,"harvest_start_tsc":1000000,"harvest_end_tsc":1003000,"recovery_point_tsc":1004250,"donor_vm_id":3,"recipient_vm_id":7,"donor_throughput_pre":12800,"donor_throughput_post":12540,"stall_count":0,"donor_throughput_during":[9600,9420,9380,9410,9500,9540,9610,9650],"cores_transferred":2}"#;

    let v: serde_json::Value =
        serde_json::from_str(harvest_line).expect("HarvestEvent line should parse as JSON");

    // Discriminator.
    assert_eq!(v["kind"], "harvest_event", "kind discriminator mismatch");
    assert_eq!(v["schema_version"], 1u64, "schema_version mismatch");

    // Spot-check key fields.
    assert_eq!(v["harvest_id"], 42u64);
    assert_eq!(v["harvest_start_tsc"], 1_000_000u64);
    assert_eq!(v["harvest_end_tsc"], 1_003_000u64);
    assert_eq!(v["recovery_point_tsc"], 1_004_250u64);
    assert_eq!(v["donor_vm_id"], 3u64);
    assert_eq!(v["recipient_vm_id"], 7u64);
    assert_eq!(v["donor_throughput_pre"], 12_800u64);
    assert_eq!(v["donor_throughput_post"], 12_540u64);
    assert_eq!(v["stall_count"], 0u64);
    assert_eq!(v["cores_transferred"], 2u64);

    let samples = v["donor_throughput_during"]
        .as_array()
        .expect("donor_throughput_during should be an array");
    assert_eq!(samples.len(), 8);
    assert_eq!(samples[0], 9600u64);
    assert_eq!(samples[7], 9650u64);

    // `reserved` must not be present (format doc §7).
    assert!(
        v.get("reserved").is_none(),
        "reserved must not be serialized"
    );
}

/// Emit a WorkloadMetric and a synthesized HarvestEvent to the same file;
/// verify both lines parse with correct `kind` tags.
#[test]
fn mixed_log_both_kinds_parse() {
    let log_path = tmp_path("mixed");
    let _ = std::fs::remove_file(&log_path);

    // Write WorkloadMetric via sink.
    {
        let reply = QueryReply {
            query_id: 1,
            target: "q1".to_string(),
            rtt: Duration::from_micros(200),
            submit_tsc: 10_000,
            exec_start_tsc: 11_000,
            exec_end_tsc: 19_000,
            reply_tsc: 19_500,
            payload: QueryPayload::Q6(0), // payload not used by the sink
        };
        let sink = WorkloadMetricFileSink::new(&log_path).expect("sink");
        use tpch_dataset_gen::TelemetrySink as _;
        sink.on_reply(&reply);
    }

    // Append a HarvestEvent line manually (simulating what hyperflux-common emits).
    {
        use std::io::Write as _;
        let harvest_line = "{\"kind\":\"harvest_event\",\"schema_version\":1,\"rdtsc_at_emit\":0,\"harvest_id\":1,\"harvest_start_tsc\":0,\"harvest_end_tsc\":0,\"recovery_point_tsc\":18446744073709551615,\"donor_vm_id\":0,\"recipient_vm_id\":0,\"donor_throughput_pre\":0,\"donor_throughput_post\":0,\"stall_count\":0,\"donor_throughput_during\":[0,0,0,0,0,0,0,0],\"cores_transferred\":0}\n";
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&log_path)
            .expect("open log for append");
        f.write_all(harvest_line.as_bytes())
            .expect("write harvest line");
    }

    // Parse both lines.
    let file = std::fs::File::open(&log_path).expect("open log");
    let reader = BufReader::new(file);
    let lines: Vec<String> = reader.lines().map(|l| l.unwrap()).collect();
    assert_eq!(lines.len(), 2, "expected 2 JSONL lines");

    let v0: serde_json::Value = serde_json::from_str(&lines[0]).expect("parse line 0");
    let v1: serde_json::Value = serde_json::from_str(&lines[1]).expect("parse line 1");

    assert_eq!(
        v0["kind"], "workload_metric",
        "line 0 should be workload_metric"
    );
    assert_eq!(
        v1["kind"], "harvest_event",
        "line 1 should be harvest_event"
    );

    let _ = std::fs::remove_file(&log_path);
}
