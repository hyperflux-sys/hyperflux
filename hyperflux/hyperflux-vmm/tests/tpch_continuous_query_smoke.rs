#![cfg(feature = "legacy-host-socket-tests")]

//! TPC-H Q1 continuous-query smoke regression.
//!
//! Boots `tpch_q1_continuous_query` with four configured vCPUs but only vCPU 0
//! initially active, then drives the v2 stop/drain protocol. This locks the
//! semantic full-query shape: movable workers must rendezvous through query
//! barriers, merge one complete Q1 result, and emit one metric per full query.
//!
//! Run with:
//! `cargo test --release --test tpch_continuous_query_smoke --features fluxion/testing -- --test-threads=1`

mod common;

use common::tpch_fixture::{
    DrainPacket, DrainRecord, Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1, SELFLOOP_DRAIN_MAGIC,
    connect_with_timeout, load_tpch_binary, make_smoke_fixture, recv_exact, recv_task, spawn_task,
};

use hyperflux_vmm::{AttachedDirSpec, Vm, VmConfig};

use std::io::Write;
use std::time::Duration;

const FIXTURE_ROWS: usize = 100_000;
const CONFIGURED_VCPUS: usize = 4;
const CONTINUOUS_SCHEMA_VERSION: u32 = 2;
const STOP_DRAIN_OPCODE: u8 = 0x01;

fn read_continuous_drain_packet(stream: &mut std::net::TcpStream) -> DrainPacket {
    let mut hdr = [0u8; 32];
    recv_exact(stream, &mut hdr);

    assert_eq!(
        &hdr[0..8],
        SELFLOOP_DRAIN_MAGIC as &[u8],
        "continuous-query drain magic mismatch: {:?}",
        &hdr[0..8]
    );
    let schema_version = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
    assert_eq!(
        schema_version, CONTINUOUS_SCHEMA_VERSION,
        "unsupported continuous-query drain schema_version {}",
        schema_version
    );
    let query_kind = u32::from_le_bytes(hdr[12..16].try_into().unwrap());
    let record_count = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
    let total_wall_tsc = u64::from_le_bytes(hdr[24..32].try_into().unwrap());

    let mut records = Vec::with_capacity(record_count as usize);
    for _ in 0..record_count {
        let mut rec = [0u8; 32];
        recv_exact(stream, &mut rec);
        records.push(DrainRecord {
            seq: u32::from_le_bytes(rec[0..4].try_into().unwrap()),
            submit_tsc: u64::from_le_bytes(rec[8..16].try_into().unwrap()),
            exec_start_tsc: u64::from_le_bytes(rec[16..24].try_into().unwrap()),
            exec_end_tsc: u64::from_le_bytes(rec[24..32].try_into().unwrap()),
        });
    }

    DrainPacket {
        query_kind,
        total_wall_tsc,
        records,
    }
}

#[test]
fn tpch_q1_continuous_query_drains_full_query_metrics() {
    let binary = match load_tpch_binary("tpch_q1_continuous_query") {
        Some(b) => b,
        None => {
            eprintln!(
                "tpch_continuous_query_smoke: tpch_q1_continuous_query binary not found - skipping.\n\
                 Build with: cargo build -p tpch_q1 --bin tpch_q1_continuous_query \
                 --target x86_64-unknown-none --release"
            );
            return;
        }
    };

    let fixture = make_smoke_fixture(FIXTURE_ROWS);
    let fixture_path = fixture.path().to_path_buf();

    let collector = spawn_task(move || {
        std::thread::sleep(Duration::from_millis(750));
        let mut stream = connect_with_timeout(Q1_SELFLOOP_DRAIN_PORT, Duration::from_secs(15));
        stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
        stream
            .write_all(&[STOP_DRAIN_OPCODE])
            .expect("write continuous-query stop opcode");
        stream.flush().expect("flush continuous-query stop opcode");
        read_continuous_drain_packet(&mut stream)
    });

    let vm_task = spawn_task(move || {
        let config = VmConfig {
            num_vcpus: CONFIGURED_VCPUS,
            memory_size: 0x2000000,
            attached_dirs: vec![AttachedDirSpec {
                label: "data".into(),
                host_path: fixture_path,
            }],
            ..VmConfig::default()
        };
        let mut vm = Vm::new(config).expect("Vm::new");
        let loaded = vm.load_elf(&binary).expect("load_elf");
        vm.setup_vcpus(loaded.entry_point).expect("setup_vcpus");
        vm.activate_on_core(0, 0);
        vm.run().expect("vm.run")
    });

    let packet = recv_task(
        "tpch_q1_continuous_query collector",
        collector,
        Duration::from_secs(45),
    );
    let output = recv_task(
        "tpch_q1_continuous_query vm",
        vm_task,
        Duration::from_secs(20),
    );

    assert_eq!(packet.query_kind, QUERY_KIND_Q1);
    assert!(
        !packet.records.is_empty(),
        "continuous-query mode must emit at least one full-query metric; serial:\n{}",
        output.serial_output
    );
    assert!(packet.total_wall_tsc > 0);

    for (idx, rec) in packet.records.iter().enumerate() {
        assert_eq!(
            rec.seq, idx as u32,
            "continuous-query record sequence drift"
        );
        assert!(rec.submit_tsc > 0, "record {idx} submit_tsc must be set");
        assert!(
            rec.exec_start_tsc >= rec.submit_tsc,
            "record {idx} exec_start_tsc went backwards"
        );
        assert!(
            rec.exec_end_tsc > rec.exec_start_tsc,
            "record {idx} query did not make measurable progress"
        );
    }

    assert!(
        output.serial_output.contains("n_workers=4"),
        "guest must spawn one worker per configured vCPU; serial:\n{}",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("drain complete"),
        "guest must complete v2 drain; serial:\n{}",
        output.serial_output
    );
}
