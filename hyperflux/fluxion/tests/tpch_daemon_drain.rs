//! TPC-H continuous-query drain regression through the Fluxion daemon.
//!
//! This isolates the scenario drain failure from the direct `Vm::run()` smoke:
//! the guest is identical, but lifecycle, network reactor ownership, and
//! attached-dir servicing all go through Fluxion.

#[path = "../../hyperflux-vmm/tests/common/tpch_fixture.rs"]
mod tpch_fixture;

use std::io::Write;
use std::time::{Duration, Instant};

use fluxion::control::ApiCommand;
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::AttachedDirSpec;
use hyperflux_vmm::VCpu;
use hyperflux_vmm::orchestrator::VmPriorityClass;

use tpch_fixture::{
    Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1, SELFLOOP_DRAIN_MAGIC, connect_with_timeout,
    load_tpch_binary, make_smoke_fixture, recv_exact,
};

const FIXTURE_ROWS: usize = 100_000;
const CONFIGURED_VCPUS: usize = 4;
const CONTINUOUS_SCHEMA_VERSION: u32 = 2;
const STOP_DRAIN_OPCODE: u8 = 0x01;

fn available_cores() -> Vec<usize> {
    let affinity = VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]);
    let reserved: Vec<usize> = affinity
        .iter()
        .copied()
        .filter(|core| *core == 0 || *core == 1)
        .collect();
    if let Some(&core) = reserved.first() {
        VCpu::pin_to_core(core).expect("pin test thread away from VM cores");
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

fn serial_output(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm_id });
    assert!(resp.success, "SerialOutput failed: {:?}", resp.message);
    resp.data
        .as_ref()
        .and_then(|data| data.get("output"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn wait_for_serial(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    needle: &str,
    timeout: Duration,
) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let serial = serial_output(daemon, vm_id);
        if serial.contains(needle) {
            return serial;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for serial substring `{needle}`; serial:\n{serial}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn read_continuous_drain_header(stream: &mut std::net::TcpStream) -> (u32, u32, u64) {
    let mut hdr = [0u8; 32];
    recv_exact(stream, &mut hdr);

    assert_eq!(
        &hdr[0..8],
        SELFLOOP_DRAIN_MAGIC as &[u8],
        "continuous-query drain magic mismatch: {:?}",
        &hdr[0..8]
    );
    let schema_version = u32::from_le_bytes(hdr[8..12].try_into().unwrap());
    assert_eq!(schema_version, CONTINUOUS_SCHEMA_VERSION);
    let query_kind = u32::from_le_bytes(hdr[12..16].try_into().unwrap());
    let record_count = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
    let total_wall_tsc = u64::from_le_bytes(hdr[24..32].try_into().unwrap());
    (query_kind, record_count, total_wall_tsc)
}

#[test]
fn tpch_q1_continuous_query_drains_through_fluxion_daemon() {
    let binary = match load_tpch_binary("tpch_q1_continuous_query") {
        Some(_) => "tpch_q1_continuous_query".to_string(),
        None => {
            eprintln!(
                "tpch_daemon_drain: tpch_q1_continuous_query binary not found - skipping.\n\
                 Build with: cargo build -p tpch_q1 --bin tpch_q1_continuous_query \
                 --target x86_64-unknown-none --release"
            );
            return;
        }
    };

    let binary_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fluxion parent dir")
        .join("hyperflux-guest-apps")
        .join("target")
        .join("x86_64-unknown-none")
        .join("release")
        .join(binary);

    let fixture = make_smoke_fixture(FIXTURE_ROWS);
    let daemon = FluxionDaemonHandle::spawn(available_cores());

    let create = daemon.send_cmd(&ApiCommand::Create {
        max_cores: CONFIGURED_VCPUS,
        memory_mb: 32,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        allowed_cores: None,
        net: None,
    });
    assert!(create.success, "Create failed: {:?}", create.message);
    let vm_id = create
        .data
        .as_ref()
        .and_then(|d| d.get("vm_id"))
        .and_then(|v| v.as_u64())
        .expect("create response vm_id") as usize;

    let boot = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: binary_path.to_string_lossy().into_owned(),
        attached_dirs: vec![AttachedDirSpec {
            label: "data".into(),
            host_path: fixture.path().to_path_buf(),
        }],
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(boot.success, "Boot failed: {:?}", boot.message);

    wait_for_serial(
        &daemon,
        vm_id,
        "tpch_q1_continuous_query: listener bound",
        Duration::from_secs(10),
    );

    std::thread::sleep(Duration::from_millis(750));
    let mut stream = connect_with_timeout(Q1_SELFLOOP_DRAIN_PORT, Duration::from_secs(15));
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
    stream
        .write_all(&[STOP_DRAIN_OPCODE])
        .expect("write continuous-query stop opcode");
    stream.flush().expect("flush continuous-query stop opcode");

    let (query_kind, record_count, total_wall_tsc) = read_continuous_drain_header(&mut stream);
    assert_eq!(query_kind, QUERY_KIND_Q1);
    assert!(
        record_count > 0,
        "daemon TPC-H drain returned no records; serial:\n{}",
        serial_output(&daemon, vm_id)
    );
    assert!(total_wall_tsc > 0);

    let serial = wait_for_serial(
        &daemon,
        vm_id,
        "tpch_q1_continuous_query: drain complete",
        Duration::from_secs(5),
    );
    assert!(
        serial.contains("n_workers=4"),
        "guest worker count missing from serial:\n{serial}"
    );

    let destroy = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
    assert!(destroy.success, "Destroy failed: {:?}", destroy.message);
    let _ = daemon.stop();
}
