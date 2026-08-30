#![cfg(feature = "testing")]
//! TPC-H continuous-query drain regression through the Fluxion daemon.
//!
//! This isolates the scenario drain path from the direct `Vm::run()` smoke:
//! the TPC-H guest is identical, but lifecycle, Packet local switching,
//! attached-dir servicing, and destroy all go through Fluxion.

#[path = "../../hyperflux-vmm/tests/common/tpch_fixture.rs"]
mod tpch_fixture;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fluxion::control::ApiCommand;
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::{AttachedDirSpec, VCpu, VmNetConfig};

use tpch_fixture::{load_tpch_binary, make_smoke_fixture};

const FIXTURE_ROWS: usize = 100_000;
const CONFIGURED_VCPUS: usize = 4;
const NETMASK_U32: u32 = 0xffff_ff00;
const TPCH_SERVER_IP_U32: u32 = 0x0a4d_0016; // 10.77.0.22
const TPCH_DRAIN_CLIENT_IP_U32: u32 = 0x0a4d_0017; // 10.77.0.23
static VM_NAME_COUNTER: AtomicUsize = AtomicUsize::new(0);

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

fn guest_app_path(name: &str) -> std::path::PathBuf {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fluxion parent dir")
        .join(format!(
            "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{name}"
        ));
    assert!(
        path.exists(),
        "guest app {name:?} was not built at {}",
        path.display()
    );
    path
}

fn serial_output(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let vm = vm_name_for_id(daemon, vm_id);
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm: vm.into() });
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

fn create_packet_vm(
    daemon: &FluxionDaemonHandle,
    max_cores: usize,
    memory_mb: usize,
    ip: u32,
    mac: [u8; 6],
) -> usize {
    let name = format!("tpch-{}", VM_NAME_COUNTER.fetch_add(1, Ordering::Relaxed));
    let create = daemon.send_cmd(&ApiCommand::Create {
        name: Some(name),
        uuid: None,
        labels: Default::default(),
        max_cores,
        memory_mb,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        allowed_cores: None,
        net: Some(VmNetConfig::packet(ip, NETMASK_U32, 0, mac)),
    });
    assert!(create.success, "Create failed: {:?}", create.message);
    create
        .data
        .as_ref()
        .and_then(|d| d.get("vm_id"))
        .and_then(|v| v.as_u64())
        .expect("create response vm_id") as usize
}

fn vm_name_for_id(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let resp = daemon.send_cmd(&ApiCommand::List {
        labels: Default::default(),
    });
    assert!(resp.success, "List failed: {:?}", resp.message);
    let data = resp.data.as_ref().expect("list data");
    data.as_array()
        .and_then(|vms| {
            vms.iter().find_map(|vm| {
                (vm.get("id").and_then(serde_json::Value::as_u64) == Some(vm_id as u64))
                    .then(|| vm.get("name").and_then(serde_json::Value::as_str))
                    .flatten()
            })
        })
        .unwrap_or_else(|| panic!("VM {vm_id} not found in list response: {data:#}"))
        .to_string()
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
    let cores = available_cores();
    if cores.len() < CONFIGURED_VCPUS {
        eprintln!(
            "tpch_daemon_drain: need at least {CONFIGURED_VCPUS} VM-safe cores, got {}; skipping",
            cores.len()
        );
        return;
    }
    let daemon = FluxionDaemonHandle::spawn(cores);

    let server_vm_id = create_packet_vm(
        &daemon,
        CONFIGURED_VCPUS,
        64,
        TPCH_SERVER_IP_U32,
        [0x02, 0, 0, 0, 0x77, 0x16],
    );
    let server_vm = vm_name_for_id(&daemon, server_vm_id);
    let boot = daemon.send_cmd(&ApiCommand::Boot {
        vm: (server_vm.clone()).into(),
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
        server_vm_id,
        "tpch_q1_continuous_query: listener bound",
        Duration::from_secs(10),
    );

    let client_vm_id = create_packet_vm(
        &daemon,
        1,
        64,
        TPCH_DRAIN_CLIENT_IP_U32,
        [0x02, 0, 0, 0, 0x77, 0x17],
    );
    let client_vm = vm_name_for_id(&daemon, client_vm_id);
    let client_boot = daemon.send_cmd(&ApiCommand::Boot {
        vm: (client_vm.clone()).into(),
        elf_path: guest_app_path("tpch_packet_drain_client")
            .to_string_lossy()
            .into_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(
        client_boot.success,
        "Boot drain client failed: {:?}",
        client_boot.message
    );

    wait_for_serial(
        &daemon,
        client_vm_id,
        "tpch_packet_drain_client: success",
        Duration::from_secs(30),
    );

    let serial = wait_for_serial(
        &daemon,
        server_vm_id,
        "tpch_q1_continuous_query: drain complete",
        Duration::from_secs(5),
    );
    assert!(
        serial.contains("n_workers=4"),
        "guest worker count missing from serial:\n{serial}"
    );

    let destroy_client = daemon.send_cmd(&ApiCommand::Destroy {
        vm: (client_vm).into(),
    });
    assert!(
        destroy_client.success,
        "Destroy drain client failed: {:?}",
        destroy_client.message
    );
    let destroy_server = daemon.send_cmd(&ApiCommand::Destroy {
        vm: (server_vm).into(),
    });
    assert!(
        destroy_server.success,
        "Destroy server failed: {:?}",
        destroy_server.message
    );
    let _ = daemon.stop();
}
