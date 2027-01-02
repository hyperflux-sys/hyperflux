#![cfg(feature = "testing")]
//! End-to-end daemon integration tests for Fluxion.
//!
//! These tests spawn a **real** Fluxion daemon in-process (two threads: control
//! server + dataplane) and exercise it through the Unix socket interface that
//! `hf-ctl` uses in production.  Tests verify the full path:
//!
//!   hf-ctl JSON → Unix socket → ControlServer → mpsc → Dataplane → kFlux / sched_setaffinity
//!
//! # Test categories
//!
//! * `test_daemon_e2e_*_affinity`  — always run; use `sched_setaffinity` actuation
//! * `test_daemon_e2e_*_kflux`     — skipped unless `HF_KFLUX_INTEGRATION=1`
//!
//! # Running
//!
//! ```sh
//! # Affinity-only (always safe, no kernel module required):
//! cargo test -p fluxion --features fluxion/testing --test daemon_e2e -- --test-threads=1
//!
//! # With kFlux (requires kFlux module loaded and sudo):
//! HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --features fluxion/testing --test daemon_e2e -- --test-threads=1
//! ```

#[path = "../../hyperflux-vmm/tests/common/guests.rs"]
mod guests;

use std::path::PathBuf;
use std::sync::Once;
use std::thread;
use std::time::{Duration, Instant};

use fluxion::control::{ApiCommand, VmSelector};
use fluxion::dataplane::ActuationBackend;
use fluxion::managed_vm::ManagedVm;
use fluxion::testing::FluxionDaemonHandle;

use guests::guest_app_path;

static SIGUSR1_INIT: Once = Once::new();
static TEST_TRACING_INIT: Once = Once::new();
static KFLUX_MODULE_INIT: Once = Once::new();

// ---------------------------------------------------------------------------
// Integration-test feature gates
// ---------------------------------------------------------------------------

/// Returns true if live kFlux integration tests are enabled.
fn kflux_integration_enabled() -> bool {
    std::env::var("HF_KFLUX_INTEGRATION").is_ok_and(|v| v == "1")
}

fn install_sigusr1_handler() {
    SIGUSR1_INIT.call_once(|| {
        hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");
    });
}

fn init_test_tracing() {
    TEST_TRACING_INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::from_default_env()
                    .add_directive(tracing::Level::INFO.into()),
            )
            .with_test_writer()
            .try_init();
    });
}

/// Ensures the kFlux kernel module is built fresh with `TEST_MODE=1` and
/// loaded, mirroring the `KfluxModuleGuard::rebuild_install_latest()` pattern
/// used in `dataplane_tests.rs`.
///
/// This is self-contained so `daemon_e2e` does not depend on the module being
/// pre-loaded by an external script or a prior test binary.  It is safe to
/// call when the module is already loaded — it always rebuilds and reloads.
fn ensure_kflux_loaded() {
    use std::process::Command;

    let module_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("kflux");

    // Step 1: clean any stale (possibly non-TEST_MODE) build artifacts.
    let clean = Command::new("make")
        .current_dir(&module_dir)
        .arg("clean")
        .status()
        .expect("make clean kFlux failed");
    assert!(clean.success(), "make clean kFlux failed");

    // Step 2: rebuild with TEST_MODE=1 so CAP_SYS_ADMIN checks are bypassed.
    let build = Command::new("make")
        .current_dir(&module_dir)
        .arg("TEST_MODE=1")
        .status()
        .expect("TEST_MODE=1 make kFlux failed");
    assert!(build.success(), "TEST_MODE=1 make kFlux failed");

    // Step 3: unload any existing module (may be old non-TEST_MODE build).
    let is_loaded = Command::new("lsmod")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).contains("kflux"))
        .unwrap_or(false);
    if is_loaded {
        let rmmod = Command::new("sudo")
            .args(["-n", "rmmod", "kflux"])
            .status()
            .expect("sudo rmmod kflux failed");
        assert!(rmmod.success(), "rmmod kflux failed");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Step 4: load the freshly built TEST_MODE module.
    let insmod = Command::new("sudo")
        .args(["-n", "insmod"])
        .arg(module_dir.join("kflux.ko"))
        .status()
        .expect("sudo insmod kflux.ko failed");
    assert!(insmod.success(), "insmod kflux.ko failed");

    // Step 5: grant the current group rw access (device-node permissions).
    let gid = unsafe { libc::getgid() }.to_string();
    let _ = Command::new("sudo")
        .args(["-n", "chgrp", &gid, "/dev/kflux"])
        .status();
    let _ = Command::new("sudo")
        .args(["-n", "chmod", "660", "/dev/kflux"])
        .status();

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        std::path::Path::new("/dev/kflux").exists(),
        "/dev/kflux not present after insmod"
    );
}

fn ensure_kflux_loaded_once() {
    KFLUX_MODULE_INIT.call_once(ensure_kflux_loaded);
}

// ---------------------------------------------------------------------------
// Test helpers (handle-agnostic)
// ---------------------------------------------------------------------------
//
// `FluxionDaemonHandle` + `SendableDataplane` live in
// `fluxion::testing` so the scenario runner can reuse them.

struct ShutdownSnapshotIntervalGuard;

impl ShutdownSnapshotIntervalGuard {
    fn set(interval_loops: u32) -> Self {
        ManagedVm::test_configure_shutdown_snapshot_interval(Some(interval_loops));
        Self
    }
}

impl Drop for ShutdownSnapshotIntervalGuard {
    fn drop(&mut self) {
        ManagedVm::test_configure_shutdown_snapshot_interval(None);
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Returns the VM-safe cores visible to this process after reserving cores 0
/// and 1 for the in-process daemon's control/dataplane threads.
fn available_cores() -> Vec<usize> {
    let affinity = hyperflux_vmm::VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]);
    let reserved: Vec<usize> = affinity
        .iter()
        .copied()
        .filter(|core| *core == 0 || *core == 1)
        .collect();
    if let Some(&core) = reserved.first() {
        hyperflux_vmm::VCpu::pin_to_core(core)
            .expect("pin daemon e2e test thread away from VM cores");
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

/// Send a `Create` command and assert success, returning name, runtime ID, and UUID.
fn create_vm(
    daemon: &FluxionDaemonHandle,
    name: &str,
    max_vcpus: usize,
    memory_mb: usize,
) -> (String, usize, uuid::Uuid) {
    let resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some(name.to_string()),
        uuid: None,
        labels: [("app".to_string(), name.to_string())]
            .into_iter()
            .collect(),
        max_cores: max_vcpus,
        memory_mb,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(resp.success, "Create failed: {:?}", resp.message);

    // Parse VM ID from response data
    let vm_id = resp
        .data
        .as_ref()
        .and_then(|d| d.get("vm_id"))
        .and_then(|v| v.as_u64())
        .expect("response should contain vm_id") as usize;
    let vm_uuid = resp
        .data
        .as_ref()
        .and_then(|d| d.get("uuid"))
        .and_then(|v| v.as_str())
        .and_then(|value| uuid::Uuid::parse_str(value).ok())
        .expect("response should contain a valid VM UUID");
    (name.to_string(), vm_id, vm_uuid)
}

/// Block until the `List` response shows the expected VM count.
fn wait_for_vm_count(daemon: &FluxionDaemonHandle, count: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let resp = daemon.send_cmd(&ApiCommand::List {
            labels: Default::default(),
        });
        if let Some(data) = resp.data.as_ref().and_then(|d| d.as_array())
            && data.len() == count
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Timed out waiting for {count} VMs in List response"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    condition()
}

fn serial_output(daemon: &FluxionDaemonHandle, vm: &str) -> String {
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput {
        vm: (vm.to_string()).into(),
    });
    assert!(resp.success, "SerialOutput failed: {:?}", resp.message);
    resp.data
        .as_ref()
        .and_then(|data| data.get("output"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

// ---------------------------------------------------------------------------
// Test 1 — VM lifecycle over socket (affinity path)
// ---------------------------------------------------------------------------

/// Tests the full create → boot → list → info → destroy lifecycle through the
/// Unix socket interface using sched_setaffinity actuation (no kFlux needed).
#[test]
fn test_daemon_e2e_create_list_info_destroy_affinity() {
    let simple_boot = guest_app_path("simple_boot");

    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn(cores);

    // ── Create ──────────────────────────────────────────────────────────────
    let (vm, vm_id, vm_uuid) = create_vm(&daemon, "simple", 1, 32);

    // ── List (created, 1 VM) ────────────────────────────────────────────────
    let list_resp = daemon.send_cmd(&ApiCommand::List {
        labels: Default::default(),
    });
    assert!(list_resp.success);
    let vms = list_resp
        .data
        .as_ref()
        .and_then(|d| d.as_array())
        .expect("list data");
    assert_eq!(vms.len(), 1, "expected exactly 1 VM");
    assert_eq!(vms[0]["id"], vm_id, "vm_id mismatch");
    assert_eq!(vms[0]["uuid"], vm_uuid.to_string(), "VM UUID mismatch");
    assert_eq!(vms[0]["name"], vm, "VM name mismatch");
    assert_eq!(vms[0]["labels"]["app"], "simple");
    assert_eq!(
        vms[0]["status"], "created",
        "expected status=created before boot"
    );
    let filtered = daemon.send_cmd(&ApiCommand::List {
        labels: [("app".to_string(), "simple".to_string())]
            .into_iter()
            .collect(),
    });
    assert_eq!(
        filtered
            .data
            .as_ref()
            .and_then(serde_json::Value::as_array)
            .map(Vec::len),
        Some(1)
    );

    // ── Boot ────────────────────────────────────────────────────────────────
    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: vm_id.into(),
        elf_path: simple_boot.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(boot_resp.success, "Boot failed: {:?}", boot_resp.message);

    // ── List (scheduler admitted) ───────────────────────────────────────────
    // Boot arms the VM as BootPending; the dataplane scheduler grants the
    // first core asynchronously, after which simple_boot may run and exit.
    let admitted = wait_until(Duration::from_secs(2), || {
        let list_resp = daemon.send_cmd(&ApiCommand::List {
            labels: Default::default(),
        });
        assert!(list_resp.success);
        let status = list_resp
            .data
            .as_ref()
            .and_then(|d| d.as_array())
            .and_then(|vms| vms.first())
            .and_then(|vm| vm.get("status"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        status == "running" || status == "stopped"
    });
    assert!(admitted, "VM remained boot-pending after boot");

    // ── Info ────────────────────────────────────────────────────────────────
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(info_resp.success, "Info failed: {:?}", info_resp.message);
    let info_data = info_resp.data.as_ref().expect("info data");
    assert!(
        info_data
            .get("daemon_uuid")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| uuid::Uuid::parse_str(value).is_ok()),
        "info should include a valid daemon_uuid"
    );
    assert!(
        info_data.get("num_vms").is_some(),
        "info should include num_vms (got: {})",
        info_data
    );

    // ── Metrics ────────────────────────────────────────────────────────────
    let metrics_resp = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(VmSelector::uuid(vm_uuid)),
    });
    assert!(
        metrics_resp.success,
        "Metrics failed: {:?}",
        metrics_resp.message
    );

    // ── Destroy ─────────────────────────────────────────────────────────────
    let destroy_resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
    assert!(
        destroy_resp.success,
        "Destroy failed: {:?}",
        destroy_resp.message
    );

    // List should be empty after destroy
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 2 — VM lifecycle over socket (kFlux path)
// ---------------------------------------------------------------------------

/// Same as Test 1 but requires the kFlux module.  Exercises the fast-path
/// actuation branch from `hf-ctl → Unix socket → dataplane → kFlux`.
#[test]
fn test_daemon_e2e_create_boot_destroy_kflux() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }

    // Ensure the kFlux TEST_MODE module is installed regardless of whether
    // a prior test run (e.g. dataplane_tests) cleaned it up on exit.
    ensure_kflux_loaded_once();

    let simple_boot = guest_app_path("simple_boot");

    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn_with_actuation_backend(cores, ActuationBackend::Kflux);

    let (vm, _vm_id, _vm_uuid) = create_vm(&daemon, "kflux", 1, 32);

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm.clone()).into(),
        elf_path: simple_boot.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(
        boot_resp.success,
        "Boot (kFlux) failed: {:?}",
        boot_resp.message
    );

    // Verify the dataplane did open the kFlux handle (daemon spawned with real kFlux)
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    let info = info_resp.data.as_ref().expect("info data");
    assert_eq!(
        info["kflux_available"], true,
        "expected kFlux to be available with HF_KFLUX_INTEGRATION=1"
    );

    let destroy_resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
    assert!(
        destroy_resp.success,
        "Destroy (kFlux) failed: {:?}",
        destroy_resp.message
    );

    daemon.stop();
}

#[test]
fn test_daemon_e2e_kflux_stop_after_dormant_wake_stays_bounded() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }

    init_test_tracing();
    install_sigusr1_handler();
    ensure_kflux_loaded_once();

    let probe = guest_app_path("blocked_idle_probe");

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for stop-latency daemon e2e test");
        return;
    }

    let _snapshot_guard = ShutdownSnapshotIntervalGuard::set(25);
    let vm_core = cores[0];
    let wake_core = cores[1];
    let daemon = FluxionDaemonHandle::spawn(vec![vm_core, wake_core]);

    let vm = "idle".to_string();
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some(vm.clone()),
        uuid: None,
        labels: Default::default(),
        max_cores: 2,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(
        create_resp.success,
        "Create failed: {:?}",
        create_resp.message
    );

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm.clone()).into(),
        elf_path: probe.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(
        boot_resp.success,
        "Boot (kFlux) failed: {:?}",
        boot_resp.message
    );

    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_output(&daemon, &vm).contains("blocked_idle_probe: ready")
        }),
        "blocked_idle_probe never started. serial='{}'",
        serial_output(&daemon, &vm)
    );

    let wake_resp = daemon.send_cmd(&ApiCommand::Wake {
        vm: vm.into(),
        vcpu_id: 1,
        core_id: wake_core,
    });
    let wake_msg = wake_resp.message.as_deref().unwrap_or("");
    assert!(
        wake_resp.success || wake_msg.contains("active"),
        "Wake (kFlux) failed: {:?}",
        wake_resp.message
    );

    let stop_elapsed = daemon.stop();
    let stop_threshold = Duration::from_millis(500);
    assert!(
        stop_elapsed <= stop_threshold,
        "daemon.stop() took {:?}, expected <= {:?}",
        stop_elapsed,
        stop_threshold
    );
}

// ---------------------------------------------------------------------------
// Test 3 — Reallocation decision reflected in metrics (affinity path)
// ---------------------------------------------------------------------------

/// Boots two VMs (donor BestEffort + recipient LatencyCritical) and verifies
/// that the `Metrics` and `Info` commands return coherent data through the
/// socket after the daemon runs its orchestration loop.
#[test]
fn test_daemon_e2e_metrics_after_two_vms_booted_affinity() {
    let probe = guest_app_path("control_metrics_probe");

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for two-VM daemon e2e test");
        return;
    }

    let daemon = FluxionDaemonHandle::spawn(cores);

    // Create two VMs
    let vm0_name = "be".to_string();
    let vm0 = daemon.send_cmd(&ApiCommand::Create {
        name: Some(vm0_name.clone()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(vm0.success, "Create VM0 failed");
    let vm0_id = vm0.data.as_ref().and_then(|d| d["vm_id"].as_u64()).unwrap() as usize;

    let vm1_name = "lc".to_string();
    let vm1 = daemon.send_cmd(&ApiCommand::Create {
        name: Some(vm1_name.clone()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::LatencyCritical,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(vm1.success, "Create VM1 failed");
    let vm1_id = vm1.data.as_ref().and_then(|d| d["vm_id"].as_u64()).unwrap() as usize;

    // Boot both
    let boot0 = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm0_name.clone()).into(),
        elf_path: probe.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(boot0.success, "Boot VM0 failed: {:?}", boot0.message);

    let boot1 = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm1_name.clone()).into(),
        elf_path: probe.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(boot1.success, "Boot VM1 failed: {:?}", boot1.message);

    // Give the daemon a moment to run its orchestration loop
    thread::sleep(Duration::from_millis(50));

    // ── Metrics for each VM (may be empty if VMs not Running yet) ───────────
    let m0 = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm0_name.into()),
    });
    // Metrics returns success:false only if VM not found or faulted;
    // an empty array is a valid (no running vCPUs) response.
    assert!(
        m0.success
            || m0
                .message
                .as_deref()
                .is_some_and(|m| m.contains("not found")),
        "Metrics VM0 failed unexpectedly: {:?}",
        m0.message
    );

    let m1 = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm1_name.into()),
    });
    assert!(
        m1.success
            || m1
                .message
                .as_deref()
                .is_some_and(|m| m.contains("not found")),
        "Metrics VM1 failed unexpectedly: {:?}",
        m1.message
    );

    // ── Aggregate metrics (all VMs) ─────────────────────────────────────────
    // Only running VMs appear in the array; created-but-not-booted VMs are omitted.
    let mall = daemon.send_cmd(&ApiCommand::Metrics { vm: None });
    assert!(mall.success, "Metrics (all) failed: {:?}", mall.message);
    // We cannot assert length >= 2 here because VMs may be in Created state
    // (no guest binary was available). The important thing is the command
    // succeeded and returned a valid JSON array.
    let all_data = mall
        .data
        .as_ref()
        .and_then(|d| d.as_array())
        .expect("metrics should be an array");
    // If any VMs are Running, validate their priority field
    for entry in all_data {
        if let Some(vm_id_val) = entry["vm_id"].as_u64() {
            if vm_id_val == vm0_id as u64 {
                assert_eq!(entry["priority"], "best_effort", "VM0 priority mismatch");
            } else if vm_id_val == vm1_id as u64 {
                assert_eq!(
                    entry["priority"], "latency_critical",
                    "VM1 priority mismatch"
                );
            }
        }
    }

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 4 — Wake command relay through socket (affinity path)
// ---------------------------------------------------------------------------

/// Verifies that a `Wake` command issued over the socket successfully activates
/// a dormant vCPU on a specific core.
#[test]
fn test_daemon_e2e_wake_cmd_activates_dormant_vcpu() {
    let probe = guest_app_path("blocked_idle_probe");

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 cores for wake cmd daemon e2e test");
        return;
    }

    let vm_core = cores[0];
    let wake_core = cores[1];
    let daemon = FluxionDaemonHandle::spawn(vec![vm_core, wake_core]);

    // Create VM with 2 vCPUs — one will start dormant
    let vm = "wake-target".to_string();
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some(vm.clone()),
        uuid: None,
        labels: Default::default(),
        max_cores: 2,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0, // only 1 core initially
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(
        create_resp.success,
        "Create failed: {:?}",
        create_resp.message
    );

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm.clone()).into(),
        elf_path: probe.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(boot_resp.success, "Boot failed: {:?}", boot_resp.message);

    // vCPU 1 should start dormant — wake it via socket.
    // The orchestrator can have woken it already.
    let wake_resp = daemon.send_cmd(&ApiCommand::Wake {
        vm: vm.into(),
        vcpu_id: 1,
        core_id: wake_core,
    });
    let msg = wake_resp.message.as_deref().unwrap_or("");
    assert!(
        wake_resp.success || msg.contains("from state Activ"),
        "Wake returned unexpected error: {:?}",
        wake_resp.message
    );

    daemon.stop();
}

/// Boots a program in a new VM that has a guarantee for all `cores`, and returns how it
/// ended once the VM has stopped.
fn run_until_it_stops(
    daemon: &FluxionDaemonHandle,
    name: &str,
    cores: usize,
    program: &std::path::Path,
    args: &[&str],
) -> serde_json::Value {
    let resp = create_vm_with_guarantee(daemon, name, cores);
    assert!(resp.success, "Create failed: {:?}", resp.message);
    let resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: name.into(),
        elf_path: program.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: args.iter().map(ToString::to_string).collect(),
        env: Vec::new(),
    });
    assert!(resp.success, "Boot failed: {:?}", resp.message);
    let mut ending = serde_json::Value::Null;
    let stopped = wait_until(Duration::from_secs(20), || {
        let list = daemon.send_cmd(&ApiCommand::List {
            labels: Default::default(),
        });
        let vms = list.data.expect("list data");
        let vm = (vms.as_array().unwrap().iter())
            .find(|vm| vm["name"] == name)
            .expect("the VM stays in the list");
        ending = vm["ending"].clone();
        vm["status"] == "stopped"
    });
    let output = serial_output(daemon, name);
    assert!(stopped, "'{name}' did not stop: {output}");
    ending
}

fn create_vm_with_guarantee(
    daemon: &FluxionDaemonHandle,
    name: &str,
    cores: usize,
) -> fluxion::control::ApiResponse {
    daemon.send_cmd(&ApiCommand::Create {
        name: Some(name.to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: cores,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: cores,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    })
}

/// A VM stops when its program ends, even if another thread still computes. Others can
/// have its cores then, and how it went stays known until someone destroys it.
#[test]
fn test_daemon_e2e_a_vm_stops_with_its_program() {
    check_a_vm_stops_with_its_program(ActuationBackend::Affinity);
}

#[test]
fn test_daemon_e2e_a_vm_stops_with_its_program_kflux() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }
    ensure_kflux_loaded_once();
    check_a_vm_stops_with_its_program(ActuationBackend::Kflux);
}

fn check_a_vm_stops_with_its_program(backend: ActuationBackend) {
    init_test_tracing();
    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for a thread that computes");
        return;
    }
    let daemon = FluxionDaemonHandle::spawn_with_actuation_backend(cores[..2].to_vec(), backend);
    let program = guest_app_path("panic_probe");

    let ending = run_until_it_stops(&daemon, "returns", 2, &program, &["return"]);
    assert_eq!(ending, serde_json::json!({"reason": "exited", "status": 0}));
    // The first VM is still there, but the cores of its guarantee are free.
    let ending = run_until_it_stops(&daemon, "panics", 2, &program, &[]);
    assert_eq!(ending["reason"], "panicked");
    let message = ending["message"].as_str().unwrap();
    assert!(message.contains("on purpose"), "{message}");

    for name in ["returns", "panics"] {
        let output = serial_output(&daemon, name);
        assert!(output.contains("other vCPU busy: true"), "{output}");
        let resp = daemon.send_cmd(&ApiCommand::SetCoreSet {
            vm: name.into(),
            allowed_cores: None,
        });
        assert!(!resp.success, "a stopped VM must not reserve cores again");
        assert!(!create_vm_with_guarantee(&daemon, name, 1).success);
    }
    let info = daemon.send_cmd(&ApiCommand::Info).data.expect("info");
    assert_eq!(info["num_vms"], 2);
    assert_eq!(info["stopped_vms"], 2);

    // To destroy a stopped VM does not take the guarantee of another one.
    assert!(create_vm_with_guarantee(&daemon, "next", 2).success);
    for name in ["returns", "panics"] {
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: name.into() });
        assert!(resp.success, "Destroy failed: {:?}", resp.message);
    }
    assert!(!create_vm_with_guarantee(&daemon, "returns", 2).success);
    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: "next".into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    assert!(create_vm_with_guarantee(&daemon, "returns", 2).success);
    daemon.stop();
}

#[cfg(feature = "std-guests")]
#[test]
fn test_daemon_e2e_reports_the_exit_status() {
    init_test_tracing();
    let Some(&core) = available_cores().first() else {
        eprintln!("SKIP: need a VM-safe core");
        return;
    };
    let daemon = FluxionDaemonHandle::spawn(vec![core]);
    let program = guests::std_guest_path("endings");
    let ending = run_until_it_stops(&daemon, "status", 1, &program, &["exit-status"]);
    assert_eq!(ending, serde_json::json!({"reason": "exited", "status": 4}));
    daemon.stop();
}

/// Threads pinned to two vCPUs take turns on one core. The planner has to give it
/// to the vCPU whose thread is ready: no other vCPU can run that thread.
#[test]
fn test_daemon_e2e_wakes_the_vcpu_that_has_the_pinned_thread() {
    pinned_threads_share_one_core(2, &[]);
}

/// Two of the threads wake each other, so one of them is always ready. The thread on
/// the third vCPU must get the core in between.
#[test]
fn test_daemon_e2e_lets_every_vcpu_with_a_pinned_thread_have_a_turn() {
    pinned_threads_share_one_core(3, &[]);
}

/// The thread that has the core computes until the thread on the other vCPU has run.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_daemon_e2e_a_busy_thread_does_not_keep_the_only_core() {
    pinned_threads_share_one_core(2, &["busy"]);
}

fn pinned_threads_share_one_core(num_vcpus: usize, args: &[&str]) {
    init_test_tracing();
    let probe = guest_app_path("pinned_wake_probe");

    let cores = available_cores();
    if cores.len() < num_vcpus {
        eprintln!("SKIP: need at least {num_vcpus} VM-safe cores for the pinned wake test");
        return;
    }
    let only_core = cores[0];
    let daemon = FluxionDaemonHandle::spawn(cores[..num_vcpus].to_vec());
    let (vm, _vm_id, _vm_uuid) = create_vm(&daemon, "pinned-wake", num_vcpus, 32);
    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: vm.as_str().into(),
        elf_path: probe.to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: args.iter().map(ToString::to_string).collect(),
        env: Vec::new(),
    });
    assert!(boot_resp.success, "Boot failed: {:?}", boot_resp.message);

    // The guest needs all cores until each vCPU has its thread.
    assert!(
        wait_until(Duration::from_secs(10), || {
            serial_output(&daemon, &vm).contains("pinned_wake_probe: ready")
        }),
        "the guest did not start: {}",
        serial_output(&daemon, &vm)
    );
    let resp = daemon.send_cmd(&ApiCommand::SetCoreSet {
        vm: vm.as_str().into(),
        allowed_cores: Some(only_core.to_string()),
    });
    assert!(resp.success, "SetCoreSet failed: {:?}", resp.message);

    let finished = wait_until(Duration::from_secs(30), || {
        serial_output(&daemon, &vm).contains("pinned_wake_probe: ok")
    });
    let metrics = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm.as_str().into()),
    });
    assert!(
        finished,
        "a pinned thread did not run: {}\n{:?}",
        serial_output(&daemon, &vm),
        metrics.data
    );

    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    daemon.stop();
}

/// None of them ever gives way, and they all have the same priority.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_daemon_e2e_busy_vms_share_the_only_core_equally() {
    init_test_tracing();
    let daemon = FluxionDaemonHandle::spawn(available_cores()[..1].to_vec());
    let vms = ["busy-0", "busy-1", "busy-2"];
    for vm in vms {
        create_vm(&daemon, vm, 1, 32);
        let resp = daemon.send_cmd(&ApiCommand::Boot {
            vm: vm.into(),
            elf_path: guest_app_path("adversarial_donor_compute")
                .to_str()
                .unwrap()
                .to_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        });
        assert!(resp.success, "Boot failed: {:?}", resp.message);
    }
    for vm in vms {
        let runs = wait_until(Duration::from_secs(10), || {
            serial_output(&daemon, vm).contains("worker active")
        });
        assert!(runs, "{vm} got no core");
    }

    let core_time = || {
        let stats = daemon
            .send_cmd(&ApiCommand::CoreStats)
            .data
            .expect("core stats");
        let vms = stats["vms"].as_array().expect("VMs").iter();
        vms.map(|vm| {
            let cores = vm["cores"].as_array().expect("cores").iter();
            cores
                .map(|core| core["busy_ns"].as_u64().expect("a time"))
                .sum::<u64>()
        })
        .collect::<Vec<_>>()
    };
    let before = core_time();
    let mut shares = Vec::new();
    let long_enough = wait_until(Duration::from_secs(20), || {
        shares = core_time()
            .iter()
            .zip(&before)
            .map(|(a, b)| a - b)
            .collect();
        shares.iter().sum::<u64>() > 600_000_000
    });
    assert!(long_enough, "{shares:?}");
    let equal_share = shares.iter().sum::<u64>() / 3;
    assert!(
        shares.iter().all(|&share| share > equal_share * 3 / 4),
        "core time in ns: {shares:?}"
    );

    for vm in vms {
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
        assert!(resp.success, "Destroy failed: {:?}", resp.message);
    }
    daemon.stop();
}

/// Two threads that never give way share the only vCPU of a best-effort VM.
#[test]
fn test_daemon_e2e_gives_ready_threads_a_turn() {
    computing_threads_take_turns("movable", 1, ActuationBackend::Affinity);
}

/// A thread's sleep ends while another thread computes on the same vCPU.
#[test]
fn test_daemon_e2e_wakes_a_sleeper_on_a_busy_vcpu() {
    computing_threads_take_turns("sleeper", 1, ActuationBackend::Affinity);
}

/// Two threads compute on the only vCPU. If the sleep of a third one is over when one of
/// them is interrupted, the third one runs before the interrupted one does again.
#[test]
fn test_daemon_e2e_an_interrupted_thread_goes_last() {
    computing_threads_take_turns("sleeper-and-two", 1, ActuationBackend::Affinity);
}

/// The same while the threads cannot be interrupted, so that they give way a moment later.
#[test]
fn test_daemon_e2e_a_thread_with_a_deferred_interrupt_goes_last() {
    computing_threads_take_turns("sleeper-and-two-deferred", 1, ActuationBackend::Affinity);
}

/// One of two vCPUs loses its core while its thread runs. The other vCPU has an empty
/// queue and a thread that never gives way, but it can run both threads.
#[test]
fn test_daemon_e2e_gives_a_thread_without_a_core_a_turn() {
    computing_threads_take_turns("movable", 2, ActuationBackend::Affinity);
}

/// A vCPU gives up its core while its thread sleeps. When the time is up, the other vCPU
/// has the only core of the VM and a thread that never gives way.
#[test]
fn test_daemon_e2e_wakes_a_sleeper_while_its_sibling_computes() {
    computing_threads_take_turns("sleeper-apart", 2, ActuationBackend::Affinity);
}

/// The cases above and pinned threads with kFlux, which interrupts vCPUs and moves cores
/// differently.
#[test]
fn test_daemon_e2e_computing_threads_take_turns_kflux() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }
    ensure_kflux_loaded_once();
    for (threads, num_vcpus) in [
        ("movable", 1),
        ("sleeper", 1),
        ("sleeper-and-two", 1),
        ("sleeper-and-two-deferred", 1),
        ("movable", 2),
        ("sleeper-apart", 2),
        ("pinned", 2),
    ] {
        computing_threads_take_turns(threads, num_vcpus, ActuationBackend::Kflux);
    }
}

/// The guest gets a core for each vCPU at first. If it has two, it then loses one.
fn computing_threads_take_turns(threads: &str, num_vcpus: usize, backend: ActuationBackend) {
    init_test_tracing();
    let cores = available_cores();
    if cores.len() < num_vcpus {
        eprintln!("SKIP: need at least {num_vcpus} VM-safe cores");
        return;
    }
    let daemon =
        FluxionDaemonHandle::spawn_with_actuation_backend(cores[..num_vcpus].to_vec(), backend);
    let (vm, _vm_id, _vm_uuid) = create_vm(&daemon, "time-slice", num_vcpus, 32);
    let resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: vm.as_str().into(),
        elf_path: guest_app_path("time_slice_probe")
            .to_str()
            .unwrap()
            .to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: vec![("THREADS".to_owned(), threads.to_owned())],
    });
    assert!(resp.success, "Boot failed: {:?}", resp.message);

    if num_vcpus > 1 {
        assert!(
            wait_until(Duration::from_secs(10), || {
                serial_output(&daemon, &vm).contains("time_slice_probe: both threads run")
            }),
            "the guest did not start: {}",
            serial_output(&daemon, &vm)
        );
        // A latency-critical VM takes one core, and the other vCPU goes on undisturbed.
        let resp = daemon.send_cmd(&ApiCommand::Create {
            name: Some("taker".to_string()),
            uuid: None,
            labels: Default::default(),
            max_cores: 1,
            memory_mb: 32,
            priority: hyperflux_vmm::orchestrator::VmPriorityClass::LatencyCritical,
            guaranteed_cores: 0,
            spinning_vcpus: 0,
            time_slice_us: None,
            allowed_cores: None,
            net: None,
        });
        assert!(resp.success, "Create failed: {:?}", resp.message);
        let resp = daemon.send_cmd(&ApiCommand::Boot {
            vm: "taker".into(),
            elf_path: guest_app_path("adversarial_donor_compute")
                .to_str()
                .unwrap()
                .to_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        });
        assert!(resp.success, "Boot failed: {:?}", resp.message);
    }

    let finished = wait_until(Duration::from_secs(10), || {
        serial_output(&daemon, &vm).contains("time_slice_probe: ok")
    });
    let metrics = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm.as_str().into()),
    });
    assert!(
        finished,
        "the threads did not take turns as they should: {}\n{:?}",
        serial_output(&daemon, &vm),
        metrics.data
    );

    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    daemon.stop();
}

/// A latency-critical VM takes one of two cores from another VM. One vCPU of that VM
/// runs a pinned thread and has an empty queue, the other one has movable threads. The
/// pinned thread has to go on: nothing else can run it.
#[test]
fn test_daemon_e2e_takes_the_core_that_runs_no_pinned_thread() {
    init_test_tracing();
    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for the pinned run test");
        return;
    }
    let daemon = FluxionDaemonHandle::spawn(cores[..2].to_vec());
    let boot = |vm: &str, probe: &str| {
        let resp = daemon.send_cmd(&ApiCommand::Boot {
            vm: vm.into(),
            elf_path: guest_app_path(probe).to_str().unwrap().to_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        });
        assert!(resp.success, "Boot failed: {:?}", resp.message);
    };
    let (donor, _vm_id, _vm_uuid) = create_vm(&daemon, "pinned-run", 2, 32);
    boot(&donor, "pinned_run_probe");
    let beats = || {
        serial_output(&daemon, &donor)
            .matches("pinned_run_probe: beat")
            .count()
    };
    assert!(
        wait_until(Duration::from_secs(10), || beats() > 0),
        "the guest did not start: {}",
        serial_output(&daemon, &donor)
    );

    let resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some("taker".to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::LatencyCritical,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(resp.success, "Create failed: {:?}", resp.message);
    boot("taker", "adversarial_donor_compute");
    assert!(
        wait_until(Duration::from_secs(10), || {
            !serial_output(&daemon, "taker").is_empty()
        }),
        "the latency-critical VM got no core"
    );

    let before = beats();
    let goes_on = wait_until(Duration::from_secs(10), || beats() > before + 3);
    let metrics = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(donor.as_str().into()),
    });
    assert!(
        goes_on,
        "the pinned thread stands still: {:?}",
        metrics.data
    );

    for vm in [donor.as_str(), "taker"] {
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
        assert!(resp.success, "Destroy failed: {:?}", resp.message);
    }
    daemon.stop();
}

/// Boots a VM with one thread that reads a file all the time and one that computes. Keep
/// the directory as long as the VM.
#[cfg(not(feature = "cooperative-only"))]
fn boot_reader(daemon: &FluxionDaemonHandle, num_vcpus: usize) -> (String, tempfile::TempDir) {
    let (vm, _vm_id, _vm_uuid) = create_vm(daemon, "reader", num_vcpus, 32);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data"), b"a file").unwrap();
    let resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: vm.as_str().into(),
        elf_path: guest_app_path("host_call_probe")
            .to_str()
            .unwrap()
            .to_owned(),
        attached_dirs: vec![hyperflux_vmm::AttachedDirSpec {
            label: "files".to_owned(),
            host_path: dir.path().to_owned(),
        }],
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(resp.success, "Boot failed: {:?}", resp.message);
    expect_reader_to_print(daemon, &vm, "read");
    (vm, dir)
}

/// Expects a thread of the VM to go on.
#[cfg(not(feature = "cooperative-only"))]
fn expect_reader_to_print(daemon: &FluxionDaemonHandle, vm: &str, what: &str) {
    let line = format!("host_call_probe: {what}");
    let count = || serial_output(daemon, vm).matches(&line).count();
    let before = count();
    let goes_on = wait_until(Duration::from_secs(10), || count() >= before + 3);
    let metrics = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm.into()),
    });
    assert!(goes_on, "nothing {what}: {:?}", metrics.data);
}

/// One thread waits on the host. The other one gets the only core for that time, although
/// it is on another vCPU, and never gives it back by itself.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_daemon_e2e_a_vm_computes_during_a_wait_on_the_host() {
    init_test_tracing();
    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: a VM with 2 vCPUs needs 2 VM-safe cores");
        return;
    }
    let daemon = FluxionDaemonHandle::spawn(cores[..2].to_vec());
    let (vm, _files) = boot_reader(&daemon, 2);
    let resp = daemon.send_cmd(&ApiCommand::SetCoreSet {
        vm: vm.as_str().into(),
        allowed_cores: Some(cores[0].to_string()),
    });
    assert!(resp.success, "SetCoreSet failed: {:?}", resp.message);
    for _ in 0..3 {
        ManagedVm::test_configure_host_wait_gate(true);
        assert!(ManagedVm::test_wait_for_host_wait_gate_entry(
            Duration::from_secs(5)
        ));
        expect_reader_to_print(&daemon, &vm, "computed");
        ManagedVm::test_configure_host_wait_gate(false);
        expect_reader_to_print(&daemon, &vm, "read");
    }
    let info = daemon.send_cmd(&ApiCommand::Info).data.expect("info data");
    assert_ne!(info["host_wait_core_releases"], 0, "{info}");

    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    daemon.stop();
}

/// A VM loses its only core while the host waits for a file that it asked for. The other
/// VM gets the core at once, and the first one goes on when a core is free again.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_daemon_e2e_takes_a_core_during_a_wait_on_the_host() {
    init_test_tracing();
    let daemon = FluxionDaemonHandle::spawn(available_cores()[..1].to_vec());
    let (reader, _files) = boot_reader(&daemon, 1);

    ManagedVm::test_configure_host_wait_gate(true);
    assert!(ManagedVm::test_wait_for_host_wait_gate_entry(
        Duration::from_secs(5)
    ));
    let resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some("taker".to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::LatencyCritical,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        allowed_cores: None,
        time_slice_us: None,
        net: None,
    });
    assert!(resp.success, "Create failed: {:?}", resp.message);
    let resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: "taker".into(),
        elf_path: guest_app_path("adversarial_donor_compute")
            .to_str()
            .unwrap()
            .to_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env: Vec::new(),
    });
    assert!(resp.success, "Boot failed: {:?}", resp.message);
    let taken = wait_until(Duration::from_secs(10), || {
        !serial_output(&daemon, "taker").is_empty()
    });
    ManagedVm::test_configure_host_wait_gate(false);
    assert!(taken, "the latency-critical VM got no core during the wait");
    let info = daemon.send_cmd(&ApiCommand::Info).data.expect("info data");
    assert_ne!(info["host_wait_core_releases"], 0, "{info}");

    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: "taker".into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    expect_reader_to_print(&daemon, &reader, "read");

    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: reader.into() });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
    daemon.stop();
}

/// A disk that does not answer must not keep Fluxion from anything else. The VM is gone at
/// once for everyone but the disk, and another one runs on its core.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_daemon_e2e_destroys_a_vm_during_a_wait_on_the_host() {
    init_test_tracing();
    let daemon = FluxionDaemonHandle::spawn(available_cores()[..1].to_vec());
    let recycling = || {
        let info = daemon.send_cmd(&ApiCommand::Info).data.expect("info data");
        info["recycling_vms"].as_u64().expect("a count")
    };
    for _ in 0..3 {
        // The second one has the same name, and maybe the same shell.
        let (reader, _files) = boot_reader(&daemon, 1);
        assert!(wait_until(Duration::from_secs(10), || recycling() == 0));
        ManagedVm::test_configure_host_wait_gate(true);
        assert!(ManagedVm::test_wait_for_host_wait_gate_entry(
            Duration::from_secs(5)
        ));
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: reader.into() });
        assert!(resp.success, "Destroy failed: {:?}", resp.message);
        assert_eq!(recycling(), 1, "its thread still waits");

        let (next, _vm_id, _vm_uuid) = create_vm(&daemon, "next", 1, 32);
        let resp = daemon.send_cmd(&ApiCommand::Boot {
            vm: next.as_str().into(),
            elf_path: guest_app_path("adversarial_donor_compute")
                .to_str()
                .unwrap()
                .to_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        });
        assert!(resp.success, "Boot failed: {:?}", resp.message);
        let runs = wait_until(Duration::from_secs(10), || {
            !serial_output(&daemon, &next).is_empty()
        });
        assert!(runs, "the next VM got no core");
        assert_eq!(recycling(), 1);

        ManagedVm::test_configure_host_wait_gate(false);
        assert!(
            wait_until(Duration::from_secs(10), || recycling() == 0),
            "the VM is still in memory after the wait"
        );
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: next.into() });
        assert!(resp.success, "Destroy failed: {:?}", resp.message);
    }
    daemon.stop();
}

/// Boots a VM with one thread that sleeps for 2 seconds, and waits until it does. A
/// `spinning` VM keeps its core meanwhile.
fn boot_sleeper(daemon: &FluxionDaemonHandle, spinning: bool, args: &[&str]) {
    let resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some("sleeper".to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: spinning.into(),
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(resp.success, "Create failed: {:?}", resp.message);
    let resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: "sleeper".into(),
        elf_path: guest_app_path("sleep_probe").to_str().unwrap().to_owned(),
        attached_dirs: Vec::new(),
        args: args.iter().map(|arg| arg.to_string()).collect(),
        env: Vec::new(),
    });
    assert!(resp.success, "Boot failed: {:?}", resp.message);
    assert!(
        wait_until(Duration::from_secs(10), || {
            serial_output(daemon, "sleeper").contains("sleep_probe: asleep")
        }),
        "the guest did not start: {}",
        serial_output(daemon, "sleeper")
    );
}

/// Expects that the thread wakes up, and not before now.
fn expect_sleeper_to_wake_up(daemon: &FluxionDaemonHandle) {
    let awake = || serial_output(daemon, "sleeper").contains("sleep_probe: ok");
    assert!(
        !awake(),
        "the thread was awake before the vCPU lost its core"
    );
    let finished = wait_until(Duration::from_secs(30), awake);
    let metrics = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some("sleeper".into()),
    });
    assert!(
        finished,
        "the thread woke up too early or never: {} {:?}",
        serial_output(daemon, "sleeper"),
        metrics.data
    );
    let resp = daemon.send_cmd(&ApiCommand::Destroy {
        vm: "sleeper".into(),
    });
    assert!(resp.success, "Destroy failed: {:?}", resp.message);
}

/// A VM needs no core while its threads sleep, and gets one when the time is up.
#[test]
fn test_daemon_e2e_a_vm_that_sleeps_gives_up_its_core() {
    init_test_tracing();
    let daemon = FluxionDaemonHandle::spawn(available_cores()[..1].to_vec());
    boot_sleeper(&daemon, false, &[]);
    let metrics = || {
        let resp = daemon.send_cmd(&ApiCommand::Metrics {
            vm: Some("sleeper".into()),
        });
        resp.data.expect("metrics data")[0].clone()
    };
    assert!(
        wait_until(Duration::from_secs(1), || metrics()["active_core_count"]
            == 0),
        "the VM kept its core: {:#}",
        metrics()
    );
    expect_sleeper_to_wake_up(&daemon);
    daemon.stop();
}

/// A vCPU without a core cannot see that a timed wait is over, and no other vCPU
/// runs its pinned threads. So the host has to wake it when the time is up.
#[test]
fn test_daemon_e2e_wakes_a_parked_vcpu_for_its_pinned_sleeper() {
    take_the_core_from_a_sleeper(&["pinned"]);
}

/// A thread that is not pinned leaves the vCPU that loses its core, so that another one
/// can run it. This does not end its sleep.
#[test]
fn test_daemon_e2e_sleeps_on_when_the_vcpu_loses_its_core() {
    take_the_core_from_a_sleeper(&[]);
}

fn take_the_core_from_a_sleeper(args: &[&str]) {
    init_test_tracing();
    let daemon = FluxionDaemonHandle::spawn(available_cores()[..1].to_vec());
    boot_sleeper(&daemon, true, args);
    let resp = daemon.send_cmd(&ApiCommand::Deschedule {
        vm: "sleeper".into(),
        vcpu_id: 0,
    });
    assert!(resp.success, "Deschedule failed: {:?}", resp.message);
    expect_sleeper_to_wake_up(&daemon);
    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 5 — Info command returns daemon state
// ---------------------------------------------------------------------------

/// Verifies that the `Info` command returns structured daemon state including
/// the correct core counts and VM count.
#[test]
fn test_daemon_e2e_info_reflects_state() {
    let cores = available_cores();
    let vm_core_count = cores.len();
    let daemon = FluxionDaemonHandle::spawn(cores.clone());

    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(info_resp.success, "Info failed: {:?}", info_resp.message);

    let info = info_resp.data.as_ref().expect("info data");

    // Should report 0 managed VMs before any are created
    assert_eq!(
        info["num_vms"].as_u64().unwrap_or(999),
        0,
        "expected 0 managed VMs before any create"
    );

    assert_eq!(
        info["num_vm_cores"].as_u64().unwrap_or(999),
        vm_core_count as u64,
        "num_vm_cores mismatch"
    );

    // Create a VM and verify the count updates
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some("info-vm".to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        time_slice_us: None,
        allowed_cores: None,
        net: None,
    });
    assert!(create_resp.success);

    let info_resp2 = daemon.send_cmd(&ApiCommand::Info);
    let info2 = info_resp2.data.as_ref().expect("info data after create");
    assert_eq!(
        info2["num_vms"].as_u64().unwrap_or(999),
        1,
        "expected 1 managed VM after create"
    );

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 6 — Error handling: destroy non-existent VM
// ---------------------------------------------------------------------------

/// Verifies that the daemon correctly returns an error response for invalid
/// commands (destroying a VM that doesn't exist) rather than panicking or
/// returning a success.
#[test]
fn test_daemon_e2e_error_on_nonexistent_vm() {
    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn(cores);

    // Destroy a VM that was never created
    let resp = daemon.send_cmd(&ApiCommand::Destroy {
        vm: ("missing".to_string()).into(),
    });
    assert!(
        !resp.success,
        "Expected failure for destroying non-existent VM, got: {:?}",
        resp
    );
    let msg = resp.message.as_deref().unwrap_or("");
    assert!(
        msg.contains("not found"),
        "error message should mention 'not found': {msg}"
    );

    // Daemon should still be healthy after the error
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(
        info_resp.success,
        "Info should succeed after invalid command"
    );

    daemon.stop();
}
