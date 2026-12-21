#![cfg(feature = "testing")]
//! Real daemon + Python benchmark + two KVM VMs. No kFlux module changes.
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Daemon(Child);
impl Drop for Daemon {
    fn drop(&mut self) {
        // Give Fluxion its normal teardown path before forcing a stuck test down.
        unsafe {
            libc::kill(self.0.id() as i32, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.0.try_wait().expect("wait daemon").is_none() {
            if Instant::now() >= deadline {
                let _ = self.0.kill();
                let _ = self.0.wait();
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[test]
fn cross_vm_benchmark_both_workloads_affinity() {
    let cores = hyperflux_vmm::VCpu::get_current_affinity().expect("CPU affinity");
    assert!(
        cores.len() >= 4,
        "requires four available CPUs and /dev/kvm access"
    );
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let temp = tempfile::tempdir().expect("test directory");
    let socket = temp.path().join("fluxion.sock");
    let log = std::fs::File::create(temp.path().join("fluxion.log")).unwrap();
    let telemetry = temp.path().join("runtime-transfers.jsonl");
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_fluxion"))
            .args(["--actuation-backend", "affinity", "--socket"])
            .arg(&socket)
            .args(["--runtime-transfer-telemetry", "--telemetry-output"])
            .arg(&telemetry)
            .args([
                "--control-core",
                &cores[0].to_string(),
                "--dataplane-core",
                &cores[1].to_string(),
                "--net-core",
                &cores[2].to_string(),
                "--allowed-cores",
                &cores[..4]
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            ])
            .env("HF_DISABLE_WARM_POOL", "1")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("start Fluxion"),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "Fluxion exited before readiness"
        );
        assert!(Instant::now() < deadline, "Fluxion socket timeout");
        std::thread::sleep(Duration::from_millis(10));
    }
    // A `cooperative-only` build cannot take a core from a guest that never
    // yields.
    let workloads: &[&str] = if cfg!(feature = "cooperative-only") {
        &["yielding"]
    } else {
        &["yielding", "non-yielding"]
    };
    for &workload in workloads {
        let out = temp.path().join(workload);
        let result = Command::new("python3")
            .arg(root.join("bench/core-realloc/scripts/hyperflux-cross-vm-client.py"))
            .arg("--socket").arg(&socket)
            .arg("--probe").arg(root.join("hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/core_transfer_probe"))
            .arg("--out-root").arg(&out)
            .args(["--backend", "affinity", "--workload", workload,
                   "--iterations", "100", "--warmup-iterations", "2"])
            .output().expect("run benchmark client");
        assert!(
            result.status.success(),
            "{}\ndaemon log:\n{}",
            format!(
                "{}\nraw attempts: {}",
                String::from_utf8_lossy(&result.stderr),
                std::fs::read_to_string(out.join("samples.jsonl")).unwrap_or_default()
            ),
            std::fs::read_to_string(temp.path().join("fluxion.log")).unwrap()
        );
        let summary: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(out.join("summary.json")).unwrap())
                .unwrap();
        assert_eq!(summary["attempts"], 100);
        assert_eq!(summary["eligible_samples"], 100);
        assert_eq!(summary["workload"], workload);
        if workload == "non-yielding" {
            assert_eq!(summary["paths"]["forced-preempt"], 100);
        }
        println!("{workload}: {summary}");
        let raw = std::fs::read_to_string(out.join("samples.jsonl")).unwrap();
        let rows: Vec<serde_json::Value> = raw
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows.len(), 102);
        for pair in rows.windows(2) {
            assert_eq!(
                pair[0]["command"]["recipient_vm"],
                pair[1]["command"]["donor_vm"]
            );
            assert_eq!(
                pair[0]["response"]["data"]["core_id"],
                pair[1]["response"]["data"]["core_id"]
            );
        }
    }
    // The telemetry writer must not inherit the dataplane core from the thread
    // that starts it. Linux truncates the library's thread name to 15 bytes.
    let writer_affinity: Vec<String> = std::fs::read_dir(format!("/proc/{}/task", daemon.0.id()))
        .unwrap()
        .filter_map(|task| {
            let status = std::fs::read_to_string(task.ok()?.path().join("status")).ok()?;
            let field = |name| status.lines().find_map(|line| line.strip_prefix(name));
            (field("Name:")?.trim() == "tracing-appende")
                .then(|| field("Cpus_allowed_list:").unwrap().trim().to_string())
        })
        .collect();
    assert_eq!(writer_affinity, [cores[0].to_string()]);
    {
        use std::io::{BufRead, BufReader, Write};
        let mut stream = std::os::unix::net::UnixStream::connect(&socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(b"{\"cmd\":\"shutdown\"}\n").unwrap();
        let mut response = String::new();
        BufReader::new(stream).read_line(&mut response).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while daemon.0.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "daemon did not drain telemetry");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    drop(daemon);
    let rows: Vec<serde_json::Value> = std::fs::read_to_string(&telemetry)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        rows.iter()
            .any(|r| r["kind"] == "runtime_transfer_collection"
                && r["dropped_records"] == 0
                && r["write_errors"] == 0)
    );
    let observed: Vec<_> = rows
        .iter()
        .filter(|r| r["kind"] == "runtime_transfer" && r["outcome"] == "observed")
        .collect();
    assert!(
        !observed.is_empty(),
        "no guest-runtime resume evidence: {rows:?}"
    );
    for row in observed {
        assert_eq!(row["endpoint"], "guest_runtime_resume");
        assert!(row["observed_tsc"].as_u64().unwrap() >= row["start_tsc"].as_u64().unwrap());
        assert!(row["guest_resume_tsc_raw"].as_u64().unwrap() > 0);
        assert_eq!(row["schema_version"], 2);
        assert_eq!(row["guest_clock_status"], "valid", "{row}");
        let resume = row["guest_resume_host_tsc"].as_u64().unwrap();
        assert!(resume >= row["start_tsc"].as_u64().unwrap());
        assert!(resume <= row["observed_tsc"].as_u64().unwrap());
        assert_eq!(
            resume,
            row["guest_resume_tsc_raw"]
                .as_u64()
                .unwrap()
                .wrapping_add(row["guest_to_host_tsc_offset"].as_i64().unwrap() as u64)
        );
    }
}
