//! SIGTERM stops the Fluxion daemon through its orderly shutdown path.
//!
//! Runs the real binary with the affinity backend, so it needs `/dev/kvm`
//! but not kFlux.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn allowed_cpus() -> Vec<usize> {
    // SAFETY: an all-zero `cpu_set_t` is a valid empty set, and the kernel
    // writes at most the size passed.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        assert_eq!(
            libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set),
            0
        );
        (0..libc::CPU_SETSIZE as usize)
            .filter(|cpu| libc::CPU_ISSET(*cpu, &set))
            .collect()
    }
}

fn wait_for(path: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

#[test]
fn sigterm_runs_the_shutdown_path() {
    if !Path::new("/dev/kvm").exists() {
        eprintln!("/dev/kvm missing, skipping");
        return;
    }
    let cpus = allowed_cpus();
    if cpus.len() < 3 {
        eprintln!("need 3 CPUs, have {}; skipping", cpus.len());
        return;
    }
    let dir = std::env::temp_dir().join(format!("fluxion-stop-signal-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let socket = dir.join("fluxion.sock");
    let vm_cores = cpus[2..]
        .iter()
        .map(|cpu| cpu.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_fluxion"))
        .args(["--actuation-backend", "affinity", "--socket"])
        .arg(&socket)
        .args(["--control-core", &cpus[0].to_string()])
        .args(["--dataplane-core", &cpus[1].to_string()])
        .args(["--allowed-cores", &vm_cores])
        .env("RUST_LOG", "fluxion=info")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn fluxion");
    assert!(
        wait_for(&socket, Duration::from_secs(30)),
        "control socket never appeared"
    );

    // SAFETY: signals the child this test spawned.
    assert_eq!(
        unsafe { libc::kill(daemon.id() as libc::pid_t, libc::SIGTERM) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = daemon.try_wait().expect("wait for fluxion") {
            break status;
        }
        if Instant::now() >= deadline {
            daemon.kill().ok();
            panic!("fluxion did not exit within 30 s of SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let mut log = String::new();
    daemon
        .stdout
        .take()
        .expect("stdout")
        .read_to_string(&mut log)
        .expect("read log");
    let left_behind: Vec<_> = std::fs::read_dir(&dir)
        .expect("read temp dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        left_behind.is_empty(),
        "fluxion left {left_behind:?} behind"
    );
    assert!(status.success(), "fluxion exited with {status}: {log}");
    assert!(log.contains("Stop signal received"), "{log}");
    assert!(log.contains("Dataplane loop terminated"), "{log}");
}
