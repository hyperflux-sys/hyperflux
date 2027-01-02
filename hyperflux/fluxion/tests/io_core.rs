//! `--io-core` keeps the threads that read files away from the dataplane and the VMs.
//!
//! Runs the real binary with the affinity backend, so it needs `/dev/kvm` but not kFlux.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn files_have_a_core_of_their_own() {
    let cpus = hyperflux_vmm::VCpu::get_current_affinity().unwrap();
    let &[control, dataplane, files, vms, ..] = &cpus[..] else {
        eprintln!("SKIP: needs 4 CPUs, has {}", cpus.len());
        return;
    };
    if !Path::new("/dev/kvm").exists() {
        eprintln!("SKIP: needs /dev/kvm");
        return;
    }
    let dir = std::env::temp_dir().join(format!("fluxion-io-core-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let socket = dir.join("fluxion.sock");
    let fluxion = |io_core: usize| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_fluxion"));
        command
            .args(["--actuation-backend", "affinity", "--socket"])
            .arg(&socket)
            .args(["--control-core", &control.to_string()])
            .args(["--dataplane-core", &dataplane.to_string()])
            .args(["--io-core", &io_core.to_string()])
            .args(["--allowed-cores", &format!("{files},{vms}")])
            .env("RUST_LOG", "fluxion=info")
            .env("NO_COLOR", "1");
        command
    };

    let refused = fluxion(dataplane).output().unwrap();
    assert_eq!(refused.status.code(), Some(2));
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(message.contains("--io-core"), "{message}");

    let mut daemon = fluxion(files)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !socket.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    let core_of_driver = core_of_thread(daemon.id(), "hf-files");
    // SAFETY: signals the child that this test spawned.
    unsafe { libc::kill(daemon.id() as libc::pid_t, libc::SIGTERM) };
    let mut log = String::new();
    let mut stdout = daemon.stdout.take().unwrap();
    stdout.read_to_string(&mut log).unwrap();
    daemon.wait().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();

    match core_of_driver {
        Some(core) => assert_eq!(core, files.to_string()),
        None => eprintln!("this host has no io_uring"),
    }
    assert!(log.contains(&format!("vm_cores=[{vms}]")), "{log}");
}

/// The cores that the thread with this name may use, like `3` or `0-7`.
fn core_of_thread(process: u32, name: &str) -> Option<String> {
    std::fs::read_dir(format!("/proc/{process}/task"))
        .unwrap()
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("status")).ok())
        .find(|status| status.lines().next() == Some(&format!("Name:\t{name}")))?
        .lines()
        .find_map(|line| Some(line.strip_prefix("Cpus_allowed_list:")?.trim().to_owned()))
}
