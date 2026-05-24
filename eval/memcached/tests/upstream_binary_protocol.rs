use std::fs::{self, File};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use eval_memcached::client::MemcachedClient;
use eval_memcached::{DriverConfig, run_workload};
use memcached_common::protocol::Status;
use memcached_common::workload::{WorkloadProfile, key_for_id, value_for_key};

#[test]
fn upstream_memcached_speaks_driver_binary_protocol() {
    let Some(bin) = std::env::var_os("MEMCACHED_UPSTREAM_BIN").map(resolve_bin_path) else {
        eprintln!("skipping upstream memcached integration test: MEMCACHED_UPSTREAM_BIN is unset");
        return;
    };
    assert!(
        bin.is_file(),
        "MEMCACHED_UPSTREAM_BIN does not name a file: {}",
        bin.display()
    );

    let port = pick_free_port();
    let addr = format!("127.0.0.1:{port}");
    let temp = test_temp_dir("upstream-memcached-binary-protocol");
    fs::create_dir_all(&temp).expect("create temp dir");
    let _server = UpstreamMemcached::start(&bin, port, &temp, "event");

    let mut client = MemcachedClient::connect(&addr, Duration::from_secs(5))
        .expect("connect to upstream memcached");

    let miss = client.get(1, b"missing").expect("missing get");
    assert_eq!(miss.status, Status::KeyNotFound);
    assert!(miss.server_timing.is_some());
    assert_ne!(miss.server_timing.unwrap().rx_ready_tsc, 0);

    let set = client
        .set(2, b"key-a", b"value-a", 0x1234_5678)
        .expect("set key-a");
    assert_eq!(set.status, Status::NoError);
    assert!(set.server_timing.is_some());

    let hit = client.get(3, b"key-a").expect("get key-a");
    assert_eq!(hit.status, Status::NoError);
    assert_eq!(hit.flags, 0x1234_5678);
    assert_eq!(hit.value, b"value-a");
    assert!(hit.server_timing.is_some());

    let replace = client
        .set(4, b"key-a", b"value-b", 0)
        .expect("replace key-a");
    assert_eq!(replace.status, Status::NoError);
    let replaced = client.get(5, b"key-a").expect("get replaced key-a");
    assert_eq!(replaced.status, Status::NoError);
    assert_eq!(replaced.value, b"value-b");

    let delete = client.delete(6, b"key-a").expect("delete key-a");
    assert_eq!(delete.status, Status::NoError);
    let deleted = client.get(7, b"key-a").expect("get deleted key-a");
    assert_eq!(deleted.status, Status::KeyNotFound);

    let noop = client.noop(8).expect("noop");
    assert_eq!(noop.status, Status::NoError);
    let quit = client.quit(9).expect("quit");
    assert_eq!(quit.status, Status::NoError);

    let driver_out = temp.join("driver");
    let cfg = DriverConfig {
        addr,
        profile: WorkloadProfile::YcsbB,
        keyspace: 32,
        value_bytes: 64,
        cache_mb: 16,
        connections: 2,
        pipeline_window: 2,
        rate_rps: 400.0,
        duration: Duration::from_millis(200),
        warmup_ops: 32,
        seed: 1,
        backend_label: "linux".to_string(),
        server_tsc_khz: Some(1_000_000),
        out_dir: driver_out.clone(),
        ..DriverConfig::default()
    };
    let summary = run_workload(&cfg, None, None).expect("driver workload against upstream");
    assert!(summary.total_ops > 0);
    assert_eq!(summary.errors, 0);
    assert_eq!(summary.server_timing_samples, summary.total_ops);
    assert_eq!(summary.server_rx_ready_timing_samples, summary.total_ops);
    assert!(summary.server_rx_ready_to_reply_start_p99_ns > 0);
    assert!(driver_out.join("raw/latency.csv").is_file());
    assert!(driver_out.join("summary.json").is_file());

    let expected_key = key_for_id(0);
    let expected_value = value_for_key(0, 64, 1);
    let mut check = MemcachedClient::connect(&cfg.addr, Duration::from_secs(5))
        .expect("reconnect for warm key check");
    let got = check.get(10, &expected_key).expect("get warmed key");
    assert_eq!(got.status, Status::NoError);
    assert_eq!(got.value.len(), expected_value.len());

    let _ = fs::remove_dir_all(temp);
}

#[test]
fn upstream_memcached_accepts_kernel_timing_source() {
    let Some(bin) = std::env::var_os("MEMCACHED_UPSTREAM_BIN").map(resolve_bin_path) else {
        eprintln!(
            "skipping upstream memcached kernel timing test: MEMCACHED_UPSTREAM_BIN is unset"
        );
        return;
    };
    assert!(
        bin.is_file(),
        "MEMCACHED_UPSTREAM_BIN does not name a file: {}",
        bin.display()
    );

    let port = pick_free_port();
    let addr = format!("127.0.0.1:{port}");
    let temp = test_temp_dir("upstream-memcached-kernel-timing-source");
    fs::create_dir_all(&temp).expect("create temp dir");
    let _server = UpstreamMemcached::start(&bin, port, &temp, "kernel");

    let mut client = MemcachedClient::connect(&addr, Duration::from_secs(5))
        .expect("connect to upstream memcached");
    let miss = client.get(1, b"missing").expect("missing get");
    assert_eq!(miss.status, Status::KeyNotFound);
    let timing = miss.server_timing.expect("kernel timing extras");
    assert_ne!(timing.rx_ready_tsc, 0);

    let _ = fs::remove_dir_all(temp);
}

struct UpstreamMemcached {
    child: Child,
}

impl UpstreamMemcached {
    fn start(bin: &Path, port: u16, dir: &Path, timing_rx_source: &str) -> Self {
        let log = File::create(dir.join("memcached.log")).expect("create memcached log");
        let err = log.try_clone().expect("clone memcached log");
        let child = Command::new(bin)
            .env("MEMCACHED_BINARY_RESPONSE_TIMING", "1")
            .env(
                "MEMCACHED_BINARY_RESPONSE_TIMING_RX_SOURCE",
                timing_rx_source,
            )
            .args([
                "-l",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-U",
                "0",
                "-m",
                "16",
                "-t",
                "2",
                "-c",
                "128",
            ])
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn upstream memcached");
        Self { child }
    }
}

impl Drop for UpstreamMemcached {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind temporary port");
    listener.local_addr().unwrap().port()
}

fn test_temp_dir(name: &str) -> PathBuf {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!("{name}-{}-{now}", std::process::id()))
}

fn resolve_bin_path(path: std::ffi::OsString) -> PathBuf {
    let path = PathBuf::from(path);
    if path.is_absolute() || path.is_file() {
        return path;
    }
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    repo_root.join(path)
}
