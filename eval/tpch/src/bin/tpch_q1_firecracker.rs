//! Linux/Firecracker TPC-H Q1 server.
//!
//! Uses the same Q1 scan kernel and wire protocol as the FluxOS guest. The
//! only Linux-specific pieces are filesystem dataset loading, std TCP, std
//! timestamps, and `std::thread` fan-out.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tpch_dataset_gen::reference::load_columns;
use tpch_q1_common::{
    build_q1_reply, merge_partials, parse_q1_request, partition_bounds, scan_chunk,
    worker_count_from_max_vcpus, AggAccum, Dataset, N_GROUPS, Q1_PORT, Q1_REPLY_LEN,
    Q1_REQUEST_LEN, SHUTDOWN_SENTINEL,
};

#[derive(Debug)]
struct Args {
    dataset: PathBuf,
    listen: String,
    workers: usize,
}

fn usage() {
    eprintln!("tpch-q1-firecracker --dataset DIR [--listen ADDR:PORT] [--workers N]");
    eprintln!();
    eprintln!("Defaults:");
    eprintln!("  --dataset  $TPCH_DATASET_DIR or eval/tpch/dataset/sf-1");
    eprintln!("  --listen   0.0.0.0:{}", Q1_PORT);
    eprintln!("  --workers  std::thread::available_parallelism()");
}

fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().collect();
    let mut dataset: Option<PathBuf> = std::env::var_os("TPCH_DATASET_DIR").map(PathBuf::from);
    let mut listen = format!("0.0.0.0:{}", Q1_PORT);
    let mut workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let mut i = 1usize;
    while i < raw.len() {
        match raw[i].as_str() {
            "--help" | "-h" => {
                usage();
                std::process::exit(0);
            }
            "--dataset" => {
                i += 1;
                dataset = Some(PathBuf::from(value("--dataset", &raw, i)));
            }
            "--listen" => {
                i += 1;
                listen = value("--listen", &raw, i).to_string();
            }
            "--workers" => {
                i += 1;
                workers = value("--workers", &raw, i).parse().unwrap_or_else(|_| {
                    eprintln!("error: --workers must be a positive integer");
                    std::process::exit(2);
                });
            }
            other => {
                eprintln!("error: unknown argument {other:?}");
                usage();
                std::process::exit(2);
            }
        }
        i += 1;
    }

    Args {
        dataset: dataset.unwrap_or_else(|| PathBuf::from("eval/tpch/dataset/sf-1")),
        listen,
        workers: worker_count_from_max_vcpus(workers),
    }
}

fn value<'a>(flag: &str, args: &'a [String], i: usize) -> &'a str {
    if i >= args.len() {
        eprintln!("error: {flag} requires a value");
        std::process::exit(2);
    }
    &args[i]
}

fn load_dataset(path: &Path) -> std::io::Result<Dataset> {
    let cols = load_columns(path)?;
    let ds = Dataset {
        rows: cols.rows,
        returnflag: cols.returnflag,
        linestatus: cols.linestatus,
        quantity: cols.quantity,
        extendedprice: cols.extendedprice,
        discount: cols.discount,
        tax: cols.tax,
        shipdate: cols.shipdate,
    };
    ds.validate()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(ds)
}

fn execute_q1_std(ds: &Arc<Dataset>, workers: usize) -> [AggAccum; N_GROUPS] {
    let workers = worker_count_from_max_vcpus(workers);
    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let ds_worker = Arc::clone(ds);
        let (start, end) = partition_bounds(ds.rows, workers, worker);
        handles.push(thread::spawn(move || scan_chunk(&ds_worker, start, end)));
    }

    let mut partials = Vec::with_capacity(workers);
    for handle in handles {
        partials.push(handle.join().expect("Q1 worker panicked"));
    }
    merge_partials(&partials)
}

fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> bool {
    let mut got = 0usize;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) | Err(_) => return false,
            Ok(n) => got += n,
        }
    }
    true
}

fn handle_stream(
    mut stream: TcpStream,
    ds: Arc<Dataset>,
    workers: usize,
    shutdown: Arc<AtomicBool>,
) {
    loop {
        let mut req_buf = [0u8; Q1_REQUEST_LEN];
        if !read_exact(&mut stream, &mut req_buf) {
            return;
        }
        let req = parse_q1_request(&req_buf);
        if req.query_id == SHUTDOWN_SENTINEL {
            eprintln!("[tpch-q1-firecracker] shutdown sentinel");
            shutdown.store(true, Ordering::Release);
            return;
        }

        let exec_start_tsc = timestamp_ticks();
        let groups = execute_q1_std(&ds, workers);
        let exec_end_tsc = timestamp_ticks();
        let reply_tsc = timestamp_ticks();
        let mut reply = [0u8; Q1_REPLY_LEN];
        build_q1_reply(
            &mut reply,
            req.query_id,
            req.submit_tsc,
            exec_start_tsc,
            exec_end_tsc,
            reply_tsc,
            &groups,
        );
        if let Err(e) = stream.write_all(&reply) {
            eprintln!("[tpch-q1-firecracker] reply write failed: {e}");
            return;
        }
    }
}

#[inline]
fn timestamp_ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }
}

fn main() -> std::io::Result<()> {
    let args = parse_args();
    let ds = Arc::new(load_dataset(&args.dataset)?);
    eprintln!(
        "[tpch-q1-firecracker] dataset={} rows={} workers={} listen={}",
        args.dataset.display(),
        ds.rows,
        args.workers,
        args.listen
    );

    let listener = TcpListener::bind(&args.listen)?;
    listener.set_nonblocking(true)?;
    let shutdown = Arc::new(AtomicBool::new(false));
    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _addr)) => {
                let ds_conn = Arc::clone(&ds);
                let shutdown_conn = Arc::clone(&shutdown);
                let workers = args.workers;
                thread::spawn(move || handle_stream(stream, ds_conn, workers, shutdown_conn));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => eprintln!("[tpch-q1-firecracker] accept failed: {e}"),
        }
    }
    Ok(())
}
