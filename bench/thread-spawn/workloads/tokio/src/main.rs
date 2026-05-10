use std::env;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Instant;

#[derive(Debug, Clone)]
struct Options {
    samples: usize,
    warmup: usize,
    output_dir: PathBuf,
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    spawn_call_ns: u64,
    spawn_to_entry_ns: u64,
    spawn_join_roundtrip_ns: u64,
}

#[derive(Debug, Clone, Copy)]
struct Stats {
    min: u64,
    p50: u64,
    p90: u64,
    p99: u64,
    max: u64,
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

async fn run_once() -> Sample {
    let entry_delta = Arc::new(AtomicU64::new(0));
    let entry_delta_for_task = Arc::clone(&entry_delta);

    let start = Instant::now();
    let task_start = start;
    let handle = tokio::spawn(async move {
        entry_delta_for_task.store(elapsed_ns(task_start), Ordering::Release);
    });
    let after_spawn = elapsed_ns(start);
    handle.await.expect("tokio task panicked");
    let after_join = elapsed_ns(start);

    Sample {
        spawn_call_ns: after_spawn,
        spawn_to_entry_ns: entry_delta.load(Ordering::Acquire),
        spawn_join_roundtrip_ns: after_join,
    }
}

async fn run_config(samples: usize, warmup: usize) -> Vec<Sample> {
    for _ in 0..warmup {
        let _ = run_once().await;
    }

    let mut out = Vec::with_capacity(samples);
    for _ in 0..samples {
        out.push(run_once().await);
    }
    out
}

fn compute_stats(mut values: Vec<u64>) -> Stats {
    assert!(!values.is_empty(), "cannot compute stats for empty values");
    values.sort_unstable();
    let n = values.len();
    Stats {
        min: values[0],
        p50: values[n * 50 / 100],
        p90: values[n * 90 / 100],
        p99: values[n * 99 / 100],
        max: values[n - 1],
    }
}

fn measure_baseline(samples: usize) -> u64 {
    let mut deltas = Vec::with_capacity(samples);
    for _ in 0..samples {
        let start = Instant::now();
        deltas.push(elapsed_ns(start));
    }
    compute_stats(deltas).p50
}

fn write_raw(path: PathBuf, samples: &[Sample]) -> std::io::Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    writeln!(out, "sample,spawn_call,spawn_to_entry,spawn_join_roundtrip")?;
    for (idx, sample) in samples.iter().enumerate() {
        writeln!(
            out,
            "{},{},{},{}",
            idx, sample.spawn_call_ns, sample.spawn_to_entry_ns, sample.spawn_join_roundtrip_ns
        )?;
    }
    Ok(())
}

fn metric_values(samples: &[Sample], metric: &str) -> Vec<u64> {
    samples
        .iter()
        .map(|sample| match metric {
            "spawn_call" => sample.spawn_call_ns,
            "spawn_to_entry" => sample.spawn_to_entry_ns,
            "spawn_join_roundtrip" => sample.spawn_join_roundtrip_ns,
            _ => panic!("unknown metric {metric}"),
        })
        .collect()
}

fn write_metric_row(
    out: &mut BufWriter<File>,
    config: &str,
    metric: &str,
    samples: &[Sample],
    baseline: u64,
) -> std::io::Result<()> {
    let stats = compute_stats(metric_values(samples, metric));
    writeln!(
        out,
        "{},{},{},{},{},{},{},{}",
        config, metric, stats.min, stats.p50, stats.p90, stats.p99, stats.max, baseline
    )
}

fn write_aggregated(path: PathBuf, samples: &[Sample], baseline: u64) -> std::io::Result<()> {
    let mut out = BufWriter::new(File::create(path)?);
    writeln!(out, "config,metric,min,p50,p90,p99,max,baseline_overhead")?;
    for metric in ["spawn_call", "spawn_to_entry", "spawn_join_roundtrip"] {
        write_metric_row(&mut out, "tokio_current_thread", metric, samples, baseline)?;
    }
    Ok(())
}

fn parse_args() -> Result<Options, String> {
    let mut options = Options {
        samples: 1000,
        warmup: 30,
        output_dir: PathBuf::from("."),
    };

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--samples" => {
                let value = args.next().ok_or("--samples requires a value")?;
                options.samples = value
                    .parse::<usize>()
                    .map_err(|err| format!("invalid --samples: {err}"))?;
            }
            "--warmup" => {
                let value = args.next().ok_or("--warmup requires a value")?;
                options.warmup = value
                    .parse::<usize>()
                    .map_err(|err| format!("invalid --warmup: {err}"))?;
            }
            "--output" => {
                options.output_dir = PathBuf::from(args.next().ok_or("--output requires a value")?);
            }
            "--help" | "-h" => {
                println!("Usage: tokio-task-spawn-bench --samples N --warmup N --output DIR");
                std::process::exit(0);
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }

    if options.samples == 0 {
        return Err("--samples must be > 0".to_string());
    }

    Ok(options)
}

fn main() {
    let options = match parse_args() {
        Ok(options) => options,
        Err(err) => {
            eprintln!("[tokio-task-spawn][error] {err}");
            std::process::exit(1);
        }
    };

    fs::create_dir_all(&options.output_dir).expect("create output dir");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build current-thread tokio runtime");

    let samples = runtime.block_on(run_config(options.samples, options.warmup));
    let baseline = measure_baseline(options.samples);
    write_raw(
        options.output_dir.join("raw_tokio_current_thread.csv"),
        &samples,
    )
    .expect("write raw csv");
    write_aggregated(
        options.output_dir.join("aggregated.csv"),
        &samples,
        baseline,
    )
    .expect("write aggregated csv");

    println!(
        "[tokio-task-spawn] wrote {} samples to {}",
        samples.len(),
        options.output_dir.display()
    );
}
