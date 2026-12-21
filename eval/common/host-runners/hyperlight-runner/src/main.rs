use std::time::{Duration, Instant};

use hyperlight_host::{MultiUseSandbox, UninitializedSandbox};

fn main() -> hyperlight_host::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.first().map(String::as_str) == Some("--warm-bench") {
        return warm_bench(&args[1..]);
    }

    let guest = args
        .first()
        .cloned()
        .or_else(|| hyperlight_testing::simple_guest_as_string().ok())
        .expect("pass a Hyperlight guest binary path or build simpleguest first");

    let mut sandbox = make_sandbox(guest)?;
    sandbox.call::<i32>("PrintOutput", "MEM_OVERHEAD_HELLO hyperlight\n".to_string())?;
    println!("MEM_OVERHEAD_READY hyperlight");

    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn make_sandbox(guest: String) -> hyperlight_host::Result<MultiUseSandbox> {
    let mut sandbox =
        UninitializedSandbox::new(hyperlight_host::GuestBinary::FilePath(guest), None)?;
    sandbox.register("Sleep5Secs", || {
        std::thread::sleep(Duration::from_secs(5));
        Ok(())
    })?;

    sandbox.evolve()
}

fn warm_bench(args: &[String]) -> hyperlight_host::Result<()> {
    let mut iterations: usize = 10;
    let mut warmup: usize = 2;
    let mut guest: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--iterations" if i + 1 < args.len() => {
                iterations = args[i + 1]
                    .parse()
                    .expect("--iterations must be an integer");
                i += 2;
            }
            "--warmup" if i + 1 < args.len() => {
                warmup = args[i + 1].parse().expect("--warmup must be an integer");
                i += 2;
            }
            value => {
                guest = Some(value.to_string());
                i += 1;
            }
        }
    }

    let guest = guest
        .or_else(|| hyperlight_testing::simple_guest_as_string().ok())
        .expect("pass a Hyperlight guest binary path or build simpleguest first");

    let mut sandbox = make_sandbox(guest)?;
    let snapshot = sandbox.snapshot()?;

    for iteration in 1..=iterations {
        let start = Instant::now();
        sandbox.restore(snapshot.clone())?;
        sandbox.call::<i32>("PrintOutput", "MEM_OVERHEAD_HELLO hyperlight\n".to_string())?;
        let latency_ns = start.elapsed().as_nanos();
        println!(
            "WARM_SAMPLE_NS {} {} {}",
            iteration,
            if iteration <= warmup { 1 } else { 0 },
            latency_ns
        );
    }

    Ok(())
}
