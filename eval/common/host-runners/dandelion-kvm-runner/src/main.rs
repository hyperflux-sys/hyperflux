use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dandelion_commons::records::Recorder;
use dispatcher::queue::{EngineQueue, WorkQueue};
use machine_interface::function_driver::functions::FunctionAlternative;
use machine_interface::function_driver::{ComputeResource, Metadata, WorkDone, WorkToDo};
use machine_interface::machine_config::EngineType;
use machine_interface::memory_domain::{kvm::KvmMemoryDomain, MemoryDomain, MemoryResource};

const DEFAULT_CONTEXT_SIZE: usize = 128 * 1024 * 1024;
const DEFAULT_DOMAIN_POOL_SIZE: usize = 1024 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Cold,
    Warm,
}

struct Config {
    mode: Mode,
    guest: PathBuf,
    iterations: usize,
    warmup: usize,
    prime: usize,
    context_size: usize,
    domain_pool_size: usize,
    core: u8,
    cooldown: Duration,
    hold_after_ready: bool,
}

struct Sample {
    primary_ns: u128,
    vm_start_to_engine_end_ns: u128,
    queue_roundtrip_ns: u128,
    parse_to_engine_end_ns: u128,
    load_to_engine_end_ns: u128,
    engine_ns: u128,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = parse_args()?;
    let guest = cfg.guest.to_string_lossy().into_owned();
    let engine_type = EngineType::Kvm;
    let driver = engine_type.get_driver();
    let domain = Arc::new(KvmMemoryDomain::init(MemoryResource::Anonymous {
        size: cfg.domain_pool_size,
    })?);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;

    match cfg.mode {
        Mode::Cold => {
            for _ in 0..cfg.prime {
                let (_, result) = run_one_cold(
                    &runtime,
                    engine_type,
                    &domain,
                    &guest,
                    cfg.context_size,
                    cfg.core,
                    true,
                )?;
                drop(result);
            }

            let mut held_result: Option<WorkDone> = None;
            for iteration in 1..=cfg.iterations {
                let hold = cfg.hold_after_ready && iteration == cfg.iterations;
                let (sample, result) = run_one_cold(
                    &runtime,
                    engine_type,
                    &domain,
                    &guest,
                    cfg.context_size,
                    cfg.core,
                    !hold,
                )?;
                print_sample(iteration, iteration <= cfg.warmup, &sample);
                if hold {
                    held_result = Some(result);
                } else {
                    drop(result);
                }
                if !cfg.cooldown.is_zero() {
                    std::thread::sleep(cfg.cooldown);
                }
            }

            if cfg.hold_after_ready {
                let _held_result = held_result;
                println!("MEM_OVERHEAD_HELLO dandelion");
                loop {
                    std::thread::sleep(Duration::from_secs(3600));
                }
            }
        }
        Mode::Warm => {
            let work_queue = WorkQueue::init(4096);
            let engine_queue = EngineQueue::init(work_queue.clone(), engine_type);
            driver.start_engine(
                ComputeResource::CPU(cfg.core),
                Box::new(engine_queue.clone()),
            )?;
            let loaded_function = Some(Arc::new(driver.parse_function(guest.clone(), &domain)?));

            for _ in 0..cfg.prime {
                let (_, result) = run_one_on_engine(
                    &runtime,
                    &engine_queue,
                    engine_type,
                    &domain,
                    &guest,
                    cfg.context_size,
                    Mode::Warm,
                    loaded_function.as_ref(),
                )?;
                drop(result);
            }

            let mut held_result: Option<WorkDone> = None;
            for iteration in 1..=cfg.iterations {
                let (sample, result) = run_one_on_engine(
                    &runtime,
                    &engine_queue,
                    engine_type,
                    &domain,
                    &guest,
                    cfg.context_size,
                    Mode::Warm,
                    loaded_function.as_ref(),
                )?;
                print_sample(iteration, iteration <= cfg.warmup, &sample);
                if cfg.hold_after_ready && iteration == cfg.iterations {
                    held_result = Some(result);
                } else {
                    drop(result);
                }
                if !cfg.cooldown.is_zero() {
                    std::thread::sleep(cfg.cooldown);
                }
            }

            if cfg.hold_after_ready {
                let _held_result = held_result;
                println!("MEM_OVERHEAD_HELLO dandelion");
                loop {
                    std::thread::sleep(Duration::from_secs(3600));
                }
            }

            let _ = runtime.block_on(engine_queue.do_work(WorkToDo::Shutdown(engine_type)))?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_one_cold(
    runtime: &tokio::runtime::Runtime,
    engine_type: EngineType,
    domain: &Arc<Box<dyn MemoryDomain>>,
    guest: &str,
    context_size: usize,
    core: u8,
    shutdown: bool,
) -> Result<(Sample, WorkDone), Box<dyn std::error::Error>> {
    let work_queue = WorkQueue::init(4096);
    let engine_queue = EngineQueue::init(work_queue.clone(), engine_type);
    let started = Instant::now();
    engine_type
        .get_driver()
        .start_engine(ComputeResource::CPU(core), Box::new(engine_queue.clone()))?;
    let (mut sample, result) = run_one_on_engine(
        runtime,
        &engine_queue,
        engine_type,
        domain,
        guest,
        context_size,
        Mode::Cold,
        None,
    )?;
    sample.vm_start_to_engine_end_ns = started.elapsed().as_nanos();
    sample.primary_ns = sample.vm_start_to_engine_end_ns;
    if shutdown {
        let _ = runtime.block_on(engine_queue.do_work(WorkToDo::Shutdown(engine_type)))?;
    }
    Ok((sample, result))
}

#[allow(clippy::too_many_arguments)]
fn run_one_on_engine(
    runtime: &tokio::runtime::Runtime,
    engine_queue: &EngineQueue,
    engine_type: EngineType,
    domain: &Arc<Box<dyn MemoryDomain>>,
    guest: &str,
    context_size: usize,
    mode: Mode,
    loaded_function: Option<&Arc<machine_interface::function_driver::functions::Function>>,
) -> Result<(Sample, WorkDone), Box<dyn std::error::Error>> {
    let recorder = Recorder::new(Arc::new("dandelion-kvm".to_string()), Instant::now());
    let alternative = match mode {
        Mode::Cold => FunctionAlternative::new_unloaded(
            engine_type,
            context_size,
            guest.to_string(),
            domain.clone(),
        ),
        Mode::Warm => FunctionAlternative::new_loaded(
            engine_type,
            context_size,
            String::new(),
            domain.clone(),
            loaded_function
                .expect("warm mode requires a loaded function")
                .clone(),
        ),
    };
    let work = WorkToDo::FunctionArguments {
        function_id: Arc::new("dandelion-kvm".to_string()),
        function_alternatives: vec![Arc::new(alternative)],
        input_sets: vec![],
        metadata: Arc::new(Metadata {
            input_sets: vec![],
            output_sets: vec![],
        }),
        caching: mode == Mode::Warm,
        recorder: recorder.get_sub_recorder(),
    };

    let queue_started = Instant::now();
    let result = runtime.block_on(engine_queue.do_work(work))?;
    let queue_roundtrip_ns = queue_started.elapsed().as_nanos();
    let points = parse_recorder_points(&format!("{}", recorder))?;
    let parse_to_engine_end_ns = if mode == Mode::Cold {
        delta_ns(points[3], points[8])
    } else {
        0
    };
    let load_to_engine_end_ns = delta_ns(points[5], points[8]);
    let engine_ns = delta_ns(points[7], points[8]);
    let primary_ns = match mode {
        Mode::Cold => parse_to_engine_end_ns,
        Mode::Warm => load_to_engine_end_ns,
    };

    Ok((
        Sample {
            primary_ns,
            vm_start_to_engine_end_ns: 0,
            queue_roundtrip_ns,
            parse_to_engine_end_ns,
            load_to_engine_end_ns,
            engine_ns,
        },
        result,
    ))
}

fn print_sample(iteration: usize, warmup: bool, sample: &Sample) {
    println!(
        "DANDELION_KVM_SAMPLE_NS iteration={} warmup={} primary_ns={} vm_start_to_engine_end_ns={} queue_roundtrip_ns={} parse_to_engine_end_ns={} load_to_engine_end_ns={} engine_ns={}",
        iteration,
        usize::from(warmup),
        sample.primary_ns,
        sample.vm_start_to_engine_end_ns,
        sample.queue_roundtrip_ns,
        sample.parse_to_engine_end_ns,
        sample.load_to_engine_end_ns,
        sample.engine_ns
    );
}

fn delta_ns(start_us: u128, end_us: u128) -> u128 {
    end_us.saturating_sub(start_us) * 1_000
}

fn parse_recorder_points(text: &str) -> Result<[u128; 10], Box<dyn std::error::Error>> {
    let marker = "\"time_points\": [";
    let start = text
        .find(marker)
        .ok_or_else(|| format!("missing time_points in recorder output: {text}"))?
        + marker.len();
    let end = text[start..]
        .find(']')
        .ok_or_else(|| format!("unterminated time_points in recorder output: {text}"))?
        + start;
    let mut points = [0_u128; 10];
    let parts = text[start..end].split(',').collect::<Vec<_>>();
    if parts.len() != points.len() {
        return Err(format!("expected {} time points, got {}", points.len(), parts.len()).into());
    }
    for (idx, part) in parts.into_iter().enumerate() {
        points[idx] = part.trim().parse::<u128>()?;
    }
    Ok(points)
}

fn parse_args() -> Result<Config, Box<dyn std::error::Error>> {
    let mut mode = None;
    let mut guest = None;
    let mut iterations = 10_usize;
    let mut warmup = 2_usize;
    let mut prime = 0_usize;
    let mut context_size = DEFAULT_CONTEXT_SIZE;
    let mut domain_pool_size = DEFAULT_DOMAIN_POOL_SIZE;
    let mut core = 0_u8;
    let mut cooldown_us = 0_u64;
    let mut hold_after_ready = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--mode" => {
                let raw = args.next().ok_or("--mode requires cold or warm")?;
                mode = Some(match raw.as_str() {
                    "cold" => Mode::Cold,
                    "warm" => Mode::Warm,
                    _ => {
                        return Err(
                            format!("unsupported --mode {raw}; expected cold or warm").into()
                        )
                    }
                });
            }
            "--guest" => guest = Some(PathBuf::from(args.next().ok_or("--guest requires a path")?)),
            "--iterations" => {
                iterations = args
                    .next()
                    .ok_or("--iterations requires a value")?
                    .parse()?
            }
            "--warmup" => warmup = args.next().ok_or("--warmup requires a value")?.parse()?,
            "--prime" => prime = args.next().ok_or("--prime requires a value")?.parse()?,
            "--context-size" => {
                context_size = args
                    .next()
                    .ok_or("--context-size requires a value")?
                    .parse()?
            }
            "--domain-pool-size" => {
                domain_pool_size = args
                    .next()
                    .ok_or("--domain-pool-size requires a value")?
                    .parse()?
            }
            "--core" => core = args.next().ok_or("--core requires a value")?.parse()?,
            "--cooldown-us" => {
                cooldown_us = args
                    .next()
                    .ok_or("--cooldown-us requires a value")?
                    .parse()?
            }
            "--hold-after-ready" => hold_after_ready = true,
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}").into()),
        }
    }

    let guest = guest.ok_or("--guest is required")?;
    if !guest.exists() {
        return Err(format!("guest binary does not exist: {}", guest.display()).into());
    }
    let mode = mode.ok_or("--mode is required")?;
    domain_pool_size = domain_pool_size.max(context_size.saturating_mul(4));

    Ok(Config {
        mode,
        guest,
        iterations,
        warmup,
        prime,
        context_size,
        domain_pool_size,
        core,
        cooldown: Duration::from_micros(cooldown_us),
        hold_after_ready,
    })
}

fn print_help() {
    println!(
        "Usage: dandelion-kvm-runner --mode cold|warm --guest PATH [--iterations N] [--warmup N] [--prime N] [--context-size BYTES] [--domain-pool-size BYTES] [--core ID] [--cooldown-us N] [--hold-after-ready]"
    );
}
