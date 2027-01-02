//! Uses each part of `std` that FluxOS provides. Prints one line for each check
//! and a last line when all of them passed. A failed check panics.
//!
//! `hyperflux-vmm/tests/fluxos_std.rs` runs it with the arguments, environment and
//! files that the checks expect.

use hyperflux_fluxos::thread::THREAD_STACK_SIZE;

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, LazyLock, Mutex, Once, OnceLock, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod before_and_after_main;
mod c;
mod files;
mod random;

// `running_a_process` checks what a program sees that accepts this.
hyperflux_fluxos::accept_unsupported!(fluxos_unsupported_process_spawn);

const SHORT: Duration = Duration::from_millis(5);

fn main() {
    let checks: &[(&str, fn())] = &[
        ("functions before main", before_and_after_main::check_before),
        ("arguments and environment", arguments_and_environment),
        ("standard streams", standard_streams),
        ("floating point", floating_point),
        ("hash maps", hash_maps),
        ("thread results", thread_results),
        ("thread names", thread_names),
        ("scoped threads", scoped_threads),
        ("thread stack size", thread_stack_size),
        ("thread-local variables", thread_local_variables),
        ("thread-local destructors", thread_local_destructors),
        ("mutex", mutex),
        ("condition variable", condition_variable),
        ("condition variable timeout", condition_variable_timeout),
        ("read-write lock", read_write_lock),
        ("barrier", barrier),
        ("channels", channels),
        ("one-time initialization", one_time_initialization),
        ("park", park),
        ("unpark during park", unpark_during_park),
        ("time", time),
        ("wall clock", wall_clock),
        ("running a process", running_a_process),
        ("no network", no_network),
        ("C code", c::code),
        ("locks of C code", c::locks),
        ("random bytes", random::bytes),
        ("packages with random numbers", random::packages),
        ("reading files", files::reading),
        ("seeking in files", files::seeking),
        ("reads of any size", files::reads_of_any_size),
        ("metadata of files", files::metadata),
        ("symlinks", files::symlinks),
        ("directories", files::directories),
        ("names of files", files::names),
        ("errors of files", files::file_errors),
        ("what files cannot do", files::what_files_cannot_do),
        ("files in threads", files::files_in_threads),
        ("file shared by threads", files::file_shared_by_threads),
        ("attached directories", files::attached_directories),
    ];
    for (name, check) in checks {
        check();
        println!("ok: {name}");
    }
    println!("all checks passed");
}

fn arguments_and_environment() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    assert_eq!(arguments, ["first", "two words"]);
    assert_eq!(std::env::var("GREETING").as_deref(), Ok("hello world"));
    assert_eq!(std::env::var("EMPTY").as_deref(), Ok(""));
    assert!(std::env::var("MISSING").is_err());
    assert_eq!(std::env::vars().count(), 2);
    assert_eq!(std::env::consts::OS, "fluxos");
}

fn standard_streams() {
    let mut input = String::new();
    assert_eq!(std::io::stdin().read_to_string(&mut input).unwrap(), 0);
    writeln!(std::io::stdout(), "to standard output").unwrap();
    writeln!(std::io::stderr(), "to standard error").unwrap();
}

fn floating_point() {
    let third = 1.0_f64 / 3.0;
    assert_eq!(format!("{third}"), "0.3333333333333333");
    assert_eq!("2.5e3".parse::<f64>().unwrap(), 2500.0);
    assert_eq!(format!("{:.3}", 2.0_f64.sqrt()), "1.414");
    assert_eq!(format!("{:.3}", 1.0_f64.sin()), "0.841");
}

fn hash_maps() {
    let squares: HashMap<u64, u64> = (0..10_000).map(|n| (n, n * n)).collect();
    assert_eq!(squares.len(), 10_000);
    assert_eq!(squares[&77], 5929);

    // Every map has its own random keys, or a client could choose keys that
    // all collide.
    let hash = |state: std::hash::RandomState| std::hash::BuildHasher::hash_one(&state, 1);
    let hashes: HashSet<u64> = (0..8)
        .map(|_| thread::spawn(move || hash(std::hash::RandomState::new())))
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(hashes.len(), 8);
}

fn thread_results() {
    let threads: Vec<_> = (0..200_u64).map(|n| thread::spawn(move || n * 2)).collect();
    let sum: u64 = threads.into_iter().map(|t| t.join().unwrap()).sum();
    assert_eq!(sum, 200 * 199);
}

fn thread_names() {
    assert_eq!(thread::current().name(), Some("main"));
    let name = thread::Builder::new()
        .name("worker".into())
        .spawn(|| thread::current().name().map(str::to_owned))
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(name.as_deref(), Some("worker"));
}

fn scoped_threads() {
    let mut numbers = [1, 2, 3, 4];
    thread::scope(|scope| {
        for number in &mut numbers {
            scope.spawn(move || *number *= 10);
        }
    });
    assert_eq!(numbers, [10, 20, 30, 40]);
}

fn thread_stack_size() {
    let small = thread::Builder::new().stack_size(16 * 1024).spawn(|| 1);
    assert_eq!(small.unwrap().join().unwrap(), 1);

    let configured: usize = env!("FLUXOS_THREAD_STACK_KB").parse().unwrap();
    assert_eq!(THREAD_STACK_SIZE, configured * 1024);
    // The rest is for the guard page, thread-local variables and calls.
    let deep = thread::spawn(|| {
        let block = [1_u8; THREAD_STACK_SIZE - (32 << 10)];
        std::hint::black_box(&block)[block.len() - 1]
    });
    assert_eq!(deep.join().unwrap(), 1);
    let large = thread::Builder::new().stack_size(8 << 20).spawn(|| 1);
    assert_eq!(large.unwrap_err().kind(), ErrorKind::InvalidInput);
}

/// More than the 16 bytes that a stack is aligned to anyway.
#[repr(align(64))]
struct Aligned(Cell<u64>);

fn thread_local_variables() {
    thread_local! {
        static INITIALIZED: Cell<u64> = const { Cell::new(0x1234_5678_9abc_def0) };
        static ZERO: Cell<[u64; 40]> = const { Cell::new([0; 40]) };
        static ALIGNED: Aligned = const { Aligned(Cell::new(7)) };
        static LAZY: RefCell<Vec<u64>> = RefCell::new(vec![1, 2, 3]);
    }

    let check_and_change = |number: u64| {
        assert_eq!(INITIALIZED.get(), 0x1234_5678_9abc_def0);
        assert_eq!(ZERO.get(), [0; 40]);
        ALIGNED.with(|aligned| {
            assert_eq!((aligned as *const Aligned).addr() % 64, 0);
            assert_eq!(aligned.0.replace(number), 7);
        });
        LAZY.with_borrow_mut(|lazy| {
            assert_eq!(*lazy, [1, 2, 3]);
            lazy.push(number);
        });
        INITIALIZED.set(number);
        ZERO.set([number; 40]);

        // Other threads run in between, on this vCPU and on others.
        for _ in 0..50 {
            thread::yield_now();
            assert_eq!(INITIALIZED.get(), number);
            assert_eq!(ZERO.get(), [number; 40]);
            ALIGNED.with(|aligned| assert_eq!(aligned.0.get(), number));
            LAZY.with_borrow(|lazy| assert_eq!(*lazy, [1, 2, 3, number]));
        }
    };
    // Twice, so that the second threads get stacks that the first ones used.
    for _ in 0..2 {
        let threads: Vec<_> = (0..64)
            .map(|number| thread::spawn(move || check_and_change(number)))
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }
}

fn thread_local_destructors() {
    static DROPPED: AtomicU32 = AtomicU32::new(0);
    struct CountDrop;
    impl Drop for CountDrop {
        fn drop(&mut self) {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
    thread_local!(static COUNTED: CountDrop = const { CountDrop });

    for _ in 0..10 {
        thread::spawn(|| COUNTED.with(|_| ())).join().unwrap();
    }
    assert_eq!(DROPPED.load(Ordering::Relaxed), 10);
}

fn mutex() {
    let count = Arc::new(Mutex::new(0_u64));
    let threads: Vec<_> = (0..16)
        .map(|_| {
            let count = count.clone();
            thread::spawn(move || {
                for round in 0..2_000 {
                    let mut count = count.lock().unwrap();
                    if round % 100 == 0 {
                        // Make others wait for the lock.
                        thread::yield_now();
                    }
                    *count += 1;
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(*count.lock().unwrap(), 32_000);
}

fn condition_variable() {
    let turn = Arc::new((Mutex::new(0_u32), Condvar::new()));
    let players: Vec<_> = (0..2)
        .map(|player| {
            let turn = turn.clone();
            thread::spawn(move || {
                let (turn, changed) = &*turn;
                for _ in 0..500 {
                    let mut turn = changed
                        .wait_while(turn.lock().unwrap(), |turn| *turn % 2 != player)
                        .unwrap();
                    *turn += 1;
                    changed.notify_all();
                }
            })
        })
        .collect();
    for player in players {
        player.join().unwrap();
    }
    assert_eq!(*turn.0.lock().unwrap(), 1_000);
}

fn condition_variable_timeout() {
    let (lock, never) = (Mutex::new(()), Condvar::new());
    let start = Instant::now();
    let (_guard, result) = never
        .wait_timeout_while(lock.lock().unwrap(), SHORT, |_| true)
        .unwrap();
    assert!(result.timed_out());
    assert!(start.elapsed() >= SHORT);
}

fn read_write_lock() {
    let pair = Arc::new(RwLock::new((0_u64, 0_u64)));
    let threads: Vec<_> = (0..12)
        .map(|n| {
            let pair = pair.clone();
            thread::spawn(move || {
                for _ in 0..500 {
                    if n % 4 == 0 {
                        let mut pair = pair.write().unwrap();
                        pair.0 += 1;
                        thread::yield_now();
                        pair.1 += 1;
                    } else {
                        let pair = pair.read().unwrap();
                        assert_eq!(pair.0, pair.1);
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(*pair.read().unwrap(), (1_500, 1_500));
}

fn barrier() {
    let barrier = Arc::new(Barrier::new(8));
    let arrived = Arc::new(AtomicUsize::new(0));
    let leaders: usize = (0..8)
        .map(|_| {
            let (barrier, arrived) = (barrier.clone(), arrived.clone());
            thread::spawn(move || {
                arrived.fetch_add(1, Ordering::SeqCst);
                let leader = barrier.wait().is_leader();
                assert_eq!(arrived.load(Ordering::SeqCst), 8);
                usize::from(leader)
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .sum();
    assert_eq!(leaders, 1);
}

fn channels() {
    let (sender, receiver) = mpsc::channel();
    for n in 0..8_u64 {
        let sender = sender.clone();
        thread::spawn(move || (0..500).for_each(|i| sender.send(n * 500 + i).unwrap()));
    }
    drop(sender);
    assert_eq!(receiver.iter().sum::<u64>(), 4_000 * 3_999 / 2);

    // A full channel makes the sender wait.
    let (sender, receiver) = mpsc::sync_channel(1);
    let producer = thread::spawn(move || (0..500).for_each(|n| sender.send(n).unwrap()));
    assert!(receiver.iter().eq(0..500));
    producer.join().unwrap();

    let (_sender, receiver) = mpsc::channel::<()>();
    assert_eq!(
        receiver.recv_timeout(SHORT),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
}

fn one_time_initialization() {
    static ONCE: Once = Once::new();
    static VALUE: OnceLock<usize> = OnceLock::new();
    static LAZY: LazyLock<String> = LazyLock::new(|| "made once".to_owned());
    static CALLS: AtomicUsize = AtomicUsize::new(0);

    let threads: Vec<_> = (0..16)
        .map(|n| {
            thread::spawn(move || {
                ONCE.call_once(|| {
                    thread::sleep(SHORT);
                    CALLS.fetch_add(1, Ordering::Relaxed);
                });
                assert_eq!(CALLS.load(Ordering::Relaxed), 1);
                assert_eq!(*LAZY, "made once");
                *VALUE.get_or_init(|| n)
            })
        })
        .collect();
    let values: HashSet<usize> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(values.len(), 1);
}

fn park() {
    let sleeper = thread::spawn(|| {
        let start = Instant::now();
        thread::park();
        start.elapsed()
    });
    thread::sleep(SHORT);
    sleeper.thread().unpark();
    sleeper.join().unwrap();

    // An unpark that comes first is kept.
    thread::current().unpark();
    thread::park();
    thread::park_timeout(SHORT);
}

/// Two threads of a pair wake each other just when the other goes to sleep. A
/// lost wake stops both. There are enough pairs to use all vCPUs.
fn unpark_during_park() {
    const PAIRS: usize = 6;
    const ROUNDS: usize = 20_000;

    fn play(turn: &AtomicUsize, player: usize, other: &thread::Thread) {
        for round in (player..ROUNDS).step_by(2) {
            while turn.load(Ordering::Acquire) != round {
                thread::park();
            }
            turn.store(round + 1, Ordering::Release);
            other.unpark();
        }
    }

    thread::scope(|scope| {
        for _ in 0..PAIRS {
            scope.spawn(|| {
                let turn = Arc::new(AtomicUsize::new(0));
                let first = thread::current();
                let second = {
                    let turn = turn.clone();
                    thread::spawn(move || play(&turn, 1, &first))
                };
                play(&turn, 0, second.thread());
                second.join().unwrap();
            });
        }
    });
}

fn time() {
    let start = Instant::now();
    thread::sleep(SHORT);
    assert!(start.elapsed() >= SHORT);

    let times: Vec<Instant> = (0..1_000).map(|_| Instant::now()).collect();
    assert!(times.is_sorted());
}

/// The host compares the printed time with its own.
fn wall_clock() {
    let first = SystemTime::now();
    println!(
        "nanoseconds since 1970: {}",
        first.duration_since(UNIX_EPOCH).unwrap().as_nanos()
    );
    thread::sleep(SHORT);
    // The host's clock may be adjusted a little meanwhile.
    assert!(first.elapsed().unwrap() >= SHORT / 2);
}

/// `network.rs` checks what a VM with a network can do.
fn no_network() {
    let address = (Ipv4Addr::new(10, 0, 0, 1), 80);
    for error in [
        TcpStream::connect(address).unwrap_err(),
        TcpListener::bind((Ipv4Addr::UNSPECIFIED, 80)).unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::NetworkUnreachable);
        assert_eq!(error.to_string(), "the VM has no network (os error 16)");
    }
}

fn running_a_process() {
    let error = std::process::Command::new("ls").spawn().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}
