#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_fluxos::sync::{Barrier, Condvar, Mutex, Notify, Once, Semaphore, WaitQueue};
use hyperflux_fluxos::{serial_println, spawn, time, yield_now};

hyperflux_fluxos::entry!(main);

static WAIT_ONE_QUEUE: WaitQueue = WaitQueue::new();
static WAIT_ONE_READY: AtomicUsize = AtomicUsize::new(0);
static WAIT_ONE_WOKEN: AtomicUsize = AtomicUsize::new(0);

static WAIT_ALL_QUEUE: WaitQueue = WaitQueue::new();
static WAIT_ALL_READY: AtomicUsize = AtomicUsize::new(0);
static WAIT_ALL_WOKEN: AtomicUsize = AtomicUsize::new(0);

static WAIT_TIMEOUT_QUEUE: WaitQueue = WaitQueue::new();
static WAIT_TIMEOUT_STALE_QUEUE: WaitQueue = WaitQueue::new();
static WAIT_TIMEOUT_STALE_DONE: AtomicBool = AtomicBool::new(false);
static WAIT_TIMEOUT_STALE_READY: AtomicBool = AtomicBool::new(false);
static WAIT_TIMEOUT_STALE_WOKE: AtomicBool = AtomicBool::new(false);
static NOTIFY: Notify = Notify::new();

static CONDVAR_READY: Mutex<bool> = Mutex::new(false);
static CONDVAR: Condvar = Condvar::new();
static CONDVAR_STALE_READY: Mutex<bool> = Mutex::new(false);
static CONDVAR_STALE: Condvar = Condvar::new();
static CONDVAR_STALE_TIMEOUT_DONE: AtomicBool = AtomicBool::new(false);
static CONDVAR_STALE_WAITER_READY: AtomicBool = AtomicBool::new(false);
static CONDVAR_STALE_WOKE: AtomicBool = AtomicBool::new(false);
static CONDVAR_PRE_SIGNALED_READY: Mutex<bool> = Mutex::new(false);
static CONDVAR_PRE_SIGNALED: Condvar = Condvar::new();

static TIMEOUT_SEMAPHORE: Semaphore = Semaphore::new(0);
static ACQUIRE_SEMAPHORE: Semaphore = Semaphore::new(0);
static ACQUIRE_DONE: AtomicBool = AtomicBool::new(false);

static BARRIER: Barrier = Barrier::new(3);
static BARRIER_LEADERS: AtomicUsize = AtomicUsize::new(0);

static ONCE_VALUE: Once<u32> = Once::new();
static ONCE_INITS: AtomicUsize = AtomicUsize::new(0);
static ONCE_SEEN: AtomicUsize = AtomicUsize::new(0);

fn wait_one_worker() {
    WAIT_ONE_READY.fetch_add(1, Ordering::SeqCst);
    WAIT_ONE_QUEUE.wait();
    WAIT_ONE_WOKEN.fetch_add(1, Ordering::SeqCst);
}

fn wait_all_worker() {
    WAIT_ALL_READY.fetch_add(1, Ordering::SeqCst);
    WAIT_ALL_QUEUE.wait();
    WAIT_ALL_WOKEN.fetch_add(1, Ordering::SeqCst);
}

fn notify_waker() {
    time::sleep(Duration::from_millis(1));
    NOTIFY.notify_one();
}

fn wait_timeout_stale_timeout_worker() {
    assert!(
        WAIT_TIMEOUT_STALE_QUEUE
            .wait_timeout(Duration::from_millis(2))
            .timed_out()
    );
    WAIT_TIMEOUT_STALE_DONE.store(true, Ordering::Release);
}

fn wait_timeout_stale_waiter_worker() {
    WAIT_TIMEOUT_STALE_READY.store(true, Ordering::Release);
    WAIT_TIMEOUT_STALE_QUEUE.wait();
    WAIT_TIMEOUT_STALE_WOKE.store(true, Ordering::Release);
}

fn condvar_waker() {
    time::sleep(Duration::from_millis(1));
    let mut ready = CONDVAR_READY.lock();
    *ready = true;
    CONDVAR.notify_one();
}

fn condvar_stale_timeout_worker() {
    let ready = CONDVAR_STALE_READY.lock();
    let (ready, timed_out) = CONDVAR_STALE.wait_timeout(ready, Duration::from_millis(2));
    assert!(timed_out.timed_out());
    assert!(!*ready);
    drop(ready);
    CONDVAR_STALE_TIMEOUT_DONE.store(true, Ordering::Release);
}

fn condvar_stale_waiter_worker() {
    CONDVAR_STALE_WAITER_READY.store(true, Ordering::Release);
    let mut ready = CONDVAR_STALE_READY.lock();
    while !*ready {
        ready = CONDVAR_STALE.wait(ready);
    }
    CONDVAR_STALE_WOKE.store(true, Ordering::Release);
}

fn condvar_pre_signaled_worker() {
    let handle = hyperflux_fluxos::thread::current().unpark_handle();
    assert!(
        handle.unpark(),
        "self-unpark should install a park permit on a running thread"
    );
    let ready = CONDVAR_PRE_SIGNALED_READY.lock();
    let (_ready, timed_out) = CONDVAR_PRE_SIGNALED.wait_timeout(ready, Duration::from_millis(20));
    assert!(
        !timed_out.timed_out(),
        "Condvar::wait_timeout must treat a consumed park permit as a wake"
    );
}

fn semaphore_releaser() {
    time::sleep(Duration::from_millis(1));
    TIMEOUT_SEMAPHORE.release();
}

fn semaphore_waiter() {
    ACQUIRE_SEMAPHORE.acquire();
    ACQUIRE_DONE.store(true, Ordering::Release);
}

fn barrier_worker() {
    for _ in 0..2 {
        if BARRIER.wait().is_leader() {
            BARRIER_LEADERS.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn init_once() -> u32 {
    ONCE_INITS.fetch_add(1, Ordering::SeqCst);
    42
}

fn once_worker() {
    let value = ONCE_VALUE.get_or_init(init_once);
    assert_eq!(*value, 42);
    ONCE_SEEN.fetch_add(1, Ordering::SeqCst);
}

fn wait_until_ready(counter: &AtomicUsize, expected: usize) {
    while counter.load(Ordering::SeqCst) < expected {
        yield_now();
    }
    time::sleep(Duration::from_millis(1));
}

fn wait_until_flag(flag: &AtomicBool, timeout: Duration, context: &str) {
    let deadline = time::Instant::now()
        .checked_add(timeout)
        .expect("deadline should be representable");
    while !flag.load(Ordering::Acquire) {
        assert!(time::Instant::now() < deadline, "{}", context);
        yield_now();
    }
}

fn main() {
    let wait_one = spawn(wait_one_worker).expect("wait_one worker should spawn");
    wait_until_ready(&WAIT_ONE_READY, 1);
    assert!(WAIT_ONE_QUEUE.wake_one());
    wait_one.join();
    assert_eq!(WAIT_ONE_WOKEN.load(Ordering::SeqCst), 1);

    let wait_all_a = spawn(wait_all_worker).expect("wait_all worker A should spawn");
    let wait_all_b = spawn(wait_all_worker).expect("wait_all worker B should spawn");
    wait_until_ready(&WAIT_ALL_READY, 2);
    assert_eq!(WAIT_ALL_QUEUE.wake_all(), 2);
    wait_all_a.join();
    wait_all_b.join();
    assert_eq!(WAIT_ALL_WOKEN.load(Ordering::SeqCst), 2);

    assert!(
        WAIT_TIMEOUT_QUEUE
            .wait_timeout(Duration::from_millis(2))
            .timed_out()
    );

    let wait_timeout_stale_timeout =
        spawn(wait_timeout_stale_timeout_worker).expect("stale timeout worker should spawn");
    wait_until_flag(
        &WAIT_TIMEOUT_STALE_DONE,
        Duration::from_millis(20),
        "timed-out WaitQueue waiter should complete",
    );
    let wait_timeout_stale_waiter =
        spawn(wait_timeout_stale_waiter_worker).expect("stale wait worker should spawn");
    wait_until_flag(
        &WAIT_TIMEOUT_STALE_READY,
        Duration::from_millis(20),
        "second WaitQueue waiter should block",
    );
    assert!(
        WAIT_TIMEOUT_STALE_QUEUE.wake_one(),
        "wake_one should find the still-blocked waiter after a timed-out waiter"
    );
    wait_until_flag(
        &WAIT_TIMEOUT_STALE_WOKE,
        Duration::from_millis(20),
        "wake_one should not be absorbed by a stale timed-out WaitQueue waiter",
    );
    wait_timeout_stale_timeout.join();
    wait_timeout_stale_waiter.join();

    assert!(NOTIFY.wait_timeout(Duration::from_millis(2)).timed_out());
    let notify = spawn(notify_waker).expect("notify waker should spawn");
    assert!(
        !NOTIFY.wait_timeout(Duration::from_millis(10)).timed_out(),
        "notify wait_timeout should complete after notify_one"
    );
    notify.join();

    {
        let ready = CONDVAR_READY.lock();
        let (ready, timed_out) = CONDVAR.wait_timeout(ready, Duration::from_millis(2));
        assert!(timed_out.timed_out());
        assert!(!*ready);
    }
    let condvar = spawn(condvar_waker).expect("condvar waker should spawn");
    {
        let mut ready = CONDVAR_READY.lock();
        while !*ready {
            let (next_ready, result) = CONDVAR.wait_timeout(ready, Duration::from_millis(10));
            ready = next_ready;
            assert!(
                !result.timed_out() || *ready,
                "condvar wait_timeout should either wake with ready=true or keep waiting"
            );
        }
    }
    condvar.join();

    let condvar_stale_timeout =
        spawn(condvar_stale_timeout_worker).expect("condvar stale timeout worker should spawn");
    wait_until_flag(
        &CONDVAR_STALE_TIMEOUT_DONE,
        Duration::from_millis(20),
        "timed-out Condvar waiter should complete",
    );
    let condvar_stale_waiter =
        spawn(condvar_stale_waiter_worker).expect("condvar stale waiter should spawn");
    wait_until_flag(
        &CONDVAR_STALE_WAITER_READY,
        Duration::from_millis(20),
        "second Condvar waiter should block",
    );
    {
        let mut ready = CONDVAR_STALE_READY.lock();
        *ready = true;
        CONDVAR_STALE.notify_one();
    }
    wait_until_flag(
        &CONDVAR_STALE_WOKE,
        Duration::from_millis(20),
        "notify_one should not be absorbed by a stale timed-out Condvar waiter",
    );
    condvar_stale_timeout.join();
    condvar_stale_waiter.join();

    let condvar_pre_signaled =
        spawn(condvar_pre_signaled_worker).expect("pre-signaled condvar worker should spawn");
    condvar_pre_signaled.join();

    assert!(
        TIMEOUT_SEMAPHORE
            .acquire_timeout(Duration::from_millis(2))
            .timed_out()
    );
    let releaser = spawn(semaphore_releaser).expect("semaphore releaser should spawn");
    assert!(
        !TIMEOUT_SEMAPHORE
            .acquire_timeout(Duration::from_millis(10))
            .timed_out()
    );
    releaser.join();

    let waiter = spawn(semaphore_waiter).expect("semaphore waiter should spawn");
    time::sleep(Duration::from_millis(1));
    assert!(!ACQUIRE_DONE.load(Ordering::Acquire));
    ACQUIRE_SEMAPHORE.release();
    waiter.join();
    assert!(ACQUIRE_DONE.load(Ordering::Acquire));

    let barrier_a = spawn(barrier_worker).expect("barrier worker A should spawn");
    let barrier_b = spawn(barrier_worker).expect("barrier worker B should spawn");
    for _ in 0..2 {
        if BARRIER.wait().is_leader() {
            BARRIER_LEADERS.fetch_add(1, Ordering::SeqCst);
        }
    }
    barrier_a.join();
    barrier_b.join();
    assert_eq!(BARRIER_LEADERS.load(Ordering::SeqCst), 2);

    let once_a = spawn(once_worker).expect("once worker A should spawn");
    let once_b = spawn(once_worker).expect("once worker B should spawn");
    let value = ONCE_VALUE.get_or_init(init_once);
    assert_eq!(*value, 42);
    ONCE_SEEN.fetch_add(1, Ordering::SeqCst);
    once_a.join();
    once_b.join();
    assert_eq!(ONCE_INITS.load(Ordering::SeqCst), 1);
    assert_eq!(ONCE_SEEN.load(Ordering::SeqCst), 3);

    serial_println!("api_sync: success");
}
