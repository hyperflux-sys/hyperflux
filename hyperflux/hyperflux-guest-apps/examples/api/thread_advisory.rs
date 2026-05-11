#![no_std]
#![no_main]

use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::fluxos::{
    advisory::{self, TaskClass},
    runtime,
};
use hyperflux_fluxos::{
    available_parallelism, current, hint, serial_println, spawn, spawn_batch, spawn_head,
    spawn_pinned, yield_to_ready,
};

hyperflux_fluxos::entry!(main);

static COMPLETED: AtomicUsize = AtomicUsize::new(0);
static YIELD_TO_READY_ORDER: AtomicUsize = AtomicUsize::new(0);
static CROSS_QUEUE_FIFO_ORDER: AtomicUsize = AtomicUsize::new(0);

fn worker_local() {
    COMPLETED.fetch_add(1, Ordering::SeqCst);
}

fn worker_head() {
    COMPLETED.fetch_add(1, Ordering::SeqCst);
}

fn worker_regular() {
    COMPLETED.fetch_add(1, Ordering::SeqCst);
}

fn worker_batch_a() {
    COMPLETED.fetch_add(1, Ordering::SeqCst);
}

fn worker_batch_b() {
    COMPLETED.fetch_add(1, Ordering::SeqCst);
}

fn worker_yield_to_ready() {
    YIELD_TO_READY_ORDER
        .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
        .expect("yield_to_ready worker should run first");
}

fn worker_fifo_movable_a() {
    CROSS_QUEUE_FIFO_ORDER
        .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
        .expect("first movable worker should run first");
}

fn worker_fifo_movable_b() {
    CROSS_QUEUE_FIFO_ORDER
        .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
        .expect("second movable worker should run before later pinned work");
}

fn worker_fifo_pinned() {
    CROSS_QUEUE_FIFO_ORDER
        .compare_exchange(2, 3, Ordering::SeqCst, Ordering::SeqCst)
        .expect("later pinned worker should run after older movable workers");
}

fn main() {
    let active = available_parallelism();
    let runtime_configured = runtime::configured_vcpus();
    let max = runtime::max_vcpus();
    let capacity = runtime::capacity();

    assert_eq!(active, runtime_configured);
    assert!(max >= active);
    assert_eq!(capacity.configured_vcpus, runtime_configured);
    assert!(capacity.active_vcpus <= capacity.configured_vcpus);
    assert!(capacity.quiesced_vcpus <= capacity.configured_vcpus);
    let _ = current();

    advisory::set_task_class(TaskClass::Background);
    advisory::set_parallelism_hint(0);
    assert_eq!(advisory::task_class(), TaskClass::Background);
    assert_eq!(advisory::parallelism_hint(), 0);

    {
        let _burst = advisory::burst_scope();
        assert_eq!(advisory::task_class(), TaskClass::LatencySensitive);
        assert_eq!(advisory::parallelism_hint(), 1);
        for _ in 0..16 {
            hint::spin_loop();
        }
    }

    assert_eq!(advisory::task_class(), TaskClass::Background);
    assert_eq!(advisory::parallelism_hint(), 0);

    advisory::set_task_class(TaskClass::Default);
    advisory::set_parallelism_hint(7);
    assert_eq!(advisory::task_class(), TaskClass::Default);
    assert_eq!(advisory::parallelism_hint(), 7);

    let yield_peer = spawn_pinned(worker_yield_to_ready).expect("spawn_pinned yield peer failed");
    yield_to_ready();
    assert_eq!(
        YIELD_TO_READY_ORDER.load(Ordering::SeqCst),
        1,
        "yield_to_ready should run already-ready local work before the caller resumes"
    );
    yield_peer.join();

    if active == 1 {
        CROSS_QUEUE_FIFO_ORDER.store(0, Ordering::SeqCst);
        let fifo_movable_a = spawn(worker_fifo_movable_a).expect("spawn fifo movable A failed");
        let fifo_movable_b = spawn(worker_fifo_movable_b).expect("spawn fifo movable B failed");
        let fifo_pinned = spawn_pinned(worker_fifo_pinned).expect("spawn fifo pinned failed");
        yield_to_ready();
        assert_eq!(
            CROSS_QUEUE_FIFO_ORDER.load(Ordering::SeqCst),
            3,
            "yield_to_ready should resume only after older movable and later pinned work drain"
        );
        fifo_movable_a.join();
        fifo_movable_b.join();
        fifo_pinned.join();
        serial_println!("api_thread_advisory: cross-queue-fifo success");
    }

    let local = spawn_pinned(worker_local).expect("spawn_pinned failed");
    let head = spawn_head(worker_head).expect("spawn_head failed");
    let regular = spawn(worker_regular).expect("spawn failed");
    let batch = spawn_batch(&[worker_batch_a, worker_batch_b]).expect("spawn_batch should succeed");

    local.join();
    head.join();
    regular.join();
    for handle in batch {
        handle.join();
    }

    assert_eq!(COMPLETED.load(Ordering::SeqCst), 5);
    serial_println!("api_thread_advisory: success active={} max={}", active, max);
}
