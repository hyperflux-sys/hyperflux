use alloc::alloc::Layout;
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::arch::asm;
use core::mem::size_of;
use core::ops::{Deref, DerefMut};
use core::ptr;
use core::sync::atomic::{
    AtomicBool, AtomicPtr, AtomicU8, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering,
    compiler_fence,
};
use core::time::Duration;

use hyperflux_common::cache::CachePadded;
use hyperflux_common::{
    CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE, CONTROL_PORT, ControlCommand, ControlStatus,
    GUEST_CODE_START, METRICS_BASE, METRICS_BLOCK_SIZE, OLDEST_READY_TSC_EXT_OFFSET, PAGE_SIZE,
    RUNTIME_YIELD_ABI_VERSION, RUNTIME_YIELD_BASE, RUNTIME_YIELD_NONE, RuntimeYieldBlock,
    SLEEP_DEADLINE_NONE, SLEEP_DEADLINES_BASE, SleepDeadlines, VcpuControlTiming,
};

use crate::interrupts::init_interrupts;
use crate::percpu::{
    PREEMPT_OWNER_SCHEDULER, PREEMPT_OWNER_SWITCHING_TO_SCHEDULER,
    PREEMPT_OWNER_SWITCHING_TO_THREAD, PREEMPT_OWNER_THREAD, PerVcpu, exit_preempt_handler,
    forced_preempt_pending, get_percpu, init_percpu, preempt_count_of, rdgsbase,
    reset_preempt_count, take_forced_preempt, this_vcpu_id,
};
use crate::slab::{slab_alloc, slab_free};
use crate::stack_guard::ensure_page_not_present;
#[cfg(feature = "stack-diag")]
use crate::stack_guard::{PagePresenceChange, page_is_present};
#[cfg(feature = "stack-diag")]
use crate::stack_pool::STACK_TCACHE_SHARED;
use crate::stack_pool::{STACK_ALLOCATOR, StackTcacheNode};
use crate::sync::{SpinLock, SpinLockGuard};
#[cfg(feature = "stack-diag")]
use crate::tcache::TcacheLocal;
use crate::tcache::{tcache_alloc_preempt_disabled, tcache_free_preempt_disabled};
use crate::thread::{
    JoinHandle, JoinState, NOT_SLEEPING, SpawnError, THREAD_STACK_SIZE, Thread, ThreadBlockReason,
    ThreadContext, ThreadPlacement, ThreadResumeKind, ThreadState, num_configured_vcpus,
    read_runtime_capacity_snapshot,
};
use crate::thread_alloc::make_thread_tcache;
use crate::wait_list::ThreadRef;
use hyperflux_common::MAX_SUPPORTED_VCPUS;

const RUN_QUEUE_CAPACITY: usize = 32;
pub(crate) const RUNTIME_STACK_SIZE: usize = 64 * 1024;
pub(crate) const PREEMPT_STACK_SIZE: usize = 64 * 1024;
const ASYNC_SAVED_GPR_COUNT: u64 = 15;
#[cfg(any(feature = "debug", feature = "stack-diag"))]
const THREAD_REGISTRY_CAPACITY: usize = 8192;
#[cfg(feature = "stack-diag")]
const STACK_DIAG_RING_LEN: usize = 128;
#[cfg(feature = "stack-diag")]
const STACK_GUARD_PROVENANCE_LEN: usize = 4096;
const HLT_YIELD_NOTIFY_UNINIT: u8 = 0;
const HLT_YIELD_NOTIFY_DISABLED: u8 = 1;
const HLT_YIELD_NOTIFY_ENABLED: u8 = 2;
const SPINNING_VCPUS_UNINIT: usize = usize::MAX;
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static TEST_PROBE_PORT: AtomicU16 = AtomicU16::new(0);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static HLT_YIELD_NOTIFY: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static EXTERNAL_IO_YIELD_WITH_SLEEPERS: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static RUNTIME_YIELD_GEN: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static LOCAL_HANDOFF_QUEUE: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
/// Counts the times a vCPU ran out of stacks. Each vCPU compares it with the
/// value it last answered whenever it enters its scheduler.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static STACK_REQUESTS: AtomicUsize = AtomicUsize::new(0);
/// How long a spawn waits for other vCPUs to share their cached stacks. A vCPU
/// answers when its current thread next stops, which can take this long.
const STACK_WAIT_MS: u64 = 1;
static INITIAL_STACK_POOL_CLEAN: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "stack-diag")]
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static STACK_REENTRY_DIAG: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[cfg(feature = "stack-diag")]
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static STACK_REENTRY_DIAG_PRECHECK: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[cfg(feature = "stack-diag")]
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static STACK_REENTRY_DIAG_PRECHECK_VERBOSE: AtomicU8 = AtomicU8::new(HLT_YIELD_NOTIFY_UNINIT);
#[cfg(feature = "stack-diag")]
static STACK_REENTRY_DIAG_PRINT_LOCK: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_NEXT: AtomicUsize = AtomicUsize::new(0);
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_SEQ: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_ADDR: [AtomicUsize; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicUsize::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_THREAD: [AtomicUsize; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicUsize::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_VCPU: [AtomicUsize; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicUsize::new(usize::MAX) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_CHANGE: [AtomicU8; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicU8::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_SOURCE: [AtomicU8; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicU8::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_STACK_NEXT: [AtomicUsize; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicUsize::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_TSC: [AtomicU64; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicU64::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[cfg(feature = "stack-diag")]
static STACK_GUARD_PROVENANCE_EVENT_SEQ: [AtomicU64; STACK_GUARD_PROVENANCE_LEN] =
    [const { AtomicU64::new(0) }; STACK_GUARD_PROVENANCE_LEN];
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static SPINNING_VCPUS_CONFIG: AtomicUsize = AtomicUsize::new(SPINNING_VCPUS_UNINIT);
// Every vCPU updates this when it becomes resident or gives up its core, so
// it has its own cache lines.
static RESIDENT_VCPUS: CachePadded<AtomicUsize> = CachePadded::new(AtomicUsize::new(0));
// Fatal-path stack ownership diagnostics. This registry is compiled only for
// explicit diagnostic builds so normal benchmark runs do not pay its spawn/free
// overhead.
#[cfg(any(feature = "debug", feature = "stack-diag"))]
static THREAD_REGISTRY: [AtomicPtr<Thread>; THREAD_REGISTRY_CAPACITY] =
    [const { AtomicPtr::new(ptr::null_mut()) }; THREAD_REGISTRY_CAPACITY];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SchedulerStackInitKind {
    InitialBoot,
    Reentry,
}

impl SchedulerStackInitKind {
    #[cfg(feature = "stack-diag")]
    fn label(self) -> &'static str {
        match self {
            Self::InitialBoot => "initial",
            Self::Reentry => "reentry",
        }
    }
}

pub(crate) fn set_initial_stack_pool_clean(clean: bool) {
    INITIAL_STACK_POOL_CLEAN.store(clean, Ordering::Release);
}

fn initial_stack_pool_clean() -> bool {
    INITIAL_STACK_POOL_CLEAN.load(Ordering::Acquire)
}

fn should_zero_scheduler_stack(kind: SchedulerStackInitKind, stack_pool_clean: bool) -> bool {
    !matches!(kind, SchedulerStackInitKind::InitialBoot) || !stack_pool_clean
}

#[cfg(feature = "stack-diag")]
#[derive(Clone, Copy)]
struct StackDiagEvent {
    seq: u64,
    tsc: u64,
    code: u16,
    vcpu: u16,
    thread_id: usize,
    thread_ptr: usize,
    rsp: u64,
    stack_lo: u64,
    stack_hi: u64,
    state: u8,
    resume: u8,
    queued: u8,
    handoff_busy: u8,
    current_ptr: usize,
    post_switch_ptr: usize,
}

#[cfg(feature = "stack-diag")]
impl StackDiagEvent {
    const fn empty() -> Self {
        Self {
            seq: 0,
            tsc: 0,
            code: 0,
            vcpu: 0,
            thread_id: 0,
            thread_ptr: 0,
            rsp: 0,
            stack_lo: 0,
            stack_hi: 0,
            state: 0,
            resume: 0,
            queued: 0,
            handoff_busy: 0,
            current_ptr: 0,
            post_switch_ptr: 0,
        }
    }
}

#[cfg(feature = "stack-diag")]
struct StackDiagRing {
    next: usize,
    seq: u64,
    events: [StackDiagEvent; STACK_DIAG_RING_LEN],
}

#[cfg(feature = "stack-diag")]
impl StackDiagRing {
    const fn new() -> Self {
        Self {
            next: 0,
            seq: 0,
            events: [StackDiagEvent::empty(); STACK_DIAG_RING_LEN],
        }
    }
}

struct SchedulerPreemptGuard;

impl SchedulerPreemptGuard {
    fn new() -> Self {
        crate::percpu::preempt_disable();
        Self
    }
}

impl Drop for SchedulerPreemptGuard {
    fn drop(&mut self) {
        crate::percpu::preempt_enable();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SpawnJoinMode {
    Joinable,
    Detached,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CreateThreadError {
    /// No free stack within reach. Running vCPUs may have some in their caches.
    NoStack,
    Failed,
}

/// Whether `answered` is `request` or a later one. The counter may wrap.
fn stack_request_reached(answered: usize, request: usize) -> bool {
    answered.wrapping_sub(request) as isize >= 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdleWaitReason {
    PlainIdle,
    PacketResidentHold,
    BlockedThreads,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdleWaitAction {
    VoluntaryYield,
    ResidentHold,
}

fn idle_wait_action_for_reason(reason: IdleWaitReason, _spinning_vcpus: usize) -> IdleWaitAction {
    if matches!(reason, IdleWaitReason::PacketResidentHold) {
        return IdleWaitAction::ResidentHold;
    }
    // The managed VMM exits on guest HLT, so a guest-published ActiveHalt is
    // only a transient status pulse unless the host implements an extra halt
    // wait path. Treat all idle waits as explicit yield boundaries instead;
    // the spin-floor guard inside voluntary_yield() preserves configured warm
    // executors, while no-spin Packet guests expose inactive lanes to Fluxion's
    // normal wake/grant path.
    IdleWaitAction::VoluntaryYield
}

fn env_bool_enabled(value: &str) -> bool {
    value == "1"
        || value.eq_ignore_ascii_case("true")
        || value.eq_ignore_ascii_case("yes")
        || value.eq_ignore_ascii_case("on")
}

fn hlt_yield_notify_enabled_from_env(
    explicit_hlt: Option<&str>,
    yield_notify: Option<&str>,
) -> bool {
    if let Some(value) = explicit_hlt {
        return env_bool_enabled(value);
    }
    if let Some(value) = yield_notify {
        return value.eq_ignore_ascii_case("hlt");
    }
    // Fluxion and the unmanaged VMM runner both handle a shared-memory Yield
    // status observed on the subsequent HLT. Default to that one-exit path; the
    // control-port notification is an opt-out fallback.
    true
}

fn hlt_yield_notify_enabled() -> bool {
    match HLT_YIELD_NOTIFY.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let explicit_hlt = crate::fluxos::runtime::internal_env_var("HYPERFLUX_HLT_YIELD_NOTIFY");
    let yield_notify = crate::fluxos::runtime::internal_env_var("HYPERFLUX_YIELD_NOTIFY");
    let enabled = hlt_yield_notify_enabled_from_env(explicit_hlt, yield_notify);
    HLT_YIELD_NOTIFY.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

fn external_io_yield_with_sleepers_enabled() -> bool {
    match EXTERNAL_IO_YIELD_WITH_SLEEPERS.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled =
        crate::fluxos::runtime::internal_env_var("HYPERFLUX_EXTERNAL_IO_YIELD_WITH_SLEEPERS")
            .is_some_and(env_bool_enabled);
    EXTERNAL_IO_YIELD_WITH_SLEEPERS.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

fn runtime_yield_generation_enabled() -> bool {
    match RUNTIME_YIELD_GEN.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled = crate::fluxos::runtime::internal_env_var("HYPERFLUX_RUNTIME_YIELD_GEN")
        .map(env_bool_enabled)
        .unwrap_or(true);
    RUNTIME_YIELD_GEN.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

fn local_handoff_queue_enabled() -> bool {
    match LOCAL_HANDOFF_QUEUE.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled = crate::fluxos::runtime::internal_env_var("HYPERFLUX_LOCAL_HANDOFF_QUEUE")
        .is_some_and(env_bool_enabled);
    LOCAL_HANDOFF_QUEUE.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

#[cfg(feature = "stack-diag")]
fn stack_reentry_diag_enabled() -> bool {
    match STACK_REENTRY_DIAG.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled = crate::fluxos::runtime::internal_env_var("HYPERFLUX_STACK_REENTRY_DIAG")
        .is_some_and(env_bool_enabled);
    STACK_REENTRY_DIAG.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

#[cfg(feature = "stack-diag")]
fn stack_reentry_diag_precheck_enabled() -> bool {
    match STACK_REENTRY_DIAG_PRECHECK.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled = crate::fluxos::runtime::internal_env_var("HYPERFLUX_STACK_REENTRY_DIAG_PRECHECK")
        .map(env_bool_enabled)
        .unwrap_or(true);
    STACK_REENTRY_DIAG_PRECHECK.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

#[cfg(feature = "stack-diag")]
fn stack_reentry_diag_precheck_verbose() -> bool {
    match STACK_REENTRY_DIAG_PRECHECK_VERBOSE.load(Ordering::Acquire) {
        HLT_YIELD_NOTIFY_ENABLED => return true,
        HLT_YIELD_NOTIFY_DISABLED => return false,
        _ => {}
    }

    let enabled =
        crate::fluxos::runtime::internal_env_var("HYPERFLUX_STACK_REENTRY_DIAG_PRECHECK_VERBOSE")
            .map(env_bool_enabled)
            .unwrap_or(true);
    STACK_REENTRY_DIAG_PRECHECK_VERBOSE.store(
        if enabled {
            HLT_YIELD_NOTIFY_ENABLED
        } else {
            HLT_YIELD_NOTIFY_DISABLED
        },
        Ordering::Release,
    );
    enabled
}

#[cfg(feature = "stack-diag")]
fn stack_reentry_diag_try_lock_print() -> bool {
    STACK_REENTRY_DIAG_PRINT_LOCK
        .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_ok()
}

#[cfg(feature = "stack-diag")]
fn stack_reentry_diag_unlock_print() {
    STACK_REENTRY_DIAG_PRINT_LOCK.store(false, Ordering::Release);
}

fn spinning_vcpus_from_env_value(value: Option<&str>, configured_vcpus: usize) -> usize {
    let Some(value) = value else {
        return 0;
    };
    let Ok(parsed) = value.parse::<usize>() else {
        return 0;
    };
    parsed.min(configured_vcpus)
}

fn spinning_vcpus_config() -> usize {
    let cached = SPINNING_VCPUS_CONFIG.load(Ordering::Acquire);
    if cached != SPINNING_VCPUS_UNINIT {
        return cached;
    }

    let value = crate::fluxos::runtime::internal_env_var("HYPERFLUX_SPINNING_VCPUS");
    let configured = spinning_vcpus_from_env_value(value, num_configured_vcpus());
    SPINNING_VCPUS_CONFIG.store(configured, Ordering::Release);
    configured
}

fn try_release_resident_counter_for_voluntary_yield(counter: &AtomicUsize, floor: usize) -> bool {
    loop {
        let current = counter.load(Ordering::Acquire);
        if current == 0 {
            return true;
        }
        if current <= floor {
            return false;
        }
        if counter
            .compare_exchange_weak(current, current - 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return true;
        }
    }
}

fn release_resident_counter(counter: &AtomicUsize) {
    loop {
        let current = counter.load(Ordering::Acquire);
        if current == 0 {
            return;
        }
        if counter
            .compare_exchange_weak(current, current - 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return;
        }
    }
}

fn should_yield_for_external_io_waiters_policy(
    blocked_threads: usize,
    external_io_blocked: usize,
    has_sleepers: bool,
    packet_progress_due: bool,
    yield_with_sleepers: bool,
) -> bool {
    // External Packet waiters depend on host-published progress. If this
    // scheduler has no runnable work and no local Packet work to drain, staying
    // guest-Running in HLT can hide the lane from Fluxion's Packet wake path.
    // The sleeper guard remains the default for generic guest timers, but the
    // diagnostic switch also exposes Packet TCP timer sleepers to that path.
    blocked_threads > 0
        && external_io_blocked > 0
        && (!has_sleepers || yield_with_sleepers)
        && !packet_progress_due
}

fn should_defer_ready_resume(
    post_switch_defer_ready: bool,
    resumed_from_async_interrupt: bool,
    returned_from_async_interrupt: bool,
    ready_work_waiting: bool,
) -> bool {
    ready_work_waiting
        && (post_switch_defer_ready
            || resumed_from_async_interrupt
            || returned_from_async_interrupt)
}

#[repr(u8)]
pub enum TestProbeEvent {
    Armed = 1,
    WakeObserved = 2,
    Completed = 3,
    MovableProgress = 4,
    PinnedClosure = 5,
    PinnedAfterSleep = 6,
}

pub fn configure_test_probe_port(port: u16) {
    TEST_PROBE_PORT.store(port, Ordering::Release);
}

pub fn emit_test_probe_event(event: TestProbeEvent) {
    let port = TEST_PROBE_PORT.load(Ordering::Acquire);
    if port == 0 {
        return;
    }

    let value = ((get_vcpu_id() as u16) << 8) | event as u16;
    unsafe {
        asm!(
            "out dx, ax",
            in("dx") port,
            in("ax") value,
            options(nostack, preserves_flags)
        );
    }
}

struct ThreadBatch {
    head: *mut Thread,
    tail: *mut Thread,
    len: u32,
}

impl ThreadBatch {
    const fn new() -> Self {
        Self {
            head: ptr::null_mut(),
            tail: ptr::null_mut(),
            len: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn len(&self) -> u32 {
        self.len
    }

    fn push_back(&mut self, thread: *mut Thread) {
        debug_assert!(!thread.is_null());
        unsafe {
            (*thread).next = ptr::null_mut();
        }

        if self.tail.is_null() {
            self.head = thread;
            self.tail = thread;
        } else {
            unsafe {
                (*self.tail).next = thread;
            }
            self.tail = thread;
        }
        self.len += 1;
    }

    fn pop_front(&mut self) -> Option<*mut Thread> {
        if self.head.is_null() {
            return None;
        }

        let thread = self.head;
        unsafe {
            self.head = (*thread).next;
            if self.head.is_null() {
                self.tail = ptr::null_mut();
            }
            (*thread).next = ptr::null_mut();
        }
        self.len -= 1;
        Some(thread)
    }

    fn front_ready_tsc(&self) -> Option<u64> {
        if self.head.is_null() {
            None
        } else {
            Some(unsafe { (*self.head).runnable_tsc })
        }
    }

    fn prepare_stolen(&self, target_vcpu: usize) {
        let mut current = self.head;
        while !current.is_null() {
            unsafe {
                debug_assert_eq!(
                    (*current).placement(),
                    ThreadPlacement::Movable,
                    "pinned threads must never be enqueued via steal paths"
                );
                (*current)
                    .home_vcpu_hint
                    .store(target_vcpu, Ordering::Release);
                current = (*current).next;
            }
        }
    }
}

#[repr(C)]
struct RunQueue {
    rq: [*mut Thread; RUN_QUEUE_CAPACITY],
    rq_head: usize,
    rq_len: usize,
    // Holds threads only while the ring is full.
    rq_overflow_head: *mut Thread,
    rq_overflow_tail: *mut Thread,
    total_len: u32,
    runnable_tsc_sum: u128,
    // Counts the `QueueSnapshot`s of a vCPU's two queues, in the movable one.
    snapshots: u64,
}

impl RunQueue {
    const fn new() -> Self {
        Self {
            rq: [ptr::null_mut(); RUN_QUEUE_CAPACITY],
            rq_head: 0,
            rq_len: 0,
            rq_overflow_head: ptr::null_mut(),
            rq_overflow_tail: ptr::null_mut(),
            total_len: 0,
            runnable_tsc_sum: 0,
            snapshots: 0,
        }
    }

    fn enqueue_ready(&mut self, thread: *mut Thread, now_tsc: u64) {
        unsafe {
            (*thread).runnable_tsc = now_tsc;
        }
        self.enqueue_preserving_timestamp(thread);
    }

    fn enqueue_preserving_timestamp(&mut self, thread: *mut Thread) {
        unsafe {
            (*thread).next = ptr::null_mut();
        }
        self.runnable_tsc_sum = self
            .runnable_tsc_sum
            .saturating_add(unsafe { (*thread).runnable_tsc as u128 });

        if self.rq_len < RUN_QUEUE_CAPACITY {
            let idx = (self.rq_head + self.rq_len) % RUN_QUEUE_CAPACITY;
            self.rq[idx] = thread;
            self.rq_len += 1;
            self.total_len += 1;
            return;
        }

        if self.rq_overflow_tail.is_null() {
            self.rq_overflow_head = thread;
            self.rq_overflow_tail = thread;
            self.total_len += 1;
            return;
        }

        unsafe {
            (*self.rq_overflow_tail).next = thread;
        }
        self.rq_overflow_tail = thread;
        self.total_len += 1;
    }

    fn enqueue_front_preserving_timestamp(&mut self, thread: *mut Thread) {
        unsafe {
            (*thread).next = ptr::null_mut();
        }
        self.runnable_tsc_sum = self
            .runnable_tsc_sum
            .saturating_add(unsafe { (*thread).runnable_tsc as u128 });

        if self.rq_len == RUN_QUEUE_CAPACITY {
            // The last ring entry becomes the first overflow entry.
            self.rq_len -= 1;
            let last = self.rq[(self.rq_head + self.rq_len) % RUN_QUEUE_CAPACITY];
            unsafe {
                (*last).next = self.rq_overflow_head;
            }
            self.rq_overflow_head = last;
            if self.rq_overflow_tail.is_null() {
                self.rq_overflow_tail = last;
            }
        }

        self.rq_head = (self.rq_head + RUN_QUEUE_CAPACITY - 1) % RUN_QUEUE_CAPACITY;
        self.rq[self.rq_head] = thread;
        self.rq_len += 1;
        self.total_len += 1;
    }

    fn try_mark_queued(thread: *mut Thread) -> bool {
        unsafe {
            if (*thread)
                .queued
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
            crate::serial_println!(
                "WARN: skipped duplicate batch queue entry thread={} state={:?}",
                (*thread).id,
                (*thread).state()
            );
        }
        false
    }

    fn refill_from_overflow(&mut self) {
        while self.rq_len < RUN_QUEUE_CAPACITY && !self.rq_overflow_head.is_null() {
            let thread = self.rq_overflow_head;
            unsafe {
                self.rq_overflow_head = (*thread).next;
                if self.rq_overflow_head.is_null() {
                    self.rq_overflow_tail = ptr::null_mut();
                }
                (*thread).next = ptr::null_mut();
            }

            let idx = (self.rq_head + self.rq_len) % RUN_QUEUE_CAPACITY;
            self.rq[idx] = thread;
            self.rq_len += 1;
        }
    }

    fn dequeue(&mut self) -> Option<*mut Thread> {
        if self.rq_len == 0 {
            return None;
        }

        let thread = self.rq[self.rq_head];
        self.runnable_tsc_sum = self
            .runnable_tsc_sum
            .saturating_sub(unsafe { (*thread).runnable_tsc as u128 });
        self.rq[self.rq_head] = ptr::null_mut();
        self.rq_head = (self.rq_head + 1) % RUN_QUEUE_CAPACITY;
        self.rq_len -= 1;
        self.total_len -= 1;
        // Fill the slot now. If the next enqueue took it, that thread would run
        // before the ones in the overflow list, and with more yielding threads
        // than slots those would never run.
        self.refill_from_overflow();
        unsafe {
            (*thread).queued.store(false, Ordering::Release);
        }
        Some(thread)
    }

    fn drain_front_to_batch(&mut self, max_count: usize) -> ThreadBatch {
        let mut batch = ThreadBatch::new();
        for _ in 0..max_count {
            match self.dequeue() {
                Some(thread) => batch.push_back(thread),
                None => break,
            }
        }
        batch
    }

    fn drain_all_to_batch(&mut self) -> ThreadBatch {
        self.drain_front_to_batch(self.total_len as usize)
    }

    fn merge_batch_by_ready_tsc(&mut self, mut incoming: ThreadBatch) {
        if incoming.is_empty() {
            return;
        }

        if self.is_empty() {
            while let Some(thread) = incoming.pop_front() {
                if !Self::try_mark_queued(thread) {
                    continue;
                }
                self.enqueue_preserving_timestamp(thread);
            }
            return;
        }

        let mut local = self.drain_all_to_batch();
        while !local.is_empty() || !incoming.is_empty() {
            let next = match (local.front_ready_tsc(), incoming.front_ready_tsc()) {
                (Some(local_tsc), Some(incoming_tsc)) if local_tsc <= incoming_tsc => {
                    local.pop_front()
                }
                (Some(_), Some(_)) => incoming.pop_front(),
                (Some(_), None) => local.pop_front(),
                (None, Some(_)) => incoming.pop_front(),
                (None, None) => None,
            };

            if let Some(thread) = next {
                if !Self::try_mark_queued(thread) {
                    continue;
                }
                self.enqueue_preserving_timestamp(thread);
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    fn len(&self) -> u32 {
        self.total_len
    }

    #[allow(dead_code)]
    fn avg_queue_delay_tsc(&self, now_tsc: u64) -> u64 {
        if self.total_len == 0 {
            return 0;
        }

        let now_total = (now_tsc as u128).saturating_mul(self.total_len as u128);
        let wait_cycles = now_total.saturating_sub(self.runnable_tsc_sum) / self.total_len as u128;
        wait_cycles.min(u64::MAX as u128) as u64
    }

    /// The thread `dequeue` would return next, or null.
    fn head(&self) -> *mut Thread {
        if self.rq_len > 0 {
            self.rq[self.rq_head]
        } else {
            ptr::null_mut()
        }
    }

    /// Return the `runnable_tsc` of the thread at the dequeue-next position.
    ///
    /// O(1): reads `rq[rq_head]`. The ring is empty only if the overflow list is.
    ///
    /// Returns `None` only when the queue is fully empty.
    pub(crate) fn head_ready_tsc(&self) -> Option<u64> {
        let head = self.head();
        if head.is_null() {
            None
        } else {
            Some(unsafe { (*head).runnable_tsc })
        }
    }
}

/// A run queue that other vCPUs can sample without taking its lock.
///
/// An idle vCPU looking for work checks every sibling's movable queue. Taking
/// each lock just to read the length kept those locks contended whenever many
/// vCPUs were idle. Every release of the lock publishes what a scan needs
/// instead. A sample can be stale, so a steal checks the queue again under the
/// lock.
#[repr(C)]
struct SampledRunQueue {
    queue: SpinLock<RunQueue>,
    scan: &'static CachePadded<ScanLine>,
}

/// Everything a sibling reads about a vCPU's movable queue when it looks for
/// work. It is written only when a value changes, so siblings that scan again
/// and again hit in their caches.
struct ScanLine {
    len: AtomicU32,
    /// The head's ready time, `u64::MAX` if the queue is empty.
    head_ready_tsc: AtomicU64,
    head_polls: AtomicBool,
}

impl ScanLine {
    /// Whether the queue had a head that was not polling at the last release.
    fn head_can_run(&self) -> bool {
        self.len.load(Ordering::Relaxed) != 0 && !self.head_polls.load(Ordering::Relaxed)
    }
}

/// One line per vCPU, next to each other and away from everything else. A CPU
/// that reads a line also prefetches the ones that follow. When these lines sat
/// in each vCPU's own state, every scan pulled the owners' queues and locks out
/// of their caches.
static SCAN_LINES: [CachePadded<ScanLine>; MAX_SUPPORTED_VCPUS] = [const {
    CachePadded::new(ScanLine {
        len: AtomicU32::new(0),
        head_ready_tsc: AtomicU64::new(u64::MAX),
        head_polls: AtomicBool::new(false),
    })
}; MAX_SUPPORTED_VCPUS];

/// One bit per vCPU that is parked or has yielded, so siblings drain its whole
/// movable queue. Every vCPU reads this after each thread it runs.
static PARKED_DRAINING: CachePadded<AtomicU64> = CachePadded::new(AtomicU64::new(0));
const _: () = assert!(MAX_SUPPORTED_VCPUS <= u64::BITS as usize);

impl SampledRunQueue {
    const fn new(vcpu_id: usize) -> Self {
        Self {
            queue: SpinLock::new(RunQueue::new()),
            scan: &SCAN_LINES[vcpu_id],
        }
    }

    fn lock(&self) -> SampledRunQueueGuard<'_> {
        SampledRunQueueGuard {
            queue: self.queue.lock(),
            sampled: self,
        }
    }

    /// Length and head ready time (`u64::MAX` if empty) at the last release.
    fn sample(&self) -> (u32, u64) {
        (
            self.scan.len.load(Ordering::Relaxed),
            self.scan.head_ready_tsc.load(Ordering::Relaxed),
        )
    }
}

struct SampledRunQueueGuard<'a> {
    queue: SpinLockGuard<'a, RunQueue>,
    sampled: &'a SampledRunQueue,
}

impl Deref for SampledRunQueueGuard<'_> {
    type Target = RunQueue;

    fn deref(&self) -> &RunQueue {
        &self.queue
    }
}

impl DerefMut for SampledRunQueueGuard<'_> {
    fn deref_mut(&mut self) -> &mut RunQueue {
        &mut self.queue
    }
}

impl Drop for SampledRunQueueGuard<'_> {
    // Runs before the `queue` field drops, so the sample is published while
    // the lock is still held.
    fn drop(&mut self) {
        let scan = self.sampled.scan;
        // Only the lock holder writes these, so a plain check is enough.
        let len = self.queue.len();
        if scan.len.load(Ordering::Relaxed) != len {
            scan.len.store(len, Ordering::Relaxed);
        }
        let head_ready_tsc = self.queue.head_ready_tsc().unwrap_or(u64::MAX);
        if scan.head_ready_tsc.load(Ordering::Relaxed) != head_ready_tsc {
            scan.head_ready_tsc.store(head_ready_tsc, Ordering::Relaxed);
        }
        // `poll_waiting` does not change while a thread is queued.
        let head = self.queue.head();
        let head_polls = !head.is_null() && unsafe { (*head).poll_waiting.load(Ordering::Relaxed) };
        if scan.head_polls.load(Ordering::Relaxed) != head_polls {
            scan.head_polls.store(head_polls, Ordering::Relaxed);
        }
    }
}

struct SleepLinks {
    head: *mut Thread,
}

unsafe impl Send for SleepLinks {}

/// Threads parked with a deadline on one vCPU.
///
/// Only the owning vCPU inserts and expires threads. A thread woken early can
/// resume on another vCPU, so it takes itself off the list, under the lock,
/// before its park returns. No thread stays linked after its wait ends.
struct SleepList {
    links: SpinLock<SleepLinks>,
    len: AtomicUsize,
}

impl SleepList {
    const fn new() -> Self {
        Self {
            links: SpinLock::new(SleepLinks {
                head: ptr::null_mut(),
            }),
            len: AtomicUsize::new(0),
        }
    }

    fn is_empty(&self) -> bool {
        self.len.load(Ordering::Acquire) == 0
    }

    fn insert(&self, vcpu_id: usize, thread: *mut Thread) {
        self.links.with_irqs_off(|links| unsafe {
            debug_assert_eq!((*thread).sleep_vcpu.load(Ordering::Relaxed), NOT_SLEEPING);
            (*thread).sleep_prev = ptr::null_mut();
            (*thread).sleep_next = links.head;
            if !links.head.is_null() {
                (*links.head).sleep_prev = thread;
            }
            links.head = thread;
            (*thread).sleep_vcpu.store(vcpu_id, Ordering::Release);
            self.len.fetch_add(1, Ordering::AcqRel);
        });
    }

    /// Unlinks `thread` if this list, vCPU `vcpu_id`'s, still holds it.
    fn remove(&self, vcpu_id: usize, thread: *mut Thread) {
        self.links.with_irqs_off(|links| unsafe {
            if (*thread).sleep_vcpu.load(Ordering::Relaxed) == vcpu_id {
                self.unlink(links, thread);
            }
        });
    }

    unsafe fn unlink(&self, links: &mut SleepLinks, thread: *mut Thread) {
        unsafe {
            let (prev, next) = ((*thread).sleep_prev, (*thread).sleep_next);
            if prev.is_null() {
                links.head = next;
            } else {
                (*prev).sleep_next = next;
            }
            if !next.is_null() {
                (*next).sleep_prev = prev;
            }
            (*thread).sleep_next = ptr::null_mut();
            (*thread).sleep_prev = ptr::null_mut();
            (*thread).sleep_vcpu.store(NOT_SLEEPING, Ordering::Release);
        }
        self.len.fetch_sub(1, Ordering::AcqRel);
    }

    /// When the first timed wait on this list ends, in guest TSC. Leaves out
    /// threads that a waker already made ready.
    fn first_deadline(&self) -> Option<u64> {
        if self.is_empty() {
            return None;
        }
        self.links.with_irqs_off(|links| {
            let mut first = None;
            let mut current = links.head;
            while !current.is_null() {
                let thread = unsafe { &*current };
                let deadline_tsc = thread.parked_deadline_tsc.load(Ordering::Acquire) as u64;
                if thread.state() == ThreadState::Blocked && deadline_tsc != 0 {
                    first = Some(first.map_or(deadline_tsc, |first: u64| first.min(deadline_tsc)));
                }
                current = thread.sleep_next;
            }
            first
        })
    }

    /// Makes ready and unlinks every blocked thread that `wants` accepts. The
    /// caller owns the returned threads and has to enqueue them.
    fn take_ready(&self, wants: impl Fn(&Thread) -> bool) -> TakenSleepers {
        let mut taken = TakenSleepers {
            head: ptr::null_mut(),
        };
        self.links.with_irqs_off(|links| {
            let mut current = links.head;
            while !current.is_null() {
                unsafe {
                    let next = (*current).sleep_next;
                    if wants(&*current)
                        && (*current)
                            .compare_exchange_state(ThreadState::Blocked, ThreadState::Ready)
                            .is_ok()
                    {
                        self.unlink(links, current);
                        (*current).sleep_next = taken.head;
                        taken.head = current;
                    }
                    current = next;
                }
            }
        });
        taken
    }
}

/// Threads taken off a sleep list, chained through `sleep_next`. Whoever took
/// them won their Blocked-to-Ready transition, so nothing else touches them.
struct TakenSleepers {
    head: *mut Thread,
}

impl Iterator for TakenSleepers {
    type Item = *mut Thread;

    fn next(&mut self) -> Option<*mut Thread> {
        let thread = self.head;
        if thread.is_null() {
            return None;
        }
        unsafe {
            self.head = (*thread).sleep_next;
            (*thread).sleep_next = ptr::null_mut();
        }
        Some(thread)
    }
}

#[inline]
fn read_tsc() -> u64 {
    let lo: u32;
    let hi: u32;
    unsafe {
        asm!("rdtsc", out("eax") lo, out("edx") hi, options(nomem, nostack, preserves_flags))
    };
    ((hi as u64) << 32) | lo as u64
}

#[inline]
fn cycles_to_ns(cycles: u64, tsc_khz: u64) -> u64 {
    if tsc_khz == 0 {
        return 0;
    }

    ((cycles as u128)
        .saturating_mul(1_000_000)
        .saturating_div(tsc_khz as u128))
    .min(u64::MAX as u128) as u64
}

#[inline]
fn duration_to_cycles(duration: Duration, tsc_khz: u64) -> u64 {
    if tsc_khz == 0 {
        return 0;
    }

    let nanos = duration.as_nanos();
    nanos
        .saturating_mul(tsc_khz as u128)
        .saturating_div(1_000_000)
        .min(u64::MAX as u128) as u64
}

#[inline]
fn write_timing_word(block: *mut hyperflux_common::VcpuControlBlock, word_idx: usize, value: u32) {
    let base = unsafe { ptr::addr_of_mut!((*block).extension_bytes).cast::<u8>() };
    unsafe {
        ptr::write_volatile(
            base.add(VcpuControlTiming::word_byte_offset(word_idx))
                .cast::<u32>(),
            value,
        );
    }
}

#[inline]
fn write_timing_u64(
    block: *mut hyperflux_common::VcpuControlBlock,
    byte_offset: usize,
    value: u64,
) {
    let bytes = value.to_le_bytes();
    let word_idx = VcpuControlTiming::word_index(byte_offset);
    write_timing_word(
        block,
        word_idx,
        u32::from_le_bytes(bytes[0..4].try_into().unwrap()),
    );
    write_timing_word(
        block,
        word_idx + 1,
        u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
    );
}

fn write_timing_snapshot(
    block: *mut hyperflux_common::VcpuControlBlock,
    timing: VcpuControlTiming,
) {
    write_timing_word(
        block,
        VcpuControlTiming::EVENT_SEQ_WORD_INDEX,
        VcpuControlTiming::encode_event_seq(timing.event_seq, true),
    );
    compiler_fence(Ordering::Release);

    write_timing_u64(
        block,
        VcpuControlTiming::INACTIVE_QUEUE_DELAY_OFFSET,
        timing.inactive_queue_delay_ns,
    );
    write_timing_u64(
        block,
        VcpuControlTiming::LAST_PARK_LATENCY_OFFSET,
        timing.last_park_latency_ns,
    );

    compiler_fence(Ordering::Release);
    write_timing_word(
        block,
        VcpuControlTiming::EVENT_SEQ_WORD_INDEX,
        VcpuControlTiming::encode_event_seq(timing.event_seq, false),
    );
}

/// What the host has to know about the two run queues of a vCPU, at one moment.
struct QueueSnapshot {
    /// A later snapshot of the same queues has a higher number.
    number: u64,
    depth: u32,
    queue_delay_ns: u64,
    /// `u64::MAX` if both queues are empty.
    oldest_ready_tsc: u64,
}

struct SchedulerMetricsState {
    /// The number of the newest `QueueSnapshot` that the host got.
    published_snapshot: u64,
    queue_delay_ns: u64,
    inactive_queue_delay_ns: u64,
    last_park_latency_ns: u64,
    yield_count: u64,
    steal_count: u64,
    event_seq: u32,
}

impl SchedulerMetricsState {
    const fn new() -> Self {
        Self {
            published_snapshot: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            last_park_latency_ns: 0,
            yield_count: 0,
            steal_count: 0,
            event_seq: 0,
        }
    }
}

#[repr(C)]
pub struct Scheduler {
    vcpu_id: usize,
    pub(crate) current: *mut Thread,
    // Thread that has switched away but must be processed after the scheduler
    // context is live again. Keeps in-flight stacks out of remote wake/steal paths.
    post_switch_current: *mut Thread,
    // Other vCPUs lock these to wake or steal threads. Each queue has its own
    // cache lines, apart from each other and from the owner-only fields. Idle
    // vCPUs read the movable queue's sample without locking it.
    movable_run_queue: CachePadded<SampledRunQueue>,
    pinned_run_queue: CachePadded<SpinLock<RunQueue>>,
    // Threads that resume on another vCPU lock this to take themselves off.
    sleepers: CachePadded<SleepList>,
    // Whether the host sees a deadline in this vCPU's entry of `SleepDeadlines`.
    sleep_deadline_published: bool,
    blocked_threads: AtomicUsize,
    external_io_blocked_threads: AtomicUsize,
    next_thread_id: usize,
    scheduler_context: ThreadContext,
    runtime_stack_base: *mut u8,
    preempt_stack_base: *mut u8,
    boot_context: ThreadContext,
    boot_pending: bool,
    park_requested: bool,
    // Scheduler-local continuations that should run after already-ready local
    // work without publishing through normal run queues. This is intentionally
    // private until a park boundary flushes it; it is for short same-vCPU
    // handoff/lifecycle cases, not a general run queue.
    local_handoff_queue: ThreadBatch,
    post_switch_defer_ready: bool,
    metrics: SpinLock<SchedulerMetricsState>,
    park_request_observed_tsc: u64,
    resident_accounted: bool,
    runtime_yield_generation: u64,
    tsc_khz: u64,
    // The last `STACK_REQUESTS` value this vCPU answered. A vCPU that waits
    // for stacks reads it.
    answered_stack_request: AtomicUsize,
    #[cfg(feature = "stack-diag")]
    stack_diag: StackDiagRing,
}

/// Frees an exited thread's descriptor. Only the last `ThreadRef` calls this.
pub(crate) unsafe fn free_thread_descriptor(thread: *mut Thread) {
    assert!(
        unsafe { (*thread).state() } == ThreadState::Dead,
        "last reference to a live thread dropped"
    );
    let _guard = SchedulerPreemptGuard::new();
    let percpu_ptr = rdgsbase();
    if percpu_ptr.is_null() {
        slab_free(thread.cast::<u8>(), size_of::<Thread>());
    } else {
        tcache_free_preempt_disabled(
            &make_thread_tcache(),
            unsafe { &mut (*percpu_ptr).thread_tcache_local },
            thread,
        );
    }
}

impl Scheduler {
    pub const fn new(vcpu_id: usize) -> Self {
        Self {
            vcpu_id,
            current: ptr::null_mut(),
            post_switch_current: ptr::null_mut(),
            movable_run_queue: CachePadded::new(SampledRunQueue::new(vcpu_id)),
            pinned_run_queue: CachePadded::new(SpinLock::new(RunQueue::new())),
            sleepers: CachePadded::new(SleepList::new()),
            sleep_deadline_published: false,
            blocked_threads: AtomicUsize::new(0),
            external_io_blocked_threads: AtomicUsize::new(0),
            next_thread_id: 0,
            scheduler_context: ThreadContext::new(),
            runtime_stack_base: ptr::null_mut(),
            preempt_stack_base: ptr::null_mut(),
            boot_context: ThreadContext::new(),
            boot_pending: false,
            park_requested: false,
            local_handoff_queue: ThreadBatch::new(),
            post_switch_defer_ready: false,
            metrics: SpinLock::new(SchedulerMetricsState::new()),
            park_request_observed_tsc: 0,
            resident_accounted: false,
            runtime_yield_generation: 1,
            tsc_khz: 0,
            answered_stack_request: AtomicUsize::new(0),
            #[cfg(feature = "stack-diag")]
            stack_diag: StackDiagRing::new(),
        }
    }

    #[cfg(feature = "stack-diag")]
    fn diagnose_scheduler_stack_pages(
        &self,
        stack_name: &'static str,
        reason: &'static str,
        stack_base: *mut u8,
        len: usize,
    ) {
        if !stack_reentry_diag_enabled() {
            return;
        }
        if !stack_reentry_diag_precheck_enabled() {
            return;
        }

        let mut missing = 0usize;
        let mut first_missing = 0usize;
        let mut walk_failed = 0usize;
        let base = stack_base as usize;
        for page_offset in (0..len).step_by(PAGE_SIZE) {
            let addr = base + page_offset;
            match unsafe { page_is_present(addr) } {
                Ok(true) => {}
                Ok(false) => {
                    missing += 1;
                    if first_missing == 0 {
                        first_missing = addr;
                    }
                }
                Err(()) => {
                    walk_failed += 1;
                }
            }
        }

        if missing == 0 && walk_failed == 0 && !stack_reentry_diag_precheck_verbose() {
            return;
        }

        if stack_reentry_diag_try_lock_print() {
            let rsp = Self::current_rsp();
            let tsc = read_tsc();
            crate::serial_println!(
                "STACK_REENTRY_DIAG: precheck stack={} reason={} vcpu={} base={:#x} len={} pages={} missing={} first_missing={:#x} walk_failed={} rsp={:#x} tsc={}",
                stack_name,
                reason,
                self.vcpu_id,
                base,
                len,
                len / PAGE_SIZE,
                missing,
                first_missing,
                walk_failed,
                rsp,
                tsc
            );
            if missing > 0 {
                self.dump_stack_guard_provenance_matches_locked(
                    stack_name,
                    reason,
                    base,
                    len,
                    first_missing,
                );
            }
            stack_reentry_diag_unlock_print();
        }
    }

    #[cfg(feature = "stack-diag")]
    fn record_stack_guard_provenance(
        &self,
        stack_base: *mut u8,
        thread: *mut Thread,
        change: PagePresenceChange,
        source: u8,
    ) {
        if !stack_reentry_diag_enabled() {
            return;
        }

        let seq = STACK_GUARD_PROVENANCE_SEQ.fetch_add(1, Ordering::AcqRel) + 1;
        let idx =
            STACK_GUARD_PROVENANCE_NEXT.fetch_add(1, Ordering::AcqRel) % STACK_GUARD_PROVENANCE_LEN;
        STACK_GUARD_PROVENANCE_ADDR[idx].store(stack_base as usize, Ordering::Release);
        STACK_GUARD_PROVENANCE_THREAD[idx].store(thread as usize, Ordering::Release);
        STACK_GUARD_PROVENANCE_VCPU[idx].store(self.vcpu_id, Ordering::Release);
        STACK_GUARD_PROVENANCE_CHANGE[idx].store(
            match change {
                PagePresenceChange::Changed => 1,
                PagePresenceChange::Unchanged => 2,
            },
            Ordering::Release,
        );
        STACK_GUARD_PROVENANCE_SOURCE[idx].store(source, Ordering::Release);
        STACK_GUARD_PROVENANCE_STACK_NEXT[idx].store(STACK_ALLOCATOR.cursor(), Ordering::Release);
        STACK_GUARD_PROVENANCE_TSC[idx].store(read_tsc(), Ordering::Release);
        STACK_GUARD_PROVENANCE_EVENT_SEQ[idx].store(seq, Ordering::Release);
    }

    #[cfg(feature = "stack-diag")]
    fn dump_stack_guard_provenance_matches_locked(
        &self,
        stack_name: &'static str,
        reason: &'static str,
        base: usize,
        len: usize,
        first_missing: usize,
    ) {
        let hi = base.saturating_add(len);
        let mut matches = 0usize;
        for idx in 0..STACK_GUARD_PROVENANCE_LEN {
            let seq = STACK_GUARD_PROVENANCE_EVENT_SEQ[idx].load(Ordering::Acquire);
            if seq == 0 {
                continue;
            }
            let guard = STACK_GUARD_PROVENANCE_ADDR[idx].load(Ordering::Acquire);
            if guard < base || guard >= hi {
                continue;
            }
            let change = STACK_GUARD_PROVENANCE_CHANGE[idx].load(Ordering::Acquire);
            crate::serial_println!(
                "STACK_REENTRY_DIAG: guard_provenance_match stack={} reason={} init_vcpu={} sched_range=[{:#x},{:#x}) first_missing={:#x} guard={:#x} guard_seq={} guard_vcpu={} thread={:#x} change={} source={} stack_next_after_guard={:#x} guard_tsc={}",
                stack_name,
                reason,
                self.vcpu_id,
                base,
                hi,
                first_missing,
                guard,
                seq,
                STACK_GUARD_PROVENANCE_VCPU[idx].load(Ordering::Acquire),
                STACK_GUARD_PROVENANCE_THREAD[idx].load(Ordering::Acquire),
                change,
                STACK_GUARD_PROVENANCE_SOURCE[idx].load(Ordering::Acquire),
                STACK_GUARD_PROVENANCE_STACK_NEXT[idx].load(Ordering::Acquire),
                STACK_GUARD_PROVENANCE_TSC[idx].load(Ordering::Acquire)
            );
            matches += 1;
            if matches >= 8 {
                break;
            }
        }
        if matches == 0 {
            crate::serial_println!(
                "STACK_REENTRY_DIAG: no_guard_provenance_match stack={} reason={} init_vcpu={} sched_range=[{:#x},{:#x}) first_missing={:#x} stack_next_now={:#x}",
                stack_name,
                reason,
                self.vcpu_id,
                base,
                hi,
                first_missing,
                STACK_ALLOCATOR.cursor()
            );
        }
    }

    #[cfg(feature = "stack-diag")]
    fn diagnose_reused_stack_candidate(&self, usable: *mut StackTcacheNode, stack_base: *mut u8) {
        if !stack_reentry_diag_enabled() {
            return;
        }

        let usable_addr = usable as usize;
        let base = stack_base as usize;
        let page_misaligned = (usable_addr & (PAGE_SIZE - 1)) != 0 || (base & (PAGE_SIZE - 1)) != 0;
        let allocation_misaligned = !base
            .wrapping_sub(STACK_ALLOCATOR.start())
            .is_multiple_of(THREAD_STACK_SIZE);
        if !page_misaligned && !allocation_misaligned {
            return;
        }

        if stack_reentry_diag_try_lock_print() {
            crate::serial_println!(
                "STACK_REENTRY_DIAG: suspicious_tcache_stack vcpu={} usable={:#x} stack_base={:#x} page_misaligned={} allocation_misaligned={} stack_next_now={:#x} tsc={}",
                self.vcpu_id,
                usable_addr,
                base,
                page_misaligned as u8,
                allocation_misaligned as u8,
                STACK_ALLOCATOR.cursor(),
                read_tsc()
            );
            stack_reentry_diag_unlock_print();
        }
    }

    #[cfg(feature = "stack-diag")]
    fn diagnose_stack_tcache_local(
        &self,
        phase: &'static str,
        local: &TcacheLocal<StackTcacheNode>,
    ) {
        if !stack_reentry_diag_enabled() {
            return;
        }

        self.diagnose_stack_tcache_chain(phase, "loaded", local.loaded_head(), local.rounds());
        self.diagnose_stack_tcache_chain(
            phase,
            "previous",
            local.previous_head(),
            if local.has_previous() {
                local.capacity()
            } else {
                0
            },
        );

        let mut shared_heads = [ptr::null_mut(); 8];
        let shared_count = STACK_TCACHE_SHARED.snapshot_heads(&mut shared_heads);
        for (idx, head) in shared_heads.iter().take(shared_count).enumerate() {
            self.diagnose_stack_tcache_chain(phase, "shared", *head, local.capacity());
            if head.is_null() && stack_reentry_diag_try_lock_print() {
                crate::serial_println!(
                    "STACK_REENTRY_DIAG: stack_tcache_bad_head phase={} vcpu={} list=shared shared_idx={} reason=null_shared_mag tsc={}",
                    phase,
                    self.vcpu_id,
                    idx,
                    read_tsc()
                );
                stack_reentry_diag_unlock_print();
            }
        }
    }

    #[cfg(feature = "stack-diag")]
    fn diagnose_stack_tcache_chain(
        &self,
        phase: &'static str,
        list: &'static str,
        mut item: *mut u8,
        expected_nodes: usize,
    ) {
        let max_nodes = expected_nodes.saturating_add(1).max(1);
        let mut idx = 0usize;

        while !item.is_null() && idx < max_nodes {
            let item_addr = item as usize;
            let (valid, reason) = self.stack_tcache_node_validity(item_addr);
            if !valid {
                self.print_bad_stack_tcache_node(phase, list, idx, item_addr, 0, reason);
                return;
            }

            match unsafe { page_is_present(item_addr) } {
                Ok(true) => {}
                Ok(false) => {
                    self.print_bad_stack_tcache_node(
                        phase,
                        list,
                        idx,
                        item_addr,
                        0,
                        "usable_page_not_present",
                    );
                    return;
                }
                Err(()) => {
                    self.print_bad_stack_tcache_node(
                        phase,
                        list,
                        idx,
                        item_addr,
                        0,
                        "usable_page_walk_failed",
                    );
                    return;
                }
            }

            let next = unsafe { ptr::read(item.cast::<*mut u8>()) };
            if !next.is_null() {
                let next_addr = next as usize;
                let (next_valid, next_reason) = self.stack_tcache_node_validity(next_addr);
                if !next_valid {
                    self.print_bad_stack_tcache_node(
                        phase,
                        list,
                        idx,
                        item_addr,
                        next_addr,
                        next_reason,
                    );
                    return;
                }
            }

            item = next;
            idx += 1;
        }

        if !item.is_null() {
            self.print_bad_stack_tcache_node(
                phase,
                list,
                idx,
                item as usize,
                0,
                "chain_longer_than_magazine",
            );
        }
    }

    #[cfg(feature = "stack-diag")]
    fn stack_tcache_node_validity(&self, usable_addr: usize) -> (bool, &'static str) {
        if usable_addr == 0 {
            return (true, "ok");
        }
        if (usable_addr & (PAGE_SIZE - 1)) != 0 {
            return (false, "usable_misaligned");
        }
        if usable_addr < PAGE_SIZE {
            return (false, "usable_underflow");
        }

        let stack_base = usable_addr - PAGE_SIZE;
        let alloc_start = STACK_ALLOCATOR.start();
        let alloc_cursor = STACK_ALLOCATOR.cursor();
        let alloc_end = STACK_ALLOCATOR.end();
        if alloc_start == 0 || alloc_end == 0 {
            return (false, "allocator_uninitialized");
        }
        if stack_base < alloc_start {
            return (false, "before_stack_allocator");
        }
        if stack_base.saturating_add(THREAD_STACK_SIZE) > alloc_cursor {
            return (false, "past_stack_allocator_cursor");
        }
        if stack_base.saturating_add(THREAD_STACK_SIZE) > alloc_end {
            return (false, "past_stack_allocator_end");
        }

        let thread_hi = stack_base.saturating_add(THREAD_STACK_SIZE);
        for slot in SCHEDULERS.iter() {
            let percpu = slot.load(Ordering::Acquire);
            if percpu.is_null() {
                continue;
            }
            let scheduler = unsafe { &(*percpu).scheduler };
            for (sched_base, sched_len) in [
                (scheduler.runtime_stack_base as usize, RUNTIME_STACK_SIZE),
                (scheduler.preempt_stack_base as usize, PREEMPT_STACK_SIZE),
            ] {
                if sched_base == 0 {
                    continue;
                }
                let sched_hi = sched_base.saturating_add(sched_len);
                if stack_base < sched_hi && thread_hi > sched_base {
                    return (false, "overlaps_scheduler_stack");
                }
            }
        }

        (true, "ok")
    }

    #[cfg(feature = "stack-diag")]
    fn print_bad_stack_tcache_node(
        &self,
        phase: &'static str,
        list: &'static str,
        idx: usize,
        item_addr: usize,
        next_addr: usize,
        reason: &'static str,
    ) {
        if !stack_reentry_diag_try_lock_print() {
            return;
        }

        let stack_base = item_addr.saturating_sub(PAGE_SIZE);
        crate::serial_println!(
            "STACK_REENTRY_DIAG: stack_tcache_bad_node phase={} vcpu={} list={} idx={} item={:#x} stack_base={:#x} next={:#x} reason={} alloc_start={:#x} alloc_cursor={:#x} alloc_end={:#x} rsp={:#x} tsc={}",
            phase,
            self.vcpu_id,
            list,
            idx,
            item_addr,
            stack_base,
            next_addr,
            reason,
            STACK_ALLOCATOR.start(),
            STACK_ALLOCATOR.cursor(),
            STACK_ALLOCATOR.end(),
            Self::current_rsp(),
            read_tsc()
        );
        stack_reentry_diag_unlock_print();
    }

    #[cfg(feature = "stack-diag")]
    fn diagnose_thread_stack_guard_candidate(&self, stack_base: *mut u8) {
        if !stack_reentry_diag_enabled() {
            return;
        }

        let thread_lo = stack_base as usize;
        let thread_hi = thread_lo.saturating_add(THREAD_STACK_SIZE);
        for (owner_vcpu, slot) in SCHEDULERS.iter().enumerate() {
            let percpu = slot.load(Ordering::Acquire);
            if percpu.is_null() {
                continue;
            }
            let scheduler = unsafe { &(*percpu).scheduler };
            for (stack_name, owner_stack_base, stack_len) in [
                (
                    "runtime",
                    scheduler.runtime_stack_base as usize,
                    RUNTIME_STACK_SIZE,
                ),
                (
                    "preempt",
                    scheduler.preempt_stack_base as usize,
                    PREEMPT_STACK_SIZE,
                ),
            ] {
                if owner_stack_base == 0 {
                    continue;
                }
                let owner_stack_hi = owner_stack_base.saturating_add(stack_len);
                if thread_lo < owner_stack_hi && thread_hi > owner_stack_base {
                    if stack_reentry_diag_try_lock_print() {
                        crate::serial_println!(
                            "STACK_REENTRY_DIAG: guard_candidate_overlaps_scheduler_stack alloc_vcpu={} owner_vcpu={} owner_stack={} thread_stack=[{:#x},{:#x}) scheduler_stack=[{:#x},{:#x}) guard={:#x} tsc={}",
                            self.vcpu_id,
                            owner_vcpu,
                            stack_name,
                            thread_lo,
                            thread_hi,
                            owner_stack_base,
                            owner_stack_hi,
                            thread_lo,
                            read_tsc()
                        );
                        stack_reentry_diag_unlock_print();
                    }
                }
            }
        }
    }

    fn init_runtime_stack_context(&mut self, stack_base: *mut u8, kind: SchedulerStackInitKind) {
        #[cfg(feature = "stack-diag")]
        self.diagnose_scheduler_stack_pages(
            "runtime",
            kind.label(),
            stack_base,
            RUNTIME_STACK_SIZE,
        );
        if should_zero_scheduler_stack(kind, initial_stack_pool_clean()) {
            unsafe {
                core::ptr::write_bytes(stack_base, 0, RUNTIME_STACK_SIZE);
            }
        }

        let stack_top = unsafe { stack_base.add(RUNTIME_STACK_SIZE) };
        let entry_rsp =
            unsafe { push_return_address(stack_top, scheduler_trampoline as *const ()) };

        self.runtime_stack_base = stack_base;
        get_percpu().runtime_stack_top = stack_top;
        self.scheduler_context = ThreadContext {
            rsp: entry_rsp,
            rbx: 0,
            rbp: 0,
            r12: 0,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: scheduler_entry_wrapper as *const () as u64,
        };
    }

    fn init_preempt_stack_context(&mut self, stack_base: *mut u8, kind: SchedulerStackInitKind) {
        #[cfg(feature = "stack-diag")]
        self.diagnose_scheduler_stack_pages(
            "preempt",
            kind.label(),
            stack_base,
            PREEMPT_STACK_SIZE,
        );
        if should_zero_scheduler_stack(kind, initial_stack_pool_clean()) {
            unsafe {
                core::ptr::write_bytes(stack_base, 0, PREEMPT_STACK_SIZE);
            }
        }

        self.preempt_stack_base = stack_base;
        get_percpu().preempt_stack_top = unsafe { stack_base.add(PREEMPT_STACK_SIZE) };
    }

    fn init_scheduler_stacks(&mut self) {
        let runtime = crate::vcpu_memory::scheduler_stacks(self.vcpu_id);
        self.init_runtime_stack_context(runtime, SchedulerStackInitKind::InitialBoot);
        let preempt = unsafe { runtime.add(RUNTIME_STACK_SIZE) };
        self.init_preempt_stack_context(preempt, SchedulerStackInitKind::InitialBoot);
    }

    fn reset_for_reentry(&mut self) {
        #[cfg(feature = "stack-diag")]
        self.diagnose_stack_tcache_local("reentry", &get_percpu().stack_tcache_local);
        self.current = ptr::null_mut();
        self.post_switch_current = ptr::null_mut();
        self.movable_run_queue = CachePadded::new(SampledRunQueue::new(self.vcpu_id));
        // Releasing the lock publishes that the queue is empty.
        drop(self.movable_run_queue.lock());
        self.pinned_run_queue = CachePadded::new(SpinLock::new(RunQueue::new()));
        self.sleepers = CachePadded::new(SleepList::new());
        self.sleep_deadline_published = false;
        self.blocked_threads.store(0, Ordering::Release);
        self.external_io_blocked_threads.store(0, Ordering::Release);
        self.boot_context = ThreadContext::new();
        self.boot_pending = false;
        self.park_requested = false;
        self.set_parked_draining(false);
        self.local_handoff_queue = ThreadBatch::new();
        self.post_switch_defer_ready = false;
        self.metrics = SpinLock::new(SchedulerMetricsState::new());
        self.park_request_observed_tsc = 0;
        self.runtime_yield_generation = 1;

        if !self.runtime_stack_base.is_null() {
            self.init_runtime_stack_context(
                self.runtime_stack_base,
                SchedulerStackInitKind::Reentry,
            );
        }
        if !self.preempt_stack_base.is_null() {
            self.init_preempt_stack_context(
                self.preempt_stack_base,
                SchedulerStackInitKind::Reentry,
            );
        }
    }

    #[inline(always)]
    fn set_preempt_owner_state(state: u8) {
        get_percpu()
            .preempt_owner_state
            .store(state, Ordering::Release);
    }

    #[inline(always)]
    fn mark_preempt_owner_scheduler() {
        Self::set_preempt_owner_state(PREEMPT_OWNER_SCHEDULER);
    }

    #[inline(always)]
    fn mark_preempt_owner_switching_to_scheduler() {
        Self::set_preempt_owner_state(PREEMPT_OWNER_SWITCHING_TO_SCHEDULER);
    }

    #[inline(always)]
    fn mark_preempt_owner_switching_to_thread() {
        Self::set_preempt_owner_state(PREEMPT_OWNER_SWITCHING_TO_THREAD);
    }

    #[inline(always)]
    fn mark_preempt_owner_thread() {
        Self::set_preempt_owner_state(PREEMPT_OWNER_THREAD);
    }

    fn note_thread_blocked(&self, thread: *mut Thread, reason: ThreadBlockReason) {
        unsafe {
            (*thread).set_block_reason(reason);
        }
        self.blocked_threads.fetch_add(1, Ordering::AcqRel);
        if reason == ThreadBlockReason::ExternalIo {
            self.external_io_blocked_threads
                .fetch_add(1, Ordering::AcqRel);
        }
    }

    fn note_thread_unblocked(&self, thread: *mut Thread) {
        let reason = unsafe { (*thread).block_reason() };
        unsafe {
            (*thread).set_block_reason(ThreadBlockReason::Generic);
        }
        self.blocked_threads.fetch_sub(1, Ordering::AcqRel);
        if reason == ThreadBlockReason::ExternalIo {
            self.external_io_blocked_threads
                .fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn init_tsc_khz(&mut self) {
        let addr = METRICS_BASE + self.vcpu_id as u64 * METRICS_BLOCK_SIZE as u64 + 24;
        self.tsc_khz = unsafe { ptr::read_volatile(addr as *const u64) };
    }

    fn runtime_yield_block() -> Option<&'static RuntimeYieldBlock> {
        let block = unsafe { &*(RUNTIME_YIELD_BASE as *const RuntimeYieldBlock) };
        (block.abi_version == RUNTIME_YIELD_ABI_VERSION).then_some(block)
    }

    fn publish_runtime_yield_idle_generation(&self) {
        if !runtime_yield_generation_enabled() {
            return;
        }
        if let Some(block) = Self::runtime_yield_block() {
            block.publish_scheduler_generation(self.vcpu_id, self.runtime_yield_generation);
        }
    }

    fn advance_runtime_yield_generation(&mut self) {
        if !runtime_yield_generation_enabled() {
            return;
        }
        let mut next = self.runtime_yield_generation.wrapping_add(1);
        if next == 0 || next == RUNTIME_YIELD_NONE {
            next = 1;
        }
        self.runtime_yield_generation = next;
    }

    fn publish_runtime_yield_running_generation(&self, run_start_tsc: u64) {
        if !runtime_yield_generation_enabled() {
            return;
        }
        if let Some(block) = Self::runtime_yield_block() {
            block.publish_running_generation(
                self.vcpu_id,
                self.runtime_yield_generation,
                run_start_tsc,
            );
        }
    }

    fn runtime_yield_requested_for_current_generation(&self) -> bool {
        if !runtime_yield_generation_enabled() {
            return false;
        }
        Self::runtime_yield_block().is_some_and(|block| {
            block.yield_requested_for_generation(self.vcpu_id, self.runtime_yield_generation)
        })
    }

    fn complete_runtime_yield_checkpoint(&mut self) -> bool {
        if !self.runtime_yield_requested_for_current_generation() {
            return false;
        }
        self.advance_runtime_yield_generation();
        self.publish_runtime_yield_running_generation(read_tsc());
        true
    }

    fn metric_snapshot(&self, movable: &RunQueue, pinned: &RunQueue, now_tsc: u64) -> (u32, u64) {
        let depth = movable.len().saturating_add(pinned.len());
        if depth == 0 {
            return (0, 0);
        }

        let runnable_tsc_sum = movable
            .runnable_tsc_sum
            .saturating_add(pinned.runnable_tsc_sum);
        let now_total = (now_tsc as u128).saturating_mul(depth as u128);
        let wait_cycles = now_total.saturating_sub(runnable_tsc_sum) / depth as u128;
        let queue_delay_ns = cycles_to_ns(wait_cycles.min(u64::MAX as u128) as u64, self.tsc_khz);
        (depth, queue_delay_ns)
    }

    /// The caller holds the locks of both queues, and publishes the result after it has
    /// released them.
    fn queue_snapshot(
        &self,
        movable: &mut RunQueue,
        pinned: &RunQueue,
        now_tsc: u64,
    ) -> QueueSnapshot {
        movable.snapshots += 1;
        let (depth, queue_delay_ns) = self.metric_snapshot(movable, pinned, now_tsc);
        let movable_oldest = movable.head_ready_tsc().unwrap_or(u64::MAX);
        let pinned_oldest = pinned.head_ready_tsc().unwrap_or(u64::MAX);
        QueueSnapshot {
            number: movable.snapshots,
            depth,
            queue_delay_ns,
            oldest_ready_tsc: movable_oldest.min(pinned_oldest),
        }
    }

    fn is_thread_pinned(thread: *mut Thread) -> bool {
        unsafe { (*thread).placement() == ThreadPlacement::Pinned }
    }

    fn enqueue_with_timestamp(
        &mut self,
        thread: *mut Thread,
        now_tsc: u64,
        push_front: bool,
        preserve_timestamp: bool,
    ) {
        unsafe {
            if (*thread).handoff_busy.load(Ordering::Acquire) {
                crate::serial_println!(
                    "WARN: suppressed enqueue of handoff-busy thread={} state={:?}",
                    (*thread).id,
                    (*thread).state()
                );
                return;
            }
            if (*thread)
                .queued
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                crate::serial_println!(
                    "WARN: suppressed duplicate enqueue of thread={} state={:?}",
                    (*thread).id,
                    (*thread).state()
                );
                return;
            }
            (*thread)
                .home_vcpu_hint
                .store(self.vcpu_id, Ordering::Release);
            if !preserve_timestamp {
                (*thread).runnable_tsc = now_tsc;
            }
        }

        let snapshot = {
            let mut movable = self.movable_run_queue.lock();
            let mut pinned = self.pinned_run_queue.lock();
            let target: &mut RunQueue = if Self::is_thread_pinned(thread) {
                &mut pinned
            } else {
                &mut movable
            };

            if push_front {
                target.enqueue_front_preserving_timestamp(thread);
            } else if preserve_timestamp {
                target.enqueue_preserving_timestamp(thread);
            } else {
                target.enqueue_ready(thread, now_tsc);
            }

            self.queue_snapshot(&mut movable, &pinned, now_tsc)
        };
        self.publish_queue_snapshot(snapshot);
    }

    pub(crate) fn enqueue(&mut self, thread: *mut Thread) {
        self.enqueue_with_timestamp(thread, read_tsc(), false, false);
    }

    fn enqueue_stolen_batch(&mut self, batch: ThreadBatch) {
        if batch.is_empty() {
            return;
        }
        batch.prepare_stolen(self.vcpu_id);

        let snapshot = {
            let now_tsc = read_tsc();
            let mut movable = self.movable_run_queue.lock();
            let pinned = self.pinned_run_queue.lock();
            let mut current = batch.head;
            while !current.is_null() {
                unsafe {
                    assert!(
                        !(*current).handoff_busy.load(Ordering::Acquire),
                        "attempted to enqueue stolen thread still in context handoff"
                    );
                    current = (*current).next;
                }
            }
            movable.merge_batch_by_ready_tsc(batch);
            self.queue_snapshot(&mut movable, &pinned, now_tsc)
        };
        self.publish_queue_snapshot(snapshot);
    }

    pub(crate) fn enqueue_preempted(&mut self, thread: *mut Thread) {
        self.enqueue_with_timestamp(thread, read_tsc(), true, false);
    }

    fn has_queued_work(&self) -> bool {
        {
            let movable = self.movable_run_queue.lock();
            if !movable.is_empty() {
                return true;
            }
        }
        !self.pinned_run_queue.lock().is_empty()
    }

    fn enqueue_local_handoff(&mut self, thread: *mut Thread) {
        unsafe {
            (*thread).next = ptr::null_mut();
        }
        self.local_handoff_queue.push_back(thread);
    }

    fn enqueue_deferred_ready(&mut self, thread: *mut Thread) {
        if local_handoff_queue_enabled() {
            self.enqueue_local_handoff(thread);
        } else {
            // Default: publish deferred-ready threads through the normal run
            // queue so queue delay accounting and work stealing see them
            // immediately.
            self.enqueue(thread);
        }
    }

    fn flush_local_handoffs(&mut self) -> bool {
        if self.local_handoff_queue.is_empty() {
            return false;
        }

        let mut flushed = false;
        let mut deferred = ThreadBatch::new();
        while let Some(thread) = self.local_handoff_queue.pop_front() {
            if unsafe { (*thread).handoff_busy.load(Ordering::Acquire) } {
                deferred.push_back(thread);
                continue;
            }
            self.enqueue(thread);
            flushed = true;
        }
        while let Some(thread) = deferred.pop_front() {
            self.enqueue_local_handoff(thread);
        }
        flushed
    }

    fn dequeue_oldest_ready(movable: &mut RunQueue, pinned: &mut RunQueue) -> Option<*mut Thread> {
        let movable_len = movable.len();
        let pinned_len = pinned.len();

        match (movable_len > 0, pinned_len > 0) {
            (false, false) => None,
            (true, false) => movable.dequeue(),
            (false, true) => pinned.dequeue(),
            (true, true) => {
                let movable_head = movable.head_ready_tsc().unwrap_or(u64::MAX);
                let pinned_head = pinned.head_ready_tsc().unwrap_or(u64::MAX);
                if pinned_head <= movable_head {
                    pinned.dequeue()
                } else {
                    movable.dequeue()
                }
            }
        }
    }

    pub(crate) fn dequeue(&mut self) -> Option<*mut Thread> {
        let (result, snapshot) = {
            let now_tsc = read_tsc();
            let mut movable = self.movable_run_queue.lock();
            let mut pinned = self.pinned_run_queue.lock();
            let result = Self::dequeue_oldest_ready(&mut movable, &mut pinned);
            let snapshot = self.queue_snapshot(&mut movable, &pinned, now_tsc);
            (result, snapshot)
        };
        self.publish_queue_snapshot(snapshot);
        result
    }

    fn get_or_create_thread(
        &mut self,
        join_mode: SpawnJoinMode,
    ) -> Result<*mut Thread, CreateThreadError> {
        let percpu_ptr = rdgsbase();

        let thread = if percpu_ptr.is_null() {
            let ptr = slab_alloc(size_of::<Thread>());
            if ptr.is_null() {
                return Err(CreateThreadError::Failed);
            }
            ptr.cast::<Thread>()
        } else {
            let percpu = unsafe { &mut *percpu_ptr };
            let thread_tc = make_thread_tcache();
            let ptr = tcache_alloc_preempt_disabled(&thread_tc, &mut percpu.thread_tcache_local);
            if ptr.is_null() {
                return Err(CreateThreadError::Failed);
            }
            ptr
        };

        let (stack_base, _stack_source) = if percpu_ptr.is_null() {
            let stack_layout = Layout::from_size_align(THREAD_STACK_SIZE, PAGE_SIZE)
                .map_err(|_| CreateThreadError::Failed)?;
            let ptr = STACK_ALLOCATOR.alloc_stack(stack_layout);
            if ptr.is_null() {
                slab_free(thread.cast::<u8>(), size_of::<Thread>());
                return Err(CreateThreadError::Failed);
            }
            (ptr, 1u8)
        } else {
            let percpu = unsafe { &mut *percpu_ptr };
            #[cfg(feature = "stack-diag")]
            self.diagnose_stack_tcache_local("before_stack_alloc", &percpu.stack_tcache_local);
            let usable =
                crate::stack_pool::alloc_stack(percpu.vcpu_id, &mut percpu.stack_tcache_local);
            if usable.is_null() {
                tcache_free_preempt_disabled(
                    &make_thread_tcache(),
                    &mut percpu.thread_tcache_local,
                    thread,
                );
                return Err(CreateThreadError::NoStack);
            }
            #[cfg(feature = "stack-diag")]
            self.diagnose_stack_tcache_local("after_stack_alloc", &percpu.stack_tcache_local);
            let stack_base = unsafe { usable.cast::<u8>().sub(PAGE_SIZE) };
            #[cfg(feature = "stack-diag")]
            self.diagnose_reused_stack_candidate(usable, stack_base);
            (stack_base, 2u8)
        };

        #[cfg(feature = "stack-diag")]
        self.diagnose_thread_stack_guard_candidate(stack_base);
        let guard_change = unsafe { ensure_page_not_present(stack_base as usize) };
        #[cfg(feature = "stack-diag")]
        if let Ok(change) = guard_change {
            self.record_stack_guard_provenance(stack_base, thread, change, _stack_source);
        }
        if guard_change.is_err() {
            if percpu_ptr.is_null() {
                slab_free(thread.cast::<u8>(), size_of::<Thread>());
            } else {
                let percpu = unsafe { &mut *percpu_ptr };
                #[cfg(feature = "stack-diag")]
                self.diagnose_stack_tcache_local(
                    "before_guard_failure_stack_free",
                    &percpu.stack_tcache_local,
                );
                tcache_free_preempt_disabled(
                    &crate::stack_pool::make_stack_tcache(),
                    &mut percpu.stack_tcache_local,
                    unsafe { stack_base.add(PAGE_SIZE).cast::<StackTcacheNode>() },
                );
                #[cfg(feature = "stack-diag")]
                self.diagnose_stack_tcache_local(
                    "after_guard_failure_stack_free",
                    &percpu.stack_tcache_local,
                );
                tcache_free_preempt_disabled(
                    &make_thread_tcache(),
                    &mut percpu.thread_tcache_local,
                    thread,
                );
            }
            return Err(CreateThreadError::Failed);
        }

        unsafe {
            ptr::write(
                thread,
                Thread {
                    id: self.next_thread_id,
                    context: ThreadContext::new(),
                    async_context: crate::thread::AsyncThreadContext::new(),
                    resume_kind: ThreadResumeKind::Cooperative,
                    state: core::sync::atomic::AtomicU8::new(ThreadState::Dead.as_u8()),
                    handoff_busy: AtomicBool::new(false),
                    poll_waiting: AtomicBool::new(false),
                    queued: AtomicBool::new(false),
                    runnable_tsc: 0,
                    stack_base,
                    stack_size: THREAD_STACK_SIZE,
                    join_state: if matches!(join_mode, SpawnJoinMode::Joinable) {
                        JoinState::new_preempt_disabled()
                    } else {
                        ptr::null_mut()
                    },
                    park_permit: AtomicBool::new(false),
                    park_timed_out: AtomicBool::new(false),
                    wait_queue_waiting: AtomicBool::new(false),
                    wait_queue_owner: AtomicUsize::new(0),
                    cancel_waiting: AtomicBool::new(false),
                    block_reason: AtomicU8::new(ThreadBlockReason::Generic.as_u8()),
                    parked_deadline_tsc: core::sync::atomic::AtomicUsize::new(0),
                    task_class: core::sync::atomic::AtomicU8::new(
                        crate::thread::TaskClass::Default.as_u8(),
                    ),
                    parallelism_hint: core::sync::atomic::AtomicUsize::new(0),
                    placement: core::sync::atomic::AtomicU8::new(ThreadPlacement::Movable.as_u8()),
                    pinned_vcpu: core::sync::atomic::AtomicUsize::new(self.vcpu_id),
                    next: ptr::null_mut(),
                    wait_next: ptr::null_mut(),
                    wait_linked: AtomicBool::new(false),
                    refs: AtomicUsize::new(1),
                    cancel_next: ptr::null_mut(),
                    sleep_next: ptr::null_mut(),
                    sleep_prev: ptr::null_mut(),
                    sleep_vcpu: AtomicUsize::new(NOT_SLEEPING),
                    home_vcpu_hint: core::sync::atomic::AtomicUsize::new(self.vcpu_id),
                    #[cfg(feature = "std")]
                    tls_base: 0,
                    #[cfg(feature = "std")]
                    futex_address: 0,
                },
            );
        }
        Self::register_thread_allocation(thread);

        self.next_thread_id += 1;
        if !percpu_ptr.is_null() {
            get_percpu().thread_count += 1;
        }
        Ok(thread)
    }

    fn control_block_ptr(&self) -> *mut hyperflux_common::VcpuControlBlock {
        (CONTROL_PLANE_BASE + (self.vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64))
            as *mut hyperflux_common::VcpuControlBlock
    }

    fn poll_control_plane(&mut self) -> Option<ControlCommand> {
        let block = self.control_block_ptr();
        match unsafe { hyperflux_common::VcpuControlBlock::take_command(block) } {
            ControlCommand::None => None,
            command => Some(command),
        }
    }

    #[inline(always)]
    fn write_status_fast(&self, status: ControlStatus) {
        let block = self.control_block_ptr();
        unsafe { ptr::write_volatile(&mut (*block).status, status as u8) };
    }

    fn write_status_notify(&self, status: ControlStatus) {
        self.write_status_fast(status);
        let port_value: u16 = ((self.vcpu_id as u16) << 8) | (status as u16);
        unsafe {
            asm!(
                "out dx, ax",
                in("dx") CONTROL_PORT,
                in("ax") port_value,
            );
        }
    }

    fn refresh_metrics(&self) {
        let snapshot = {
            let now_tsc = read_tsc();
            let mut movable = self.movable_run_queue.lock();
            let pinned = self.pinned_run_queue.lock();
            self.queue_snapshot(&mut movable, &pinned, now_tsc)
        };
        self.publish_queue_snapshot(snapshot);
    }

    /// Publish the state of this vCPU's run queues to the shared VcpuControlBlock.
    /// The host VMM (Fluxion) reads it for core reallocation decisions.
    ///
    /// Several vCPUs can change the same queues and get here in another order. An old
    /// snapshot must not replace a newer one: the host could then see empty queues while
    /// a pinned thread waits in them, and not give this vCPU a core.
    fn publish_queue_snapshot(&self, snapshot: QueueSnapshot) {
        self.write_queue_snapshot(self.control_block_ptr(), snapshot);
    }

    fn write_queue_snapshot(
        &self,
        block: *mut hyperflux_common::VcpuControlBlock,
        snapshot: QueueSnapshot,
    ) {
        let mut metrics = self.metrics.lock();
        if snapshot.number < metrics.published_snapshot {
            return;
        }
        metrics.published_snapshot = snapshot.number;
        Self::write_metrics(block, &mut metrics, snapshot.depth, snapshot.queue_delay_ns);
        Self::write_oldest_ready_tsc(block, snapshot.oldest_ready_tsc);
    }

    /// Write the raw guest-TSC of the oldest runnable thread on this vCPU.
    ///
    /// The host reads this via a single volatile u64 load at
    /// `VcpuControlBlock::extension_bytes[OLDEST_READY_TSC_EXT_OFFSET..+8]`
    /// (block offset 56, 8-byte aligned). `u64::MAX` is the empty-queue
    /// sentinel.
    ///
    /// Not part of `write_metrics` on purpose: the `event_seq` in-progress
    /// protocol guards `VcpuControlTiming` words only, and coupling this field
    /// would force spurious seq bumps on every enqueue/dequeue.
    #[inline]
    fn write_oldest_ready_tsc(block: *mut hyperflux_common::VcpuControlBlock, tsc: u64) {
        // SAFETY: `block` points into the cache-line-aligned MMIO shmem region;
        // `extension_bytes + OLDEST_READY_TSC_EXT_OFFSET` lands at block offset
        // 56, 8-byte aligned under `repr(C, align(64))`. A single aligned u64
        // volatile store is atomic under x86-64 semantics (SDM Vol 3A §8.1.1).
        let base = unsafe { ptr::addr_of_mut!((*block).extension_bytes).cast::<u8>() };
        unsafe {
            ptr::write_volatile(base.add(OLDEST_READY_TSC_EXT_OFFSET).cast::<u64>(), tsc);
        }
    }

    fn write_metrics(
        block: *mut hyperflux_common::VcpuControlBlock,
        metrics: &mut SchedulerMetricsState,
        depth: u32,
        queue_delay_ns: u64,
    ) {
        metrics.queue_delay_ns = if depth == 0 { 0 } else { queue_delay_ns };

        let next_inactive_queue_delay_ns = if depth == 0 {
            0
        } else {
            metrics.queue_delay_ns
        };
        if metrics.inactive_queue_delay_ns != next_inactive_queue_delay_ns {
            metrics.inactive_queue_delay_ns = next_inactive_queue_delay_ns;
            metrics.event_seq = metrics.event_seq.wrapping_add(1);
        }

        let timing = VcpuControlTiming {
            inactive_queue_delay_ns: metrics.inactive_queue_delay_ns,
            last_park_latency_ns: metrics.last_park_latency_ns,
            event_seq: metrics.event_seq,
            reserved: [0u8; 8],
        };
        unsafe {
            ptr::write_volatile(&mut (*block).runqueue_depth, depth);
            ptr::write_volatile(&mut (*block).queue_delay_ns, metrics.queue_delay_ns);
            ptr::write_volatile(&mut (*block).yield_count, metrics.yield_count);
            ptr::write_volatile(&mut (*block).steal_count, metrics.steal_count);
        }
        write_timing_snapshot(block, timing);
    }

    fn increment_yield_count(&self) {
        let mut metrics = self.metrics.lock();
        metrics.yield_count = metrics.yield_count.saturating_add(1);
    }

    fn add_steal_count(&self, stolen_threads: u32) {
        if stolen_threads == 0 {
            return;
        }
        let mut metrics = self.metrics.lock();
        metrics.steal_count = metrics.steal_count.saturating_add(stolen_threads as u64);
    }

    fn mark_resident(&mut self) {
        if !self.resident_accounted {
            RESIDENT_VCPUS.fetch_add(1, Ordering::AcqRel);
            self.resident_accounted = true;
        }
    }

    fn release_resident_for_forced_parking(&mut self) {
        if self.resident_accounted {
            release_resident_counter(&RESIDENT_VCPUS);
            self.resident_accounted = false;
        }
    }

    fn try_release_resident_for_voluntary_yield(&mut self) -> bool {
        if !self.resident_accounted {
            return true;
        }
        if try_release_resident_counter_for_voluntary_yield(
            &RESIDENT_VCPUS,
            spinning_vcpus_config(),
        ) {
            self.resident_accounted = false;
            true
        } else {
            false
        }
    }

    fn defer_voluntary_yield_for_packet_work(&mut self) -> bool {
        if !crate::net::packet_softirq_due_before_yield(self.vcpu_id) {
            return false;
        }
        if crate::net::packet_softirq_schedule_if_pending(
            crate::net::PacketSoftirqReason::BeforeYield,
            self.vcpu_id,
        ) {
            return true;
        }
        crate::net::packet_softirq_due_before_yield(self.vcpu_id) || !self.check_idle()
    }

    pub fn check_idle(&self) -> bool {
        self.movable_run_queue.lock().is_empty()
            && self.pinned_run_queue.lock().is_empty()
            && self.current.is_null()
            && self.local_handoff_queue.is_empty()
            && !self.boot_pending
    }

    pub fn voluntary_yield(&mut self) {
        if self.defer_voluntary_yield_for_packet_work() {
            return;
        }
        if !self.try_release_resident_for_voluntary_yield() {
            core::hint::spin_loop();
            return;
        }
        if self.defer_voluntary_yield_for_packet_work() {
            self.mark_resident();
            return;
        }
        self.increment_yield_count();
        Self::share_cached_stacks();
        // A yielded vCPU is inactive from the host's point of view. If movable
        // work is later enqueued here, active sibling schedulers must drain it
        // even when they are not locally idle; otherwise barrier-style movable
        // workers can strand behind an explicit-wake boundary.
        self.set_parked_draining(true);
        self.refresh_metrics();
        self.publish_sleep_deadline(self.sleepers.first_deadline());
        // This is a voluntary explicit-wake boundary, not a reclaim ack.
        if hlt_yield_notify_enabled() {
            self.write_status_fast(ControlStatus::Yield);
        } else {
            self.write_status_notify(ControlStatus::Yield);
        }
        unsafe { asm!("hlt") };

        self.handle_control_plane();
        if self.park_requested {
            self.enter_parking();
        } else {
            // The vCPU executes again, so the yield is over. A host Activate
            // ended it above; a resume that carried no command ends it here,
            // and the status must not keep showing Yield.
            self.end_wait();
            self.write_status_fast(ControlStatus::Running);
        }
    }

    /// Undo what entering a yield or a forced park did to scheduler state.
    ///
    /// A vCPU executes only once the host has resumed it, so every return
    /// from a wait runs this, whether or not an Activate command came with
    /// the resume. A vCPU that ran on with the flag set would have its
    /// running siblings drain its whole movable queue after every thread
    /// switch.
    fn end_wait(&mut self) {
        self.set_parked_draining(false);
        self.mark_resident();
        self.publish_sleep_deadline(None);
        // No metrics publication here. The published snapshot is a function of
        // the two run queues, and every mutation of either one publishes a
        // complete snapshot, so nothing this could write is stale: the resume
        // reaches either `dequeue`, which publishes unconditionally (including
        // the empty-queue case, where it publishes depth 0 and the u64::MAX
        // sentinel), or the local-handoff dispatch, which is taken only when
        // both run queues are empty and the published snapshot already says so.
    }

    /// Tells the host when to wake this vCPU for a thread that sleeps on it.
    ///
    /// Only this vCPU ends the timed waits of its threads, and without a core it
    /// does not see that the time is up. So the deadline has to be there before
    /// the status that says that this vCPU stops.
    fn publish_sleep_deadline(&mut self, deadline_tsc: Option<u64>) {
        if deadline_tsc.is_none() && !self.sleep_deadline_published {
            return;
        }
        // SAFETY: the block is in the reserved control memory, which is always
        // mapped, and both sides access it only with atomic operations.
        let deadlines = unsafe { &*(SLEEP_DEADLINES_BASE as *const SleepDeadlines) };
        deadlines.set(self.vcpu_id, deadline_tsc.unwrap_or(SLEEP_DEADLINE_NONE));
        self.sleep_deadline_published = deadline_tsc.is_some();
    }

    fn runtime_transfer(&self) -> &hyperflux_common::runtime_transfer::RuntimeTransfer {
        // SAFETY: per-vCPU slot in the reserved, VM-private telemetry page.
        unsafe { &*(hyperflux_common::runtime_transfer::address(self.vcpu_id) as *const _) }
    }

    fn resume_after_activate(&mut self, transfer_token: u64) {
        self.park_requested = false;
        self.park_request_observed_tsc = 0;
        self.end_wait();
        self.write_status_fast(ControlStatus::Running);
        if transfer_token != 0 {
            // Keep the endpoint inside the guest, after the resume work above.
            core::sync::atomic::compiler_fence(Ordering::SeqCst);
            let resume_tsc = crate::metrics::read_tsc_serialized();
            core::sync::atomic::compiler_fence(Ordering::SeqCst);
            self.runtime_transfer().resume(transfer_token, resume_tsc);
        }
        emit_test_probe_event(TestProbeEvent::WakeObserved);
    }

    fn idle_wait(&mut self, reason: IdleWaitReason) {
        match idle_wait_action_for_reason(reason, spinning_vcpus_config()) {
            IdleWaitAction::VoluntaryYield => self.voluntary_yield(),
            IdleWaitAction::ResidentHold => {
                self.write_status_fast(ControlStatus::Running);
                core::hint::spin_loop();
            }
        }
    }

    fn make_movable_sleepers_stealable(&mut self) {
        let movable = self
            .sleepers
            .take_ready(|thread| thread.placement() == ThreadPlacement::Movable);
        for thread in movable {
            unsafe {
                (*thread).park_timed_out.store(false, Ordering::Release);
                (*thread).parked_deadline_tsc.store(0, Ordering::Release);
            }
            self.note_thread_unblocked(thread);
            self.enqueue(thread);
        }
    }

    fn should_yield_for_external_io_waiters(
        blocked_threads: usize,
        external_io_blocked: usize,
        has_sleepers: bool,
        packet_progress_due: bool,
    ) -> bool {
        should_yield_for_external_io_waiters_policy(
            blocked_threads,
            external_io_blocked,
            has_sleepers,
            packet_progress_due,
            false,
        )
    }

    pub fn enter_parking(&mut self) {
        if self.park_request_observed_tsc != 0 {
            let last_park_latency_ns = cycles_to_ns(
                read_tsc().saturating_sub(self.park_request_observed_tsc),
                self.tsc_khz,
            );
            let mut metrics = self.metrics.lock();
            metrics.last_park_latency_ns = last_park_latency_ns;
            metrics.event_seq = metrics.event_seq.wrapping_add(1);
        }
        self.park_request_observed_tsc = 0;
        self.release_resident_for_forced_parking();
        self.flush_local_handoffs();
        self.make_movable_sleepers_stealable();
        Self::share_cached_stacks();
        self.set_parked_draining(true);
        self.refresh_metrics();
        // The pinned sleepers stay.
        self.publish_sleep_deadline(self.sleepers.first_deadline());
        #[cfg(feature = "core-transfer-probe")]
        transfer_probe().publish_park();
        self.write_status_notify(ControlStatus::ParkAck);

        loop {
            let transfer_token = self.runtime_transfer().capture();
            match self.poll_control_plane() {
                Some(ControlCommand::Activate) => {
                    self.resume_after_activate(transfer_token);
                    return;
                }
                Some(ControlCommand::ParkRequest) => {
                    // The host may retry a timed-out park while this vCPU is
                    // already in the park loop. Re-ACK the fresh request so
                    // repeated preemption attempts remain idempotent.
                    self.write_status_notify(ControlStatus::ParkAck);
                }
                Some(ControlCommand::None) | None => {}
            }

            unsafe { asm!("hlt") };
        }
    }

    fn handle_control_plane(&mut self) {
        let transfer_token = self.runtime_transfer().capture();
        if let Some(cmd) = self.poll_control_plane() {
            match cmd {
                ControlCommand::ParkRequest => {
                    self.park_requested = true;
                    self.park_request_observed_tsc = read_tsc();
                }
                ControlCommand::Activate => {
                    self.resume_after_activate(transfer_token);
                }
                ControlCommand::None => {}
            }
        }
    }

    fn enter_scheduler_from_boot(&mut self, return_to_boot: bool) {
        self.boot_pending = return_to_boot;
        self.mark_resident();
        self.write_status_fast(ControlStatus::Running);
        unsafe {
            let from = &mut self.boot_context as *mut ThreadContext;
            let to = &self.scheduler_context as *const ThreadContext;
            crate::context::context_switch(from, to);
        }
    }

    fn randomized_vcpu_start(configured_vcpus: usize, self_vcpu: usize) -> usize {
        let lo: u32;
        let hi: u32;
        unsafe { asm!("rdtsc", out("eax") lo, out("edx") hi) };
        let seed = ((hi as u64) << 32) | lo as u64;
        let mut start = (seed as usize) % configured_vcpus;
        if start == self_vcpu {
            start = (start + 1) % configured_vcpus;
        }
        start
    }

    fn is_parked_draining(&self) -> bool {
        PARKED_DRAINING.load(Ordering::Acquire) & (1 << self.vcpu_id) != 0
    }

    /// Only the owning vCPU calls this. It runs on every resume, and most find
    /// the flag already clear.
    fn set_parked_draining(&self, draining: bool) {
        if self.is_parked_draining() == draining {
            return;
        }
        let bit = 1 << self.vcpu_id;
        if draining {
            PARKED_DRAINING.fetch_or(bit, Ordering::Release);
        } else {
            PARKED_DRAINING.fetch_and(!bit, Ordering::Release);
        }
    }

    /// The movable queue's length and head ready time, without its lock.
    fn movable_queue_sample(&self) -> (u32, u64) {
        self.movable_run_queue.sample()
    }

    fn this_vcpu_is_host_active() -> bool {
        let vcpu_id = this_vcpu_id();
        if vcpu_id >= u64::BITS as usize {
            return false;
        }
        (read_runtime_capacity_snapshot().active_mask & (1u64 << vcpu_id)) != 0
    }

    fn stack_bounds(thread: *mut Thread) -> (u64, u64) {
        unsafe {
            let lo = ((*thread).stack_base as u64).saturating_add(PAGE_SIZE as u64);
            let hi = ((*thread).stack_base as u64).saturating_add((*thread).stack_size as u64);
            (lo, hi)
        }
    }

    fn rsp_in_thread_stack(thread: *mut Thread, rsp: u64) -> bool {
        let (lo, hi) = Self::stack_bounds(thread);
        rsp >= lo && rsp <= hi
    }

    #[cfg(any(feature = "debug", feature = "stack-diag"))]
    fn register_thread_allocation(thread: *mut Thread) {
        for slot in THREAD_REGISTRY.iter() {
            let current = slot.load(Ordering::Acquire);
            if current == thread {
                return;
            }
            if current.is_null()
                && slot
                    .compare_exchange(ptr::null_mut(), thread, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return;
            }
        }

        crate::serial_println!(
            "WARN: thread registry full; stack-owner diagnostics may be incomplete"
        );
    }

    #[cfg(not(any(feature = "debug", feature = "stack-diag")))]
    #[inline(always)]
    fn register_thread_allocation(_thread: *mut Thread) {}

    #[cfg(any(feature = "debug", feature = "stack-diag"))]
    fn unregister_thread_allocation(thread: *mut Thread) {
        for slot in THREAD_REGISTRY.iter() {
            if slot.load(Ordering::Acquire) == thread {
                let _ = slot.compare_exchange(
                    thread,
                    ptr::null_mut(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
                return;
            }
        }
    }

    #[cfg(not(any(feature = "debug", feature = "stack-diag")))]
    #[inline(always)]
    fn unregister_thread_allocation(_thread: *mut Thread) {}

    fn release_dead_thread(&mut self, thread: *mut Thread) {
        if thread.is_null() {
            return;
        }

        #[cfg(feature = "stack-diag")]
        self.record_stack_diag("release_dead", thread, Self::current_rsp());
        let _guard = SchedulerPreemptGuard::new();
        let percpu = get_percpu();
        unsafe {
            let stack_base = (*thread).stack_base;
            if !stack_base.is_null() {
                #[cfg(feature = "stack-diag")]
                self.diagnose_stack_tcache_local("before_stack_free", &percpu.stack_tcache_local);
                #[cfg(feature = "stack-diag")]
                {
                    let usable = stack_base.add(PAGE_SIZE) as usize;
                    let (valid, reason) = self.stack_tcache_node_validity(usable);
                    if !valid {
                        self.print_bad_stack_tcache_node(
                            "free_candidate",
                            "thread_stack",
                            0,
                            usable,
                            0,
                            reason,
                        );
                    }
                }
                tcache_free_preempt_disabled(
                    &crate::stack_pool::make_stack_tcache(),
                    &mut percpu.stack_tcache_local,
                    stack_base.add(PAGE_SIZE).cast::<StackTcacheNode>(),
                );
                #[cfg(feature = "stack-diag")]
                self.diagnose_stack_tcache_local("after_stack_free", &percpu.stack_tcache_local);
                (*thread).stack_base = ptr::null_mut();
                (*thread).stack_size = 0;
            }

            // The thread is in no list by now. A waker or an unpark handle may
            // still hold a reference, so the descriptor stays dead and valid
            // until the last one goes.
            Self::unregister_thread_allocation(thread);
            (*thread).set_state(ThreadState::Dead);
            (*thread).handoff_busy.store(false, Ordering::Release);
            (*thread).queued.store(false, Ordering::Release);
            (*thread).park_permit.store(false, Ordering::Release);
            (*thread).park_timed_out.store(false, Ordering::Release);
            (*thread).wait_queue_waiting.store(false, Ordering::Release);
            (*thread).wait_queue_owner.store(0, Ordering::Release);
            (*thread).cancel_waiting.store(false, Ordering::Release);
            (*thread).parked_deadline_tsc.store(0, Ordering::Release);
            drop(ThreadRef::from_raw(thread));
        }
    }

    /// Lets the other vCPUs use the stacks this one has cached.
    fn share_cached_stacks() {
        let _guard = SchedulerPreemptGuard::new();
        let percpu = get_percpu();
        crate::stack_pool::share_cached_stacks(percpu.vcpu_id, &mut percpu.stack_tcache_local);
    }

    /// Shares the cached stacks if a vCPU has run out since the last answer.
    #[inline]
    fn answer_stack_request(&self) {
        let request = STACK_REQUESTS.load(Ordering::Acquire);
        if self.answered_stack_request.load(Ordering::Relaxed) != request {
            Self::share_cached_stacks();
            self.answered_stack_request
                .store(request, Ordering::Release);
        }
    }

    /// Whether every vCPU has shared its cached stacks since `request`.
    fn stack_request_answered(request: usize) -> bool {
        SCHEDULERS
            .iter()
            .take(num_configured_vcpus())
            .map(|slot| slot.load(Ordering::Acquire))
            .filter(|percpu| !percpu.is_null())
            .all(|percpu| {
                let sched = unsafe { &(*percpu).scheduler };
                // A vCPU shares its stacks before it shows as draining.
                sched.is_parked_draining()
                    || stack_request_reached(
                        sched.answered_stack_request.load(Ordering::Acquire),
                        request,
                    )
            })
    }

    #[cfg(any(feature = "debug", feature = "stack-diag"))]
    fn registered_thread_for_rsp(rsp: u64) -> *mut Thread {
        for slot in THREAD_REGISTRY.iter() {
            let thread = slot.load(Ordering::Acquire);
            if !thread.is_null() && Self::rsp_in_thread_stack(thread, rsp) {
                return thread;
            }
        }
        ptr::null_mut()
    }

    #[cfg(any(feature = "debug", feature = "stack-diag"))]
    fn print_thread_runtime_owners(thread: *mut Thread) {
        for vcpu_id in 0..num_configured_vcpus().min(MAX_SUPPORTED_VCPUS) {
            let percpu = SCHEDULERS[vcpu_id].load(Ordering::SeqCst);
            if percpu.is_null() {
                continue;
            }

            unsafe {
                let scheduler = &(*percpu).scheduler;
                if scheduler.current == thread {
                    crate::serial_println!(
                        "FATAL: stack owner is scheduler.current on vcpu={}",
                        vcpu_id
                    );
                }
                if scheduler.post_switch_current == thread {
                    crate::serial_println!(
                        "FATAL: stack owner is scheduler.post_switch_current on vcpu={}",
                        vcpu_id
                    );
                }
            }
        }
    }

    fn async_frame_in_thread_stack(thread: *mut Thread, rsp: u64) -> bool {
        let (lo, hi) = Self::stack_bounds(thread);
        let frame_end = rsp.saturating_add((ASYNC_SAVED_GPR_COUNT + 3) * 8);
        rsp >= lo && frame_end <= hi
    }

    fn current_rsp() -> u64 {
        let rsp: u64;
        unsafe {
            asm!("mov {}, rsp", out(reg) rsp, options(nomem, nostack, preserves_flags));
        }
        rsp
    }

    fn rsp_in_runtime_stack(&self, rsp: u64) -> bool {
        if self.runtime_stack_base.is_null() {
            return false;
        }
        let lo = self.runtime_stack_base as u64;
        let hi = lo.saturating_add(RUNTIME_STACK_SIZE as u64);
        rsp >= lo && rsp <= hi
    }

    fn rsp_in_preempt_stack(&self, rsp: u64) -> bool {
        if self.preempt_stack_base.is_null() {
            return false;
        }
        let lo = self.preempt_stack_base as u64;
        let hi = lo.saturating_add(PREEMPT_STACK_SIZE as u64);
        rsp >= lo && rsp <= hi
    }

    #[cfg(feature = "stack-diag")]
    fn stack_diag_code(reason: &str) -> u16 {
        match reason {
            "park_current" => 1,
            "yield_current" => 2,
            "thread_exit" => 3,
            "fatal" => 4,
            "switch_to" => 5,
            "switch_return" => 6,
            "deferred_preempt_noncurrent" => 7,
            "deferred_preempt_scheduler_stack" => 8,
            "release_dead" => 10,
            _ => 0,
        }
    }

    #[cfg(feature = "stack-diag")]
    fn record_stack_diag(&mut self, reason: &str, thread: *mut Thread, rsp: u64) {
        let idx = self.stack_diag.next % STACK_DIAG_RING_LEN;
        self.stack_diag.next = (idx + 1) % STACK_DIAG_RING_LEN;
        self.stack_diag.seq = self.stack_diag.seq.wrapping_add(1);

        let (thread_id, stack_lo, stack_hi, state, resume, queued, handoff_busy) =
            if thread.is_null() {
                (usize::MAX, 0, 0, 0xff, 0xff, 0xff, 0xff)
            } else {
                unsafe {
                    let (lo, hi) = Self::stack_bounds(thread);
                    (
                        (*thread).id,
                        lo,
                        hi,
                        (*thread).state.load(Ordering::Acquire),
                        (*thread).resume_kind as u8,
                        (*thread).queued.load(Ordering::Acquire) as u8,
                        (*thread).handoff_busy.load(Ordering::Acquire) as u8,
                    )
                }
            };

        self.stack_diag.events[idx] = StackDiagEvent {
            seq: self.stack_diag.seq,
            tsc: read_tsc(),
            code: Self::stack_diag_code(reason),
            vcpu: self.vcpu_id as u16,
            thread_id,
            thread_ptr: thread as usize,
            rsp,
            stack_lo,
            stack_hi,
            state,
            resume,
            queued,
            handoff_busy,
            current_ptr: self.current as usize,
            post_switch_ptr: self.post_switch_current as usize,
        };
    }

    #[cfg(feature = "stack-diag")]
    fn dump_stack_diag(&self) {
        crate::serial_println!(
            "STACK_DIAG: dump vcpu={} next={} seq={}",
            self.vcpu_id,
            self.stack_diag.next,
            self.stack_diag.seq
        );
        let start = self.stack_diag.next;
        for offset in 0..STACK_DIAG_RING_LEN {
            let idx = (start + offset) % STACK_DIAG_RING_LEN;
            let ev = self.stack_diag.events[idx];
            if ev.seq == 0 {
                continue;
            }
            crate::serial_println!(
                "STACK_DIAG: seq={} tsc={} code={} vcpu={} thread={} ptr={:#x} rsp={:#x} stack=[{:#x},{:#x}] state={} resume={} queued={} handoff={} current={:#x} post={:#x}",
                ev.seq,
                ev.tsc,
                ev.code,
                ev.vcpu,
                ev.thread_id,
                ev.thread_ptr,
                ev.rsp,
                ev.stack_lo,
                ev.stack_hi,
                ev.state,
                ev.resume,
                ev.queued,
                ev.handoff_busy,
                ev.current_ptr,
                ev.post_switch_ptr
            );
        }
    }

    #[cfg(feature = "stack-diag")]
    fn dump_stack_owner_candidate(label: &str, vcpu: usize, thread: *mut Thread, rsp: u64) {
        if thread.is_null() || !Self::rsp_in_thread_stack(thread, rsp) {
            return;
        }
        unsafe {
            let (lo, hi) = Self::stack_bounds(thread);
            crate::serial_println!(
                "STACK_DIAG: owner_candidate label={} vcpu={} thread={} ptr={:#x} stack=[{:#x},{:#x}] state={:?} resume={:?} queued={} handoff={} home_vcpu={} placement={:?}",
                label,
                vcpu,
                (*thread).id,
                thread as usize,
                lo,
                hi,
                (*thread).state(),
                (*thread).resume_kind,
                (*thread).queued.load(Ordering::Acquire),
                (*thread).handoff_busy.load(Ordering::Acquire),
                (*thread).home_vcpu_hint.load(Ordering::Acquire),
                (*thread).placement()
            );
        }
    }

    #[cfg(feature = "stack-diag")]
    fn dump_stack_owner_candidates(rsp: u64) {
        for (vcpu, slot) in SCHEDULERS.iter().enumerate() {
            let percpu = slot.load(Ordering::Acquire);
            if percpu.is_null() {
                continue;
            }
            let sched = unsafe { &(*percpu).scheduler };
            Self::dump_stack_owner_candidate("current", vcpu, sched.current, rsp);
            Self::dump_stack_owner_candidate(
                "post_switch_current",
                vcpu,
                sched.post_switch_current,
                rsp,
            );
        }
    }

    fn assert_current_stack_matches_thread(&mut self, thread: *mut Thread, reason: &str) {
        let rsp = Self::current_rsp();
        #[cfg(feature = "stack-diag")]
        self.record_stack_diag(reason, thread, rsp);
        if Self::rsp_in_thread_stack(thread, rsp) {
            return;
        }
        #[cfg(feature = "stack-diag")]
        self.record_stack_diag("fatal", thread, rsp);

        let (stack_lo, stack_hi) = Self::stack_bounds(thread);
        let runtime_lo = self.runtime_stack_base as u64;
        let runtime_hi = runtime_lo.saturating_add(RUNTIME_STACK_SIZE as u64);
        unsafe {
            crate::serial_println!(
                "FATAL: refusing to save non-thread stack into thread context reason={} vcpu={} thread={} rsp={:#x} thread_stack=[{:#x},{:#x}] runtime_stack=[{:#x},{:#x}] state={:?}",
                reason,
                self.vcpu_id,
                (*thread).id,
                rsp,
                stack_lo,
                stack_hi,
                runtime_lo,
                runtime_hi,
                (*thread).state()
            );
        }
        #[cfg(any(feature = "debug", feature = "stack-diag"))]
        {
            let owner = Self::registered_thread_for_rsp(rsp);
            if !owner.is_null() {
                let (owner_lo, owner_hi) = Self::stack_bounds(owner);
                unsafe {
                    crate::serial_println!(
                        "FATAL: rsp belongs to registered thread={} ptr={:#x} stack=[{:#x},{:#x}] state={:?} resume={:?} home_vcpu={} placement={:?} handoff_busy={}",
                        (*owner).id,
                        owner as usize,
                        owner_lo,
                        owner_hi,
                        (*owner).state(),
                        (*owner).resume_kind,
                        (*owner).home_vcpu_hint.load(Ordering::Acquire),
                        (*owner).placement(),
                        (*owner).handoff_busy.load(Ordering::Acquire)
                    );
                }
                Self::print_thread_runtime_owners(owner);
            } else {
                crate::serial_println!("FATAL: rsp does not belong to any registered thread stack");
            }
        }
        #[cfg(feature = "stack-diag")]
        {
            self.dump_stack_diag();
            Self::dump_stack_owner_candidates(rsp);
        }
        #[cfg(not(any(feature = "debug", feature = "stack-diag")))]
        {
            crate::serial_println!(
                "FATAL: stack-owner registry disabled; rebuild FluxOS with --features debug for owner details"
            );
        }
        panic!("refusing to save invalid thread stack context");
    }

    fn current_stack_matches_thread(&self, thread: *mut Thread) -> bool {
        Self::rsp_in_thread_stack(thread, Self::current_rsp())
    }

    fn validate_runnable_context(thread: *mut Thread, kind: ThreadResumeKind) {
        unsafe {
            let (rip, rsp) = match kind {
                ThreadResumeKind::Cooperative => ((*thread).context.rip, (*thread).context.rsp),
                ThreadResumeKind::AsyncInterrupt => {
                    let rsp = (*thread).async_context.stack_ptr;
                    if Self::async_frame_in_thread_stack(thread, rsp) {
                        let rip_ptr = rsp.saturating_add(ASYNC_SAVED_GPR_COUNT * 8) as *const u64;
                        (ptr::read(rip_ptr), rsp)
                    } else {
                        (0, rsp)
                    }
                }
            };

            if rip < GUEST_CODE_START || !Self::rsp_in_thread_stack(thread, rsp) {
                let (stack_lo, stack_hi) = Self::stack_bounds(thread);
                crate::serial_println!(
                    "FATAL: invalid runnable context thread={} kind={:?} rip={:#x} rsp={:#x} stack=[{:#x},{:#x}] state={:?}",
                    (*thread).id,
                    kind,
                    rip,
                    rsp,
                    stack_lo,
                    stack_hi,
                    (*thread).state()
                );
                panic!("invalid runnable thread context");
            }
        }
    }

    fn try_claim_thread_handoff(thread: *mut Thread) -> bool {
        unsafe {
            (*thread)
                .handoff_busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        }
    }

    fn finish_thread_handoff(thread: *mut Thread) {
        unsafe {
            (*thread).handoff_busy.store(false, Ordering::Release);
        }
    }

    /// Returns whether the thread is polling (it yielded behind ready work)
    /// and nothing is ready here for it to wait behind.
    fn settle_post_switch_current(&mut self, resumed_from_async_interrupt: bool) -> bool {
        // Keep the handoff owner visible until local state accounting is
        // complete. Remote unparks treat current/post-switch threads as
        // owner-managed and leave a park permit for this path; they must not
        // enqueue a still-handoff-busy thread remotely.
        let current = if !self.post_switch_current.is_null() {
            self.post_switch_current
        } else if !self.current.is_null() {
            self.current
        } else {
            ptr::null_mut()
        };

        if current.is_null() {
            return false;
        }

        let mut polls_with_nothing_ready = false;
        let post_switch_defer_ready = self.post_switch_defer_ready;
        self.post_switch_defer_ready = false;
        // Snapshot the self-published post-switch state while the owner pointer
        // is still visible, then clear ownership before handling Blocked.
        // Unparks that arrive after this point may enqueue remotely instead of
        // delegating a permit to an owner path that already checked.
        let state = unsafe { (*current).state() };
        if self.post_switch_current == current {
            self.post_switch_current = ptr::null_mut();
        }
        if self.current == current {
            self.current = ptr::null_mut();
        }
        Self::mark_preempt_owner_scheduler();
        unsafe {
            match state {
                ThreadState::Dead => {
                    Self::finish_thread_handoff(current);
                    let percpu = get_percpu();
                    percpu.thread_count = percpu.thread_count.saturating_sub(1);
                    (*current).queued.store(false, Ordering::Release);
                    (*current).next = ptr::null_mut();
                    assert!(
                        !(*current).wait_linked.load(Ordering::Acquire),
                        "exiting thread is still in a wait list"
                    );
                    assert_eq!(
                        (*current).sleep_vcpu.load(Ordering::Acquire),
                        NOT_SLEEPING,
                        "exiting thread is still in a sleep list"
                    );

                    if !(*current).join_state.is_null() {
                        JoinState::release_local_no_preempt_enable((*current).join_state);
                        (*current).join_state = ptr::null_mut();
                    }

                    self.release_dead_thread(current);
                }
                ThreadState::Ready => {
                    let ready_work_waiting =
                        self.has_queued_work() || !self.local_handoff_queue.is_empty();
                    let returned_from_async_interrupt =
                        (*current).resume_kind == ThreadResumeKind::AsyncInterrupt;
                    // A forced-preempted app thread must not jump ahead of
                    // already-ready local work. Packet stale-active preempts
                    // rely on this to let a queued softirq worker run before
                    // the compute thread resumes.
                    if should_defer_ready_resume(
                        post_switch_defer_ready,
                        resumed_from_async_interrupt,
                        returned_from_async_interrupt,
                        ready_work_waiting,
                    ) {
                        Self::finish_thread_handoff(current);
                        self.enqueue_deferred_ready(current);
                    } else if returned_from_async_interrupt {
                        Self::finish_thread_handoff(current);
                        self.enqueue_preempted(current);
                    } else {
                        polls_with_nothing_ready = post_switch_defer_ready;
                        Self::finish_thread_handoff(current);
                        self.enqueue(current);
                    }
                }
                ThreadState::Blocked => {
                    if self.consume_blocked_park_permit(current) {
                        Self::finish_thread_handoff(current);
                        self.enqueue(current);
                    } else {
                        Self::finish_thread_handoff(current);
                        // A wake can arrive after the permit check above but
                        // before handoff ownership is released. Remote unparks
                        // intentionally leave only park_permit while
                        // handoff_busy is true, so re-check after publishing
                        // that the descriptor can now be enqueued.
                        if self.consume_blocked_park_permit(current) {
                            self.enqueue(current);
                        }
                    }
                }
                ThreadState::Running => {
                    Self::finish_thread_handoff(current);
                }
            }
        }
        polls_with_nothing_ready
    }

    fn consume_blocked_park_permit(&mut self, thread: *mut Thread) -> bool {
        unsafe {
            if !(*thread).consume_park_permit() {
                return false;
            }
            if (*thread)
                .compare_exchange_state(ThreadState::Blocked, ThreadState::Ready)
                .is_err()
            {
                return false;
            }
            (*thread).park_timed_out.store(false, Ordering::Release);
            (*thread).parked_deadline_tsc.store(0, Ordering::Release);
        }
        self.note_thread_unblocked(thread);
        true
    }

    fn better_steal_candidate(
        current: Option<(usize, u32, u64)>,
        candidate: (usize, u32, u64),
    ) -> Option<(usize, u32, u64)> {
        match current {
            None => Some(candidate),
            Some(best) if candidate.1 > best.1 => Some(candidate),
            Some(best) if candidate.1 == best.1 && candidate.2 < best.2 => Some(candidate),
            Some(best) => Some(best),
        }
    }

    fn select_parked_steal_victim(
        configured_vcpus: usize,
        self_vcpu: usize,
        start: usize,
    ) -> Option<usize> {
        let parked = PARKED_DRAINING.load(Ordering::Acquire);
        if parked & !(1 << self_vcpu) == 0 {
            return None;
        }
        Self::select_steal_victim(configured_vcpus, self_vcpu, start, 0, |victim_id| {
            parked & (1 << victim_id) != 0
        })
    }

    fn select_active_steal_victim(
        configured_vcpus: usize,
        self_vcpu: usize,
        start: usize,
        local_movable_len: u32,
    ) -> Option<usize> {
        let parked = PARKED_DRAINING.load(Ordering::Acquire);
        Self::select_steal_victim(
            configured_vcpus,
            self_vcpu,
            start,
            local_movable_len,
            |victim_id| parked & (1 << victim_id) == 0,
        )
    }

    /// The best sibling among those `eligible` whose movable queue holds more
    /// than `min_len` threads. A vCPU that has not booted has an empty queue.
    fn select_steal_victim(
        configured_vcpus: usize,
        self_vcpu: usize,
        start: usize,
        min_len: u32,
        eligible: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        let mut best = None;
        for offset in 0..configured_vcpus {
            let victim_id = (start + offset) % configured_vcpus;
            if victim_id == self_vcpu || !eligible(victim_id) {
                continue;
            }
            let scan = &SCAN_LINES[victim_id];
            let len = scan.len.load(Ordering::Relaxed);
            if len > min_len {
                let oldest = scan.head_ready_tsc.load(Ordering::Relaxed);
                best = Self::better_steal_candidate(best, (victim_id, len, oldest));
            }
        }

        best.map(|(victim_id, _, _)| victim_id)
    }

    fn try_steal_batch_from(
        &self,
        victim_id: usize,
        local_movable_len: u32,
        require_parked: bool,
    ) -> ThreadBatch {
        let victim_ptr = SCHEDULERS[victim_id].load(Ordering::SeqCst);
        if victim_ptr.is_null() {
            return ThreadBatch::new();
        }

        let victim = unsafe { &*victim_ptr };
        let victim_is_parked = victim.scheduler.is_parked_draining();
        if require_parked && !victim_is_parked {
            return ThreadBatch::new();
        }

        let batch = {
            let mut movable = victim.scheduler.movable_run_queue.lock();
            let victim_len = movable.len();
            if victim_len == 0 {
                return ThreadBatch::new();
            }

            let steal_count = if victim_is_parked {
                victim_len.min(RUN_QUEUE_CAPACITY as u32)
            } else {
                if victim_len <= local_movable_len {
                    return ThreadBatch::new();
                }
                let imbalance = victim_len - local_movable_len;
                imbalance.div_ceil(2).min(RUN_QUEUE_CAPACITY as u32)
            };

            movable.drain_front_to_batch(steal_count as usize)
        };
        victim.scheduler.refresh_metrics();
        batch
    }

    fn steal_parked_batch(&self) -> ThreadBatch {
        if MAX_SUPPORTED_VCPUS <= 1 {
            return ThreadBatch::new();
        }
        if !Self::this_vcpu_is_host_active() {
            return ThreadBatch::new();
        }

        let configured_vcpus = num_configured_vcpus();
        if configured_vcpus <= 1 {
            return ThreadBatch::new();
        }

        let self_vcpu = this_vcpu_id();
        let start = Self::randomized_vcpu_start(configured_vcpus, self_vcpu);
        if let Some(victim_id) =
            Self::select_parked_steal_victim(configured_vcpus, self_vcpu, start)
        {
            return self.try_steal_batch_from(victim_id, self.movable_queue_sample().0, true);
        }

        ThreadBatch::new()
    }

    /// Take a thread that waits behind a running one on a sibling.
    ///
    /// The caller's thread is polling with nothing ready here, while the
    /// queued thread cannot start until its own vCPU's thread stops. A queued
    /// thread that is itself polling is left where it is: moving it would
    /// only make this vCPU poll twice.
    fn steal_from_running_sibling(&self) -> ThreadBatch {
        let configured_vcpus = num_configured_vcpus();
        if configured_vcpus <= 1 || !Self::this_vcpu_is_host_active() {
            return ThreadBatch::new();
        }
        let Some(lanes) = Self::runtime_yield_block() else {
            return ThreadBatch::new();
        };

        let self_vcpu = this_vcpu_id();
        let start = Self::randomized_vcpu_start(configured_vcpus, self_vcpu);
        for offset in 0..configured_vcpus {
            let victim_id = (start + offset) % configured_vcpus;
            if victim_id == self_vcpu {
                continue;
            }
            // Pollers come here all the time, and nearly always the queue holds
            // only pinned work or another polling thread. Taking the lock to
            // find that out delays the victim's own context switches.
            if !SCAN_LINES[victim_id].head_can_run() {
                continue;
            }
            let victim_ptr = SCHEDULERS[victim_id].load(Ordering::Acquire);
            if victim_ptr.is_null() {
                continue;
            }
            let victim = unsafe { &(*victim_ptr).scheduler };
            let runs_a_thread = lanes
                .lane_snapshot(victim_id)
                .is_some_and(|lane| lane.is_running());
            if !runs_a_thread {
                continue;
            }
            let batch = {
                let mut movable = victim.movable_run_queue.lock();
                let head = movable.head();
                if head.is_null() || unsafe { (*head).poll_waiting.load(Ordering::Acquire) } {
                    continue;
                }
                movable.drain_front_to_batch(1)
            };
            victim.refresh_metrics();
            return batch;
        }
        ThreadBatch::new()
    }

    fn steal_batch(&self) -> ThreadBatch {
        if MAX_SUPPORTED_VCPUS <= 1 {
            return ThreadBatch::new();
        }
        if !Self::this_vcpu_is_host_active() {
            return ThreadBatch::new();
        }

        let configured_vcpus = num_configured_vcpus();
        if configured_vcpus <= 1 {
            return ThreadBatch::new();
        }

        let self_vcpu = this_vcpu_id();
        let start = Self::randomized_vcpu_start(configured_vcpus, self_vcpu);
        let local_movable_len = self.movable_queue_sample().0;

        if let Some(victim_id) =
            Self::select_parked_steal_victim(configured_vcpus, self_vcpu, start)
        {
            let batch = self.try_steal_batch_from(victim_id, local_movable_len, true);
            if !batch.is_empty() {
                return batch;
            }
        }

        if let Some(victim_id) =
            Self::select_active_steal_victim(configured_vcpus, self_vcpu, start, local_movable_len)
        {
            return self.try_steal_batch_from(victim_id, local_movable_len, false);
        }

        ThreadBatch::new()
    }

    fn service_timeouts(&mut self) -> bool {
        if self.sleepers.is_empty() {
            return false;
        }

        let now_tsc = read_tsc();
        let expired = self.sleepers.take_ready(|thread| {
            let deadline_tsc = thread.parked_deadline_tsc.load(Ordering::Acquire) as u64;
            deadline_tsc != 0 && deadline_tsc <= now_tsc
        });
        let mut woke_any = false;
        for thread in expired {
            unsafe {
                (*thread).park_timed_out.store(true, Ordering::Release);
                (*thread).park_permit.store(false, Ordering::Release);
                (*thread).parked_deadline_tsc.store(0, Ordering::Release);
            }
            self.note_thread_unblocked(thread);
            self.enqueue(thread);
            woke_any = true;
        }
        woke_any
    }

    /// Takes a resumed thread off the sleep list it parked on, if a wake got to
    /// it before its deadline did. That list can belong to another vCPU.
    fn leave_sleep_list(thread: *mut Thread) {
        let vcpu_id = unsafe { (*thread).sleep_vcpu.load(Ordering::Acquire) };
        if vcpu_id == NOT_SLEEPING {
            return;
        }
        let owner = SCHEDULERS[vcpu_id].load(Ordering::Acquire);
        unsafe { (*owner).scheduler.sleepers.remove(vcpu_id, thread) };
    }

    fn park_current_with_deadline(
        &mut self,
        deadline_tsc: Option<u64>,
        reason: ThreadBlockReason,
    ) -> bool {
        crate::interrupts::local_irq_disable();
        let current = self.current;
        assert!(
            !current.is_null(),
            "park_current requires a running guest thread"
        );
        self.assert_current_stack_matches_thread(current, "park_current");

        unsafe {
            if (*current).consume_park_permit() {
                crate::interrupts::local_irq_enable();
                return false;
            }

            (*current).park_timed_out.store(false, Ordering::Release);
            (*current)
                .parked_deadline_tsc
                .store(deadline_tsc.unwrap_or(0) as usize, Ordering::Release);
            if deadline_tsc.is_some() {
                self.sleepers.insert(self.vcpu_id, current);
            }
            self.note_thread_blocked(current, reason);

            // Publish Blocked only after scheduler-owned wait metadata is
            // installed. A racing unpark that still sees Running leaves a park
            // permit, which this path consumes and rolls back below.
            (*current).set_state(ThreadState::Blocked);

            if (*current).consume_park_permit() {
                assert!(
                    (*current)
                        .compare_exchange_state(ThreadState::Blocked, ThreadState::Running)
                        .is_ok(),
                    "park permit rollback observed non-blocked current thread"
                );
                self.sleepers.remove(self.vcpu_id, current);
                (*current).park_timed_out.store(false, Ordering::Release);
                (*current).parked_deadline_tsc.store(0, Ordering::Release);
                self.note_thread_unblocked(current);
                crate::interrupts::local_irq_enable();
                return false;
            }
        }

        Self::mark_preempt_owner_switching_to_scheduler();
        self.post_switch_current = current;
        self.current = ptr::null_mut();

        unsafe {
            let from = &mut (*current).context as *mut ThreadContext;
            let to = &self.scheduler_context as *const ThreadContext;
            crate::context::context_switch_noirq(from, to);
        }

        unsafe {
            (*current).park_permit.store(false, Ordering::Release);
        }
        // `self` may be another vCPU's scheduler by now.
        Self::leave_sleep_list(current);
        let timed_out = unsafe { (*current).park_timed_out.swap(false, Ordering::AcqRel) };
        unsafe {
            (*current).parked_deadline_tsc.store(0, Ordering::Release);
        }
        timed_out
    }

    pub fn scheduler_loop(&mut self) -> ! {
        loop {
            Self::mark_preempt_owner_scheduler();
            self.mark_resident();
            self.handle_control_plane();
            self.answer_stack_request();
            let _ = self.service_timeouts();
            crate::net::packet_softirq_ensure_lane_worker(self.vcpu_id);
            if crate::net::packet_softirq_needed(self.vcpu_id) {
                let workers_active = crate::net::packet_softirq_workers_active();
                if crate::net::packet_softirq_schedule_if_pending(
                    crate::net::PacketSoftirqReason::BeforeDequeue,
                    self.vcpu_id,
                ) && workers_active
                {
                    continue;
                }
            }

            if self.park_requested {
                self.enter_parking();
                continue;
            }

            let next = if !self.local_handoff_queue.is_empty() && !self.has_queued_work() {
                self.local_handoff_queue.pop_front()
            } else {
                self.dequeue()
            };

            if let Some(next) = next {
                crate::interrupts::local_irq_disable();
                if !Self::try_claim_thread_handoff(next) {
                    self.enqueue_local_handoff(next);
                    crate::interrupts::local_irq_enable();
                    continue;
                }
                if unsafe {
                    (*next)
                        .compare_exchange_state(ThreadState::Ready, ThreadState::Running)
                        .is_err()
                } {
                    unsafe {
                        crate::serial_println!(
                            "WARN: skipped non-ready dequeued thread={} state={:?}",
                            (*next).id,
                            (*next).state()
                        );
                    }
                    Self::finish_thread_handoff(next);
                    crate::interrupts::local_irq_enable();
                    continue;
                }

                self.current = next;
                unsafe {
                    (*next).poll_waiting.store(false, Ordering::Release);
                }
                Self::mark_preempt_owner_switching_to_thread();
                self.write_status_fast(ControlStatus::Running);
                self.advance_runtime_yield_generation();
                self.publish_runtime_yield_running_generation(read_tsc());
                #[cfg(feature = "stack-diag")]
                self.record_stack_diag("switch_to", next, Self::current_rsp());

                let resumed_from_async_interrupt =
                    unsafe { (*next).resume_kind == ThreadResumeKind::AsyncInterrupt };
                unsafe {
                    Self::validate_runnable_context(next, (*next).resume_kind);
                    // This is the only place that resumes threads.
                    #[cfg(feature = "std")]
                    crate::tls::set_base((*next).tls_base);
                    match (*next).resume_kind {
                        ThreadResumeKind::Cooperative => {
                            let from = &mut self.scheduler_context as *mut ThreadContext;
                            let to = &(*next).context as *const ThreadContext;
                            Self::mark_preempt_owner_thread();
                            crate::context::context_switch(from, to);
                        }
                        ThreadResumeKind::AsyncInterrupt => {
                            (*next).resume_kind = ThreadResumeKind::Cooperative;
                            let from = &mut self.scheduler_context as *mut ThreadContext;
                            let to =
                                &(*next).async_context as *const crate::thread::AsyncThreadContext;
                            Self::mark_preempt_owner_thread();
                            crate::context::context_switch_to_async(from, to);
                        }
                    }
                }

                // Suppress duplicate yield requests until the runtime's
                // current-thread generation advances. Publish the
                // scheduler-boundary generation here after a uThread has
                // returned to FluxOS, whether cooperatively or by forced
                // preempt, so Fluxion can request at most one interrupt for a
                // still-running generation.
                self.advance_runtime_yield_generation();
                self.publish_runtime_yield_idle_generation();
                #[cfg(feature = "stack-diag")]
                {
                    let owner = if !self.post_switch_current.is_null() {
                        self.post_switch_current
                    } else if !self.current.is_null() {
                        self.current
                    } else {
                        ptr::null_mut()
                    };
                    self.record_stack_diag("switch_return", owner, Self::current_rsp());
                }

                let polls_with_nothing_ready =
                    self.settle_post_switch_current(resumed_from_async_interrupt);

                Self::mark_preempt_owner_scheduler();
                crate::interrupts::local_irq_enable();

                let mut stolen_batch = self.steal_parked_batch();
                if stolen_batch.is_empty() && polls_with_nothing_ready {
                    stolen_batch = self.steal_from_running_sibling();
                }
                if !stolen_batch.is_empty() {
                    let stolen_threads = stolen_batch.len();
                    self.add_steal_count(stolen_threads);
                    self.enqueue_stolen_batch(stolen_batch);
                }

                continue;
            }

            if crate::net::packet_softirq_workers_active()
                && crate::net::packet_softirq_needed(self.vcpu_id)
            {
                crate::net::packet_softirq_schedule_if_pending(
                    crate::net::PacketSoftirqReason::BeforeDequeue,
                    self.vcpu_id,
                );
                continue;
            }

            let stolen_batch = self.steal_batch();
            if !stolen_batch.is_empty() {
                let stolen_threads = stolen_batch.len();
                self.add_steal_count(stolen_threads);
                self.enqueue_stolen_batch(stolen_batch);
                continue;
            }

            if self.boot_pending {
                self.boot_pending = false;
                unsafe {
                    let from = &mut self.scheduler_context as *mut ThreadContext;
                    let to = &self.boot_context as *const ThreadContext;
                    crate::context::context_switch(from, to);
                }
                continue;
            }

            if self.blocked_threads.load(Ordering::Acquire) > 0 {
                if crate::net::packet_softirq_due_before_yield(self.vcpu_id) {
                    crate::net::packet_softirq_schedule_if_pending(
                        crate::net::PacketSoftirqReason::ExternalIoBlocked,
                        self.vcpu_id,
                    );
                    continue;
                }
                let blocked_threads = self.blocked_threads.load(Ordering::Acquire);
                let external_io_blocked = self.external_io_blocked_threads.load(Ordering::Acquire);
                if Self::should_yield_for_external_io_waiters(
                    blocked_threads,
                    external_io_blocked,
                    !self.sleepers.is_empty() && !external_io_yield_with_sleepers_enabled(),
                    crate::net::packet_softirq_due_before_yield(self.vcpu_id),
                ) {
                    if crate::net::packet_idle_poll_before_yield(self.vcpu_id, self.tsc_khz) {
                        continue;
                    }
                    if crate::net::packet_softirq_schedule_if_pending(
                        crate::net::PacketSoftirqReason::BeforeYield,
                        self.vcpu_id,
                    ) {
                        continue;
                    }
                    if !self.check_idle()
                        || crate::net::packet_softirq_due_before_yield(self.vcpu_id)
                    {
                        continue;
                    }
                    if crate::net::packet_resident_hold_before_yield(self.vcpu_id, self.tsc_khz) {
                        self.idle_wait(IdleWaitReason::PacketResidentHold);
                        continue;
                    }
                    self.idle_wait(IdleWaitReason::PlainIdle);
                    continue;
                }
                self.write_status_fast(ControlStatus::Running);
                if !self.sleepers.is_empty() {
                    core::hint::spin_loop();
                    continue;
                }
                self.idle_wait(IdleWaitReason::BlockedThreads);
                continue;
            }

            if crate::net::packet_softirq_due_before_yield(self.vcpu_id) {
                crate::net::packet_softirq_schedule_if_pending(
                    crate::net::PacketSoftirqReason::Idle,
                    self.vcpu_id,
                );
                continue;
            }
            if !self.check_idle() {
                continue;
            }
            self.idle_wait(IdleWaitReason::PlainIdle);
        }
    }

    pub fn schedule(&mut self) {
        self.enter_scheduler_from_boot(false);
    }

    fn yield_current_with_policy(&mut self, defer_behind_ready: bool) {
        crate::interrupts::local_irq_disable();
        if !self.current.is_null() {
            let current = self.current;
            self.assert_current_stack_matches_thread(current, "yield_current");

            unsafe {
                (*current).set_state(ThreadState::Ready);
                (*current)
                    .poll_waiting
                    .store(defer_behind_ready, Ordering::Release);
            }
            Self::mark_preempt_owner_switching_to_scheduler();
            self.post_switch_current = current;
            self.post_switch_defer_ready = defer_behind_ready;
            self.current = ptr::null_mut();

            unsafe {
                let from = &mut (*current).context as *mut ThreadContext;
                let to = &self.scheduler_context as *const ThreadContext;
                crate::context::context_switch_noirq(from, to);
            }
            return;
        }

        // A guest-thread yield must have a coherent current thread. If a
        // scheduler-owned path reaches here, switching through boot_context can
        // jump back to a stale boot stack. Treat it as an already-scheduled
        // boundary and leave interrupt delivery enabled for the scheduler.
        Self::mark_preempt_owner_scheduler();
        crate::interrupts::local_irq_enable();
    }

    pub fn yield_current(&mut self) {
        self.yield_current_with_policy(false);
    }

    pub fn yield_current_behind_ready(&mut self) {
        self.yield_current_with_policy(true);
    }
}

#[unsafe(link_section = ".data.fluxos_read_mostly")]
static SCHEDULERS: [AtomicPtr<PerVcpu>; MAX_SUPPORTED_VCPUS] =
    [const { AtomicPtr::new(ptr::null_mut()) }; MAX_SUPPORTED_VCPUS];

fn scheduler_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

extern "C" fn scheduler_entry_wrapper() -> ! {
    let percpu = get_percpu();
    percpu.scheduler.scheduler_loop()
}

pub fn init_scheduler(vcpu_id: usize) {
    if vcpu_id >= MAX_SUPPORTED_VCPUS {
        return;
    }
    // SAFETY: this vCPU owns the guest half of its reserved telemetry slot.
    unsafe {
        &*(hyperflux_common::runtime_transfer::address(vcpu_id)
            as *const hyperflux_common::runtime_transfer::RuntimeTransfer)
    }
    .initialize();

    let control_block = (CONTROL_PLANE_BASE + (vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64))
        as *mut hyperflux_common::VcpuControlBlock;
    let percpu_ptr = SCHEDULERS[vcpu_id].load(Ordering::SeqCst);
    if percpu_ptr.is_null() {
        let percpu_ptr = init_percpu(vcpu_id, control_block);
        SCHEDULERS[vcpu_id].store(percpu_ptr, Ordering::SeqCst);

        let percpu = get_percpu();
        percpu.scheduler.init_scheduler_stacks();
        percpu.thread_count = 0;
        reset_preempt_count(percpu);
        percpu.preempt_pending.store(false, Ordering::Release);
        percpu
            .preempt_owner_state
            .store(PREEMPT_OWNER_SCHEDULER, Ordering::Release);
        percpu
            .preempt_handler_active
            .store(false, Ordering::Release);
    } else {
        unsafe {
            let percpu = &mut *percpu_ptr;
            percpu.control_block = control_block;
            crate::percpu::set_percpu(percpu_ptr);
            percpu.scheduler.reset_for_reentry();
            percpu.thread_count = 0;
            reset_preempt_count(percpu);
            percpu.preempt_pending.store(false, Ordering::Release);
            percpu
                .preempt_owner_state
                .store(PREEMPT_OWNER_SCHEDULER, Ordering::Release);
            percpu
                .preempt_handler_active
                .store(false, Ordering::Release);
        }
    }

    let percpu = get_percpu();
    percpu.scheduler.init_tsc_khz();
    percpu.scheduler.publish_runtime_yield_idle_generation();
    init_interrupts();
}

pub fn get_scheduler(vcpu_id: usize) -> &'static mut Scheduler {
    let ptr = SCHEDULERS[vcpu_id].load(Ordering::SeqCst);
    assert!(!ptr.is_null(), "scheduler {} not initialized", vcpu_id);
    unsafe { &mut (*ptr).scheduler }
}

pub(crate) fn current_thread_ptr() -> *mut Thread {
    crate::percpu::current_thread()
}

pub(crate) fn current_thread_can_park() -> bool {
    let current = current_thread_ptr();
    !current.is_null()
        && unsafe { (*current).state() == ThreadState::Running }
        && Scheduler::rsp_in_thread_stack(current, Scheduler::current_rsp())
}

pub fn yield_now() {
    crate::interrupts::local_irq_disable();
    get_percpu().scheduler.yield_current();
}

pub fn yield_to_ready() {
    crate::interrupts::local_irq_disable();
    get_percpu().scheduler.yield_current_behind_ready();
}

pub(crate) fn runtime_yield_requested_for_current_generation() -> bool {
    get_percpu()
        .scheduler
        .runtime_yield_requested_for_current_generation()
}

pub(crate) fn complete_runtime_yield_checkpoint() -> bool {
    crate::percpu::preempt_disable();
    let completed = get_percpu().scheduler.complete_runtime_yield_checkpoint();
    crate::percpu::preempt_enable();
    completed
}

pub(crate) fn park_current(timeout: Option<Duration>) -> bool {
    park_current_with_reason(timeout, ThreadBlockReason::Generic)
}

pub(crate) fn park_current_external_io(timeout: Option<Duration>) -> bool {
    park_current_with_reason(timeout, ThreadBlockReason::ExternalIo)
}

fn park_current_with_reason(timeout: Option<Duration>, reason: ThreadBlockReason) -> bool {
    match timeout {
        Some(duration) if duration.is_zero() => true,
        Some(duration) => {
            crate::interrupts::local_irq_disable();
            let sched = &mut get_percpu().scheduler;
            let deadline_tsc =
                read_tsc().saturating_add(duration_to_cycles(duration, sched.tsc_khz));
            sched.park_current_with_deadline(Some(deadline_tsc), reason)
        }
        None => {
            crate::interrupts::local_irq_disable();
            get_percpu()
                .scheduler
                .park_current_with_deadline(None, reason)
        }
    }
}

fn try_unpark_thread_on_current_vcpu(
    thread: *mut Thread,
    percpu_ptr: *mut PerVcpu,
    use_local_handoff: bool,
    enqueue_front: bool,
) -> Option<bool> {
    if percpu_ptr.is_null() {
        return None;
    }

    debug_assert!(crate::percpu::preempt_is_disabled());
    let sched = unsafe { &mut (*percpu_ptr).scheduler };
    let owner_vcpu = unsafe { (*thread).home_vcpu_hint.load(Ordering::Acquire) };
    if owner_vcpu != sched.vcpu_id {
        return None;
    }

    if sched.current == thread
        || sched.post_switch_current == thread
        || unsafe { (*thread).handoff_busy.load(Ordering::Acquire) }
    {
        return Some(true);
    }

    if unsafe {
        (*thread)
            .compare_exchange_state(ThreadState::Blocked, ThreadState::Ready)
            .is_err()
    } {
        return Some(false);
    }

    sched.note_thread_unblocked(thread);
    if use_local_handoff {
        sched.enqueue_deferred_ready(thread);
    } else if enqueue_front {
        sched.enqueue_preempted(thread);
    } else {
        sched.enqueue(thread);
    }
    Some(true)
}

fn unpark_thread_with_policy(
    thread: *mut Thread,
    use_local_handoff: bool,
    enqueue_front: bool,
) -> bool {
    if thread.is_null() {
        return false;
    }

    let _guard = SchedulerPreemptGuard::new();
    let percpu_ptr = rdgsbase();
    unsafe {
        (*thread).set_wait_queue_waiting(false);
    }
    let already_signaled = unsafe { (*thread).park_permit.swap(true, Ordering::AcqRel) };
    let state = unsafe { (*thread).state() };
    if already_signaled && state != ThreadState::Blocked {
        return false;
    }

    // Leave the deadline and the timed-out flag alone. Once the permit is set,
    // the thread can return from this park and start another, so a write here
    // could erase the next park's deadline. The thread resets both itself.
    if state == ThreadState::Blocked {
        if let Some(result) =
            try_unpark_thread_on_current_vcpu(thread, percpu_ptr, use_local_handoff, enqueue_front)
        {
            return result;
        }

        let blocked_owner = unsafe { (*thread).home_vcpu_hint.load(Ordering::Acquire) };
        let mut owner_ptr_for_count: *mut PerVcpu = ptr::null_mut();
        if blocked_owner < MAX_SUPPORTED_VCPUS {
            let owner_ptr = SCHEDULERS[blocked_owner].load(Ordering::SeqCst);
            if !owner_ptr.is_null() {
                owner_ptr_for_count = owner_ptr;
            }
        }

        // Ownership of a just-switched thread is represented by the thread
        // object, not by unsynchronized reads of another scheduler's fields.
        // The park
        // permit above is enough for the owner to complete the wakeup when it
        // reaches post-switch accounting; the owner also re-checks after
        // releasing handoff ownership to close the final blocked-handoff race.
        if unsafe { (*thread).handoff_busy.load(Ordering::Acquire) } {
            return true;
        }

        let target_vcpu = unsafe {
            match (*thread).placement() {
                ThreadPlacement::Pinned => (*thread).pinned_vcpu.load(Ordering::Acquire),
                ThreadPlacement::Movable if !percpu_ptr.is_null() => {
                    (*percpu_ptr).scheduler.vcpu_id
                }
                ThreadPlacement::Movable => blocked_owner,
            }
        };
        if target_vcpu < MAX_SUPPORTED_VCPUS {
            let target_ptr = SCHEDULERS[target_vcpu].load(Ordering::SeqCst);
            if !target_ptr.is_null() {
                unsafe {
                    if (*thread)
                        .compare_exchange_state(ThreadState::Blocked, ThreadState::Ready)
                        .is_err()
                    {
                        return false;
                    }
                    if !owner_ptr_for_count.is_null() {
                        (*owner_ptr_for_count)
                            .scheduler
                            .note_thread_unblocked(thread);
                    }
                    if enqueue_front {
                        (*target_ptr).scheduler.enqueue_preempted(thread);
                    } else {
                        (*target_ptr).scheduler.enqueue(thread);
                    }
                }
            }
        }
    }

    true
}

pub(crate) fn unpark_thread(thread: *mut Thread) -> bool {
    unpark_thread_with_policy(thread, false, false)
}

pub(crate) fn unpark_thread_after_current_completion(thread: *mut Thread) -> bool {
    unpark_thread_with_policy(thread, true, false)
}

pub(crate) fn unpark_thread_front(thread: *mut Thread) -> bool {
    unpark_thread_with_policy(thread, false, true)
}

pub(crate) fn current_tsc_khz() -> u64 {
    get_percpu().scheduler.tsc_khz
}

pub(crate) fn current_task_class() -> crate::thread::TaskClass {
    let thread = current_thread_ptr();
    assert!(
        !thread.is_null(),
        "current task class requires a running guest thread"
    );
    crate::thread::TaskClass::from(unsafe { (*thread).task_class.load(Ordering::Acquire) })
}

pub(crate) fn set_current_task_class(class: crate::thread::TaskClass) {
    let thread = current_thread_ptr();
    assert!(
        !thread.is_null(),
        "set_current_task_class requires a running guest thread"
    );
    unsafe {
        (*thread).task_class.store(class.as_u8(), Ordering::Release);
    }
}

pub(crate) fn current_parallelism_hint() -> usize {
    let thread = current_thread_ptr();
    assert!(
        !thread.is_null(),
        "current parallelism hint requires a running guest thread"
    );
    unsafe { (*thread).parallelism_hint.load(Ordering::Acquire) }
}

pub(crate) fn set_current_parallelism_hint(hint: usize) {
    let thread = current_thread_ptr();
    assert!(
        !thread.is_null(),
        "set_current_parallelism_hint requires a running guest thread"
    );
    unsafe {
        (*thread).parallelism_hint.store(hint, Ordering::Release);
    }
}

pub unsafe extern "C" fn complete_forced_preempt(thread: *mut Thread) -> ! {
    let percpu = get_percpu();
    let sched = &mut percpu.scheduler;
    debug_assert_eq!(sched.current, thread);

    unsafe {
        (*thread).resume_kind = ThreadResumeKind::AsyncInterrupt;
        (*thread).set_state(ThreadState::Ready);
    }
    #[cfg(feature = "core-transfer-probe")]
    if ControlCommand::from(unsafe { ptr::read_volatile(&(*sched.control_block_ptr()).command) })
        == ControlCommand::ParkRequest
    {
        transfer_probe().publish_forced_preempt();
    }
    #[cfg(feature = "std")]
    reset_floating_point();
    #[cfg(feature = "avx2")]
    crate::avx::clear_upper_halves();
    Scheduler::mark_preempt_owner_switching_to_scheduler();
    sched.post_switch_current = thread;
    sched.current = ptr::null_mut();
    let _ = take_forced_preempt();
    exit_preempt_handler();
    let to = &sched.scheduler_context as *const ThreadContext;
    unsafe {
        crate::context::context_switch_nosave_noirq(to);
        #[allow(unreachable_code)]
        core::hint::unreachable_unchecked();
    }
}

/// Gives the next thread what the ABI promises when a function is called: an empty x87
/// stack and the default rounding mode. The state of the interrupted thread is saved.
#[cfg(feature = "std")]
fn reset_floating_point() {
    const DEFAULT_MXCSR: u32 = 0x1f80;
    // SAFETY: nothing here uses these registers.
    unsafe {
        core::arch::asm!(
            "fninit",
            "ldmxcsr [{mxcsr}]",
            mxcsr = in(reg) &DEFAULT_MXCSR,
            out("st(0)") _, out("st(1)") _, out("st(2)") _, out("st(3)") _,
            out("st(4)") _, out("st(5)") _, out("st(6)") _, out("st(7)") _,
            options(nostack, readonly),
        );
    }
}

pub fn service_deferred_forced_preempt() {
    crate::interrupts::local_irq_disable();
    let percpu = get_percpu();
    if preempt_count_of(percpu) != 0 || !forced_preempt_pending() {
        crate::interrupts::local_irq_enable();
        return;
    }

    if percpu.preempt_owner_state.load(Ordering::Acquire) != PREEMPT_OWNER_THREAD {
        let _ = take_forced_preempt();
        crate::interrupts::local_irq_enable();
        return;
    }

    if percpu.scheduler.current.is_null() {
        let _ = take_forced_preempt();
        crate::interrupts::local_irq_enable();
        return;
    }

    let current = percpu.scheduler.current;
    if !percpu.scheduler.current_stack_matches_thread(current) {
        let rsp = Scheduler::current_rsp();
        if percpu.scheduler.rsp_in_runtime_stack(rsp) || percpu.scheduler.rsp_in_preempt_stack(rsp)
        {
            let _ = take_forced_preempt();
            #[cfg(feature = "stack-diag")]
            percpu
                .scheduler
                .record_stack_diag("deferred_preempt_scheduler_stack", current, rsp);
            unsafe {
                crate::serial_println!(
                    "WARN: ignored deferred forced-preempt on scheduler stack vcpu={} thread={} rsp={:#x}",
                    percpu.vcpu_id,
                    (*current).id,
                    rsp
                );
            }
            crate::interrupts::local_irq_enable();
            return;
        }

        // The interrupt entry path only saves async context when the hardware
        // frame is on the recorded current thread's stack. Deferred service
        // must keep the same rule: if the pending bit is observed from a
        // different stack, dropping this request is safer than corrupting a
        // thread context. Fluxion can re-request preemption on the next stale
        // generation if the vCPU is still running.
        let _ = take_forced_preempt();
        #[cfg(feature = "stack-diag")]
        percpu
            .scheduler
            .record_stack_diag("deferred_preempt_noncurrent", current, rsp);
        unsafe {
            crate::serial_println!(
                "WARN: ignored deferred forced-preempt on non-current stack vcpu={} thread={} rsp={:#x}",
                percpu.vcpu_id,
                (*current).id,
                rsp
            );
        }
        crate::interrupts::local_irq_enable();
        return;
    }

    let _ = take_forced_preempt();
    percpu.scheduler.yield_current();
}

fn thread_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

/// Makes a new stack look as if a call had just entered the function that runs on
/// it, and returns the stack pointer. The ABI wants the stack to be aligned to 16
/// bytes before a call, so it is not after the call pushed the return address. Code
/// that keeps SSE registers on the stack faults if this is wrong.
///
/// # Safety
/// `stack_top` is the end of a writable stack and aligned to 16 bytes.
unsafe fn push_return_address(stack_top: *mut u8, function: *const ()) -> u64 {
    debug_assert!((stack_top as usize).is_multiple_of(16));
    unsafe {
        let slot = stack_top.cast::<u64>().sub(1);
        slot.write(function as u64);
        slot as u64
    }
}

unsafe fn prepare_thread_context(
    thread: *mut Thread,
    entry_register: u64,
    entry_wrapper: u64,
    placement: ThreadPlacement,
    bound_vcpu: usize,
) {
    let stack_top = unsafe { (*thread).stack_base.add((*thread).stack_size) };
    #[cfg(feature = "std")]
    let stack_top = unsafe {
        let (tls_base, stack_top) = crate::tls::init_block(stack_top);
        (*thread).tls_base = tls_base;
        stack_top
    };
    let rsp = unsafe { push_return_address(stack_top, thread_trampoline as *const ()) };

    unsafe {
        (*thread).context = ThreadContext {
            rsp,
            rbx: 0,
            rbp: 0,
            r12: entry_register,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: entry_wrapper,
        };
        (*thread).async_context.stack_ptr = 0;
        (*thread).resume_kind = ThreadResumeKind::Cooperative;
        (*thread).handoff_busy.store(false, Ordering::Release);
        (*thread).queued.store(false, Ordering::Release);
        (*thread).set_state(ThreadState::Ready);
        (*thread).park_permit.store(false, Ordering::Release);
        (*thread).park_timed_out.store(false, Ordering::Release);
        (*thread).wait_queue_waiting.store(false, Ordering::Release);
        (*thread).wait_queue_owner.store(0, Ordering::Release);
        (*thread).cancel_waiting.store(false, Ordering::Release);
        (*thread).set_block_reason(ThreadBlockReason::Generic);
        (*thread).parked_deadline_tsc.store(0, Ordering::Release);
        (*thread)
            .placement
            .store(placement.as_u8(), Ordering::Release);
        (*thread).pinned_vcpu.store(bound_vcpu, Ordering::Release);
        (*thread).next = ptr::null_mut();
        (*thread).wait_next = ptr::null_mut();
        (*thread).cancel_next = ptr::null_mut();
        (*thread)
            .home_vcpu_hint
            .store(bound_vcpu, Ordering::Release);
    }
}

/// Creates a thread for a spawn. The guard keeps the caller on this vCPU until
/// it has queued the thread.
///
/// Free stacks can sit in the caches of running vCPUs. When there are none
/// anywhere else, it asks those vCPUs to share theirs and keeps trying
/// for `STACK_WAIT_MS`. The calling thread yields meanwhile, so threads on this
/// vCPU can also exit. A caller that cannot yield fails at once, but its request
/// still helps the next spawn.
fn create_thread(
    join_mode: SpawnJoinMode,
) -> Result<(SchedulerPreemptGuard, *mut Thread), SpawnError> {
    let mut deadline = None;
    let mut request = 0;
    loop {
        let guard = SchedulerPreemptGuard::new();
        let percpu = get_percpu();
        if percpu.vcpu_id >= MAX_SUPPORTED_VCPUS {
            return Err(SpawnError::ResourceExhausted);
        }

        // Read before the attempt, so that the attempt sees the stacks that
        // these answers shared.
        let answered = deadline.is_some() && Scheduler::stack_request_answered(request);
        match percpu.scheduler.get_or_create_thread(join_mode) {
            Ok(thread) => {
                if deadline.is_some() {
                    // The refill can take more than one of the few stacks
                    // left, and others may be waiting for them.
                    Scheduler::share_cached_stacks();
                }
                return Ok((guard, thread));
            }
            Err(CreateThreadError::NoStack) => {}
            Err(CreateThreadError::Failed) => return Err(SpawnError::ResourceExhausted),
        }

        // Another vCPU may have taken the shared stacks into its cache, so
        // ask again once everyone has answered.
        if deadline.is_none() || answered {
            request = STACK_REQUESTS
                .fetch_add(1, Ordering::AcqRel)
                .wrapping_add(1);
        }
        let can_yield =
            !percpu.scheduler.current.is_null() && crate::percpu::preempt_count_of(percpu) == 1;
        let now = read_tsc();
        let limit = STACK_WAIT_MS * percpu.scheduler.tsc_khz;
        if !can_yield || now >= *deadline.get_or_insert(now.saturating_add(limit)) {
            return Err(SpawnError::ResourceExhausted);
        }
        drop(guard);
        yield_now();
    }
}

fn spawn_thread_with_placement(
    entry: fn(),
    placement: ThreadPlacement,
    enqueue_front: bool,
    join_mode: SpawnJoinMode,
) -> Result<*mut JoinState, SpawnError> {
    let (_guard, thread) = create_thread(join_mode)?;
    let vcpu_id = this_vcpu_id();
    let sched = &mut get_percpu().scheduler;

    unsafe {
        prepare_thread_context(
            thread,
            entry as usize as u64,
            thread_entry_wrapper as *const () as u64,
            placement,
            vcpu_id,
        );
    }

    // Once queued, the thread can run on another vCPU, exit and be freed.
    let join_state = unsafe { (*thread).join_state };
    if enqueue_front {
        sched.enqueue_preempted(thread);
    } else {
        sched.enqueue(thread);
    }

    Ok(join_state)
}

fn spawn_with_placement(
    entry: fn(),
    placement: ThreadPlacement,
    enqueue_front: bool,
) -> Result<JoinHandle, SpawnError> {
    let join_state =
        spawn_thread_with_placement(entry, placement, enqueue_front, SpawnJoinMode::Joinable)?;
    Ok(JoinHandle::new(join_state))
}

pub fn spawn(entry: fn()) -> Result<JoinHandle, SpawnError> {
    spawn_with_placement(entry, ThreadPlacement::Movable, false)
}

pub fn spawn_detached(entry: fn()) -> Result<(), SpawnError> {
    spawn_thread_with_placement(
        entry,
        ThreadPlacement::Movable,
        false,
        SpawnJoinMode::Detached,
    )
    .map(|_| ())
}

extern "C" fn thread_entry_wrapper() {
    let entry_addr: u64;
    unsafe {
        asm!("mov {}, r12", out(reg) entry_addr);

        let entry_fn: fn() = core::mem::transmute(entry_addr);
        entry_fn();

        mark_current_thread_dead();
    }

    loop {
        unsafe { asm!("hlt") }
    }
}

pub fn get_vcpu_id() -> usize {
    this_vcpu_id()
}

pub fn spawn_pinned(entry: fn()) -> Result<JoinHandle, SpawnError> {
    spawn_with_placement(entry, ThreadPlacement::Pinned, false)
}

pub(crate) fn spawn_pinned_detached(entry: fn()) -> Result<(), SpawnError> {
    spawn_thread_with_placement(
        entry,
        ThreadPlacement::Pinned,
        false,
        SpawnJoinMode::Detached,
    )
    .map(|_| ())
}

pub fn spawn_head(entry: fn()) -> Result<JoinHandle, SpawnError> {
    spawn_with_placement(entry, ThreadPlacement::Movable, true)
}

pub fn spawn_batch(entries: &[fn()]) -> Result<Vec<JoinHandle>, SpawnError> {
    let mut handles = Vec::with_capacity(entries.len());
    for &entry in entries {
        handles.push(spawn(entry)?);
    }
    Ok(handles)
}

fn spawn_closure_with_placement(
    f: Box<dyn FnOnce()>,
    placement: ThreadPlacement,
) -> Result<JoinHandle, SpawnError> {
    let (_guard, thread) = create_thread(SpawnJoinMode::Joinable)?;
    let vcpu_id = this_vcpu_id();
    let sched = &mut get_percpu().scheduler;

    unsafe {
        // Double-box to get a thin pointer: Box<Box<dyn FnOnce()>>
        let double_boxed = Box::new(f);
        let closure_ptr = Box::into_raw(double_boxed) as u64;
        prepare_thread_context(
            thread,
            closure_ptr,
            closure_entry_wrapper as *const () as u64,
            placement,
            vcpu_id,
        );
    }

    // Once queued, the thread can run on another vCPU, exit and be freed.
    let join_state = unsafe { (*thread).join_state };
    sched.enqueue(thread);
    Ok(JoinHandle::new(join_state))
}

pub fn spawn_closure(f: Box<dyn FnOnce()>) -> Result<JoinHandle, SpawnError> {
    spawn_closure_with_placement(f, ThreadPlacement::Movable)
}

pub fn spawn_pinned_closure(f: Box<dyn FnOnce()>) -> Result<JoinHandle, SpawnError> {
    spawn_closure_with_placement(f, ThreadPlacement::Pinned)
}

extern "C" fn closure_entry_wrapper() {
    unsafe {
        // Read the double-boxed closure pointer from r12
        let closure_ptr: u64;
        asm!("mov {}, r12", out(reg) closure_ptr);

        // Move the closure out, which frees the outer box here. It cannot wait
        // for the end of scope: marking the thread dead never returns.
        let closure: Box<dyn FnOnce()> = *Box::from_raw(closure_ptr as *mut Box<dyn FnOnce()>);
        closure();

        mark_current_thread_dead();
    }

    loop {
        unsafe { asm!("hlt") }
    }
}

/// Guest-side unit tests for the oldest_ready_tsc publisher.
///
/// These cover the 8-test matrix for `oldest_ready_tsc`. The crate
/// declares `test = false` because it targets `x86_64-unknown-none`;
/// `just test fluxos-unit` runs them on the host target.
#[cfg(test)]
mod sched_oldest_ready_tests {
    use super::*;
    use crate::thread::{
        AsyncThreadContext, Thread, ThreadBlockReason, ThreadContext, ThreadPlacement,
        ThreadResumeKind, ThreadState,
    };
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};

    fn mk_thread(runnable_tsc: u64, placement: ThreadPlacement) -> *mut Thread {
        let boxed = Box::new(Thread {
            id: 0,
            context: ThreadContext::new(),
            async_context: AsyncThreadContext::new(),
            resume_kind: ThreadResumeKind::Cooperative,
            state: AtomicU8::new(ThreadState::Ready.as_u8()),
            handoff_busy: AtomicBool::new(false),
            poll_waiting: AtomicBool::new(false),
            queued: AtomicBool::new(false),
            runnable_tsc,
            stack_base: ptr::null_mut(),
            stack_size: 0,
            join_state: ptr::null_mut(),
            park_permit: AtomicBool::new(false),
            park_timed_out: AtomicBool::new(false),
            wait_queue_waiting: AtomicBool::new(false),
            wait_queue_owner: AtomicUsize::new(0),
            cancel_waiting: AtomicBool::new(false),
            block_reason: AtomicU8::new(ThreadBlockReason::Generic.as_u8()),
            parked_deadline_tsc: AtomicUsize::new(0),
            task_class: AtomicU8::new(0),
            parallelism_hint: AtomicUsize::new(0),
            placement: AtomicU8::new(placement.as_u8()),
            pinned_vcpu: AtomicUsize::new(0),
            next: ptr::null_mut(),
            wait_next: ptr::null_mut(),
            wait_linked: AtomicBool::new(false),
            refs: AtomicUsize::new(1),
            cancel_next: ptr::null_mut(),
            sleep_next: ptr::null_mut(),
            sleep_prev: ptr::null_mut(),
            sleep_vcpu: AtomicUsize::new(NOT_SLEEPING),
            home_vcpu_hint: AtomicUsize::new(0),
        });
        Box::leak(boxed) as *mut Thread
    }

    fn combined_oldest(movable: &RunQueue, pinned: &RunQueue) -> u64 {
        let m = movable.head_ready_tsc().unwrap_or(u64::MAX);
        let p = pinned.head_ready_tsc().unwrap_or(u64::MAX);
        m.min(p)
    }

    fn drain_order(queue: &mut RunQueue) -> Vec<u64> {
        core::iter::from_fn(|| queue.dequeue())
            .map(|thread| unsafe { (*thread).runnable_tsc })
            .collect()
    }

    #[test]
    fn yielding_threads_take_turns_when_the_ring_overflows() {
        let threads = RUN_QUEUE_CAPACITY as u64 * 3;
        let mut queue = RunQueue::new();
        for tsc in 0..threads {
            queue.enqueue_preserving_timestamp(mk_thread(tsc, ThreadPlacement::Movable));
        }
        for turn in 0..threads * 4 {
            let thread = queue.dequeue().unwrap();
            assert_eq!(unsafe { (*thread).runnable_tsc }, turn % threads);
            queue.enqueue_preserving_timestamp(thread);
        }
        assert_eq!(queue.len() as u64, threads);
    }

    #[test]
    fn enqueue_front_goes_first_when_the_ring_is_full() {
        for extra in [0, 1, 5] {
            let threads = RUN_QUEUE_CAPACITY as u64 + extra;
            let mut queue = RunQueue::new();
            for tsc in 1..=threads {
                queue.enqueue_preserving_timestamp(mk_thread(tsc, ThreadPlacement::Movable));
            }
            queue.enqueue_front_preserving_timestamp(mk_thread(0, ThreadPlacement::Movable));
            assert_eq!(queue.head_ready_tsc(), Some(0));
            assert_eq!(drain_order(&mut queue), (0..=threads).collect::<Vec<_>>());
            assert!(queue.is_empty());
        }
    }

    #[test]
    fn blocked_handoff_rechecks_permit_after_finish() {
        let mut sched = Scheduler::new(0);
        let thread = mk_thread(0, ThreadPlacement::Movable);
        unsafe {
            (*thread).set_state(ThreadState::Blocked);
            (*thread).set_block_reason(ThreadBlockReason::ExternalIo);
            (*thread).handoff_busy.store(true, Ordering::Release);
        }
        sched.blocked_threads.store(1, Ordering::Release);
        sched
            .external_io_blocked_threads
            .store(1, Ordering::Release);

        assert!(
            !sched.consume_blocked_park_permit(thread),
            "no permit was present before releasing handoff"
        );
        Scheduler::finish_thread_handoff(thread);
        unsafe {
            (*thread).park_permit.store(true, Ordering::Release);
        }
        assert!(
            sched.consume_blocked_park_permit(thread),
            "permit published during handoff release must make the thread ready"
        );

        unsafe {
            assert_eq!((*thread).state(), ThreadState::Ready);
            assert!(!(*thread).handoff_busy.load(Ordering::Acquire));
        }
        assert_eq!(sched.blocked_threads.load(Ordering::Acquire), 0);
        assert_eq!(sched.external_io_blocked_threads.load(Ordering::Acquire), 0);
    }

    /// A waker can be delayed until the thread has parked again. A wake that does
    /// not make the thread ready must not touch the deadline of that park.
    #[test]
    fn late_wake_keeps_the_next_deadline() {
        let thread = mk_thread(0, ThreadPlacement::Movable);
        unsafe {
            (*thread).set_state(ThreadState::Running);
            (*thread).parked_deadline_tsc.store(500, Ordering::Release);

            assert!(unpark_thread(thread));
            assert!((*thread).park_permit.load(Ordering::Acquire));
            assert_eq!((*thread).parked_deadline_tsc.load(Ordering::Acquire), 500);
        }
    }

    /// The deadline won, so the wait has to report a timeout.
    #[test]
    fn late_wake_keeps_an_expired_timeout() {
        let thread = mk_thread(0, ThreadPlacement::Movable);
        unsafe {
            (*thread).set_state(ThreadState::Ready);
            (*thread).park_timed_out.store(true, Ordering::Release);

            unpark_thread(thread);
            assert!((*thread).park_timed_out.load(Ordering::Acquire));
        }
    }

    #[test]
    fn oldest_on_empty_to_one() {
        let mut q = RunQueue::new();
        assert_eq!(q.head_ready_tsc(), None);
        let t = mk_thread(100, ThreadPlacement::Movable);
        q.enqueue_preserving_timestamp(t);
        assert_eq!(q.head_ready_tsc(), Some(100));
    }

    #[test]
    fn oldest_on_append_noop() {
        let mut q = RunQueue::new();
        let a = mk_thread(100, ThreadPlacement::Movable);
        let b = mk_thread(200, ThreadPlacement::Movable);
        q.enqueue_preserving_timestamp(a);
        q.enqueue_preserving_timestamp(b);
        // Appending B at the tail must not change the head (A is still oldest).
        assert_eq!(q.head_ready_tsc(), Some(100));
    }

    #[test]
    fn oldest_on_dequeue_head() {
        let mut q = RunQueue::new();
        let a = mk_thread(100, ThreadPlacement::Movable);
        let b = mk_thread(200, ThreadPlacement::Movable);
        q.enqueue_preserving_timestamp(a);
        q.enqueue_preserving_timestamp(b);
        let popped = q.dequeue();
        assert_eq!(popped, Some(a));
        assert_eq!(q.head_ready_tsc(), Some(200));
    }

    #[test]
    fn oldest_on_dequeue_to_empty() {
        let mut q = RunQueue::new();
        let a = mk_thread(100, ThreadPlacement::Movable);
        q.enqueue_preserving_timestamp(a);
        let _ = q.dequeue();
        assert_eq!(q.head_ready_tsc(), None);
    }

    #[test]
    fn oldest_on_front_enqueue() {
        let mut q = RunQueue::new();
        let a = mk_thread(100, ThreadPlacement::Movable);
        let b = mk_thread(50, ThreadPlacement::Movable);
        q.enqueue_preserving_timestamp(a);
        // A preempted thread inserts at the front, becoming the new head.
        q.enqueue_front_preserving_timestamp(b);
        assert_eq!(q.head_ready_tsc(), Some(50));
    }

    #[test]
    fn oldest_respects_movable_vs_pinned_min() {
        let mut movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        let m = mk_thread(150, ThreadPlacement::Movable);
        let p = mk_thread(100, ThreadPlacement::Pinned);
        movable.enqueue_preserving_timestamp(m);
        pinned.enqueue_preserving_timestamp(p);
        // Combined oldest is MIN across the two run queues.
        assert_eq!(combined_oldest(&movable, &pinned), 100);
    }

    #[test]
    fn oldest_respects_pinned_only() {
        let movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        let p = mk_thread(200, ThreadPlacement::Pinned);
        pinned.enqueue_preserving_timestamp(p);
        // Movable empty → pinned head wins.
        assert_eq!(combined_oldest(&movable, &pinned), 200);
    }

    #[test]
    fn head_is_the_thread_dequeue_returns_next() {
        let mut queue = RunQueue::new();
        assert!(queue.head().is_null());
        // One more than the ring holds, so the last thread sits in overflow.
        for tsc in 0..=RUN_QUEUE_CAPACITY as u64 {
            queue.enqueue_preserving_timestamp(mk_thread(tsc, ThreadPlacement::Movable));
        }
        while !queue.head().is_null() {
            let head = queue.head();
            assert_eq!(queue.dequeue(), Some(head));
        }
        assert_eq!(queue.dequeue(), None);
    }

    #[test]
    fn dequeue_oldest_ready_picks_movable_when_older() {
        let mut movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        let m = mk_thread(100, ThreadPlacement::Movable);
        let p = mk_thread(200, ThreadPlacement::Pinned);
        movable.enqueue_preserving_timestamp(m);
        pinned.enqueue_preserving_timestamp(p);
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            Some(m)
        );
    }

    #[test]
    fn dequeue_oldest_ready_picks_pinned_when_older() {
        let mut movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        let m = mk_thread(200, ThreadPlacement::Movable);
        let p = mk_thread(100, ThreadPlacement::Pinned);
        movable.enqueue_preserving_timestamp(m);
        pinned.enqueue_preserving_timestamp(p);
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            Some(p)
        );
    }

    #[test]
    fn dequeue_oldest_ready_tie_breaks_to_pinned() {
        let mut movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        let m = mk_thread(100, ThreadPlacement::Movable);
        let p = mk_thread(100, ThreadPlacement::Pinned);
        movable.enqueue_preserving_timestamp(m);
        pinned.enqueue_preserving_timestamp(p);
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            Some(p)
        );
    }

    #[test]
    fn dequeue_oldest_ready_handles_single_and_empty_queues() {
        let mut movable = RunQueue::new();
        let mut pinned = RunQueue::new();
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            None
        );

        let m = mk_thread(100, ThreadPlacement::Movable);
        movable.enqueue_preserving_timestamp(m);
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            Some(m)
        );
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            None
        );

        let p = mk_thread(200, ThreadPlacement::Pinned);
        pinned.enqueue_preserving_timestamp(p);
        assert_eq!(
            Scheduler::dequeue_oldest_ready(&mut movable, &mut pinned),
            Some(p)
        );
    }

    /// The resume path no longer publishes, so the values a resume would
    /// have published must already be the values an empty pair of run queues
    /// produces. Both branches of the scheduler loop's `next` selection rely on
    /// this: `dequeue` publishes exactly these values when it finds nothing,
    /// and the local-handoff branch — which publishes nothing — is taken only
    /// when both run queues are empty.
    #[test]
    fn empty_run_queues_snapshot_is_zero_depth_zero_delay_and_the_sentinel() {
        let sched = Scheduler::new(0);
        let mut movable = RunQueue::new();
        let pinned = RunQueue::new();
        let now_tsc = 1_000_000u64;

        let snapshot = sched.queue_snapshot(&mut movable, &pinned, now_tsc);
        assert_eq!(snapshot.depth, 0);
        assert_eq!(snapshot.queue_delay_ns, 0);
        assert_eq!(snapshot.oldest_ready_tsc, u64::MAX);

        // `metric_snapshot` is the part `write_metrics` writes, and it must
        // not read the clock into a delay when there is nothing queued.
        assert_eq!(sched.metric_snapshot(&movable, &pinned, now_tsc), (0, 0));
        assert_eq!(
            sched.metric_snapshot(&movable, &pinned, now_tsc.wrapping_add(1 << 40)),
            (0, 0)
        );
    }

    /// Two vCPUs changed the queues, and the first one was slower to tell the host.
    #[test]
    fn an_old_queue_snapshot_does_not_replace_a_newer_one() {
        let sched = Scheduler::new(0);
        let mut block = hyperflux_common::VcpuControlBlock::new(0);
        let snapshot = || {
            sched.queue_snapshot(
                &mut sched.movable_run_queue.lock(),
                &sched.pinned_run_queue.lock(),
                200,
            )
        };
        let empty = snapshot();
        sched
            .pinned_run_queue
            .lock()
            .enqueue_preserving_timestamp(mk_thread(100, ThreadPlacement::Pinned));
        let waiting = snapshot();

        sched.write_queue_snapshot(&mut block, waiting);
        sched.write_queue_snapshot(&mut block, empty);
        assert_eq!((block.runqueue_depth, block.oldest_ready_tsc()), (1, 100));

        sched.pinned_run_queue.lock().dequeue();
        sched.write_queue_snapshot(&mut block, snapshot());
        assert_eq!(
            (block.runqueue_depth, block.oldest_ready_tsc()),
            (0, u64::MAX)
        );
    }

    #[test]
    fn oldest_sentinel_at_init() {
        // Fresh VcpuControlBlock::new must initialize extension_bytes[20..28]
        // to u64::MAX.to_le_bytes() so the host does not spoof queue pressure
        // before the first enqueue.
        let block = hyperflux_common::VcpuControlBlock::new(0);
        let bytes =
            &block.extension_bytes[OLDEST_READY_TSC_EXT_OFFSET..OLDEST_READY_TSC_EXT_OFFSET + 8];
        assert_eq!(bytes, &u64::MAX.to_le_bytes());
        // And the dedicated accessor returns the sentinel too.
        assert_eq!(block.oldest_ready_tsc(), u64::MAX);
    }

    #[test]
    fn mixed_generic_and_external_io_waiters_still_yield_to_host() {
        assert!(Scheduler::should_yield_for_external_io_waiters(
            2, 1, false, false
        ));
    }

    #[test]
    fn external_io_waiters_do_not_yield_over_local_timers_or_due_packet_work() {
        assert!(!Scheduler::should_yield_for_external_io_waiters(
            2, 1, true, false
        ));
        assert!(!Scheduler::should_yield_for_external_io_waiters(
            2, 1, false, true
        ));
    }

    #[test]
    fn external_io_waiters_can_yield_over_sleepers_for_packet_diagnostic() {
        assert!(should_yield_for_external_io_waiters_policy(
            2, 1, true, false, true
        ));
        assert!(!should_yield_for_external_io_waiters_policy(
            2, 1, true, true, true
        ));
    }

    #[test]
    fn pure_generic_blockers_do_not_use_packet_external_yield_path() {
        assert!(!Scheduler::should_yield_for_external_io_waiters(
            1, 0, false, false
        ));
    }

    /// Siblings read the movable queue's length without its lock, so the
    /// sample must follow every change made under the lock.
    #[test]
    fn movable_queue_sample_follows_each_lock_release() {
        let sched = Scheduler::new(0);
        assert_eq!(sched.movable_queue_sample(), (0, u64::MAX));

        sched
            .movable_run_queue
            .lock()
            .enqueue_preserving_timestamp(mk_thread(100, ThreadPlacement::Movable));
        sched
            .movable_run_queue
            .lock()
            .enqueue_preserving_timestamp(mk_thread(200, ThreadPlacement::Movable));
        assert_eq!(sched.movable_queue_sample(), (2, 100));

        let batch = sched.movable_run_queue.lock().drain_front_to_batch(1);
        assert_eq!(batch.len(), 1);
        assert_eq!(sched.movable_queue_sample(), (1, 200));

        let batch = sched.movable_run_queue.lock().drain_front_to_batch(1);
        assert_eq!(batch.len(), 1);
        assert_eq!(sched.movable_queue_sample(), (0, u64::MAX));
    }

    /// A polling vCPU skips a sibling's queue by its sample, so the sample has
    /// to say whether the head can run, not only whether the queue is empty.
    #[test]
    fn sampled_head_can_run_only_when_the_head_is_not_polling() {
        let sched = Scheduler::new(0);
        assert!(!sched.movable_run_queue.scan.head_can_run());

        let polling = mk_thread(100, ThreadPlacement::Movable);
        unsafe { (*polling).poll_waiting.store(true, Ordering::Release) };
        sched
            .movable_run_queue
            .lock()
            .enqueue_preserving_timestamp(polling);
        assert!(!sched.movable_run_queue.scan.head_can_run());

        sched
            .movable_run_queue
            .lock()
            .enqueue_preserving_timestamp(mk_thread(200, ThreadPlacement::Movable));
        assert!(!sched.movable_run_queue.scan.head_can_run());

        assert_eq!(
            sched.movable_run_queue.lock().drain_front_to_batch(1).len(),
            1
        );
        assert!(sched.movable_run_queue.scan.head_can_run());

        assert_eq!(
            sched.movable_run_queue.lock().drain_front_to_batch(1).len(),
            1
        );
        assert!(!sched.movable_run_queue.scan.head_can_run());
    }

    fn mk_sleeper(deadline_tsc: usize) -> *mut Thread {
        let thread = mk_thread(0, ThreadPlacement::Movable);
        unsafe {
            (*thread).set_state(ThreadState::Blocked);
            (*thread)
                .parked_deadline_tsc
                .store(deadline_tsc, Ordering::Release);
        }
        thread
    }

    /// A thread that is woken early and resumes elsewhere must leave the
    /// other sleepers on the list, wherever it was linked.
    #[test]
    fn removing_a_sleeper_keeps_the_others() {
        for removed in 0..3 {
            let list = SleepList::new();
            let sleepers = [mk_sleeper(10), mk_sleeper(10), mk_sleeper(10)];
            for &thread in &sleepers {
                list.insert(5, thread);
            }
            list.remove(5, sleepers[removed]);
            // A second removal, or one through the wrong list, does nothing.
            list.remove(5, sleepers[removed]);
            list.remove(4, sleepers[(removed + 1) % 3]);

            let mut expired: Vec<_> = list.take_ready(|_| true).collect();
            expired.sort();
            let mut kept: Vec<_> = (0..3)
                .filter(|&i| i != removed)
                .map(|i| sleepers[i])
                .collect();
            kept.sort();
            assert_eq!(expired, kept);
            assert!(list.is_empty());
            for &thread in &sleepers {
                assert_eq!(
                    unsafe { (*thread).sleep_vcpu.load(Ordering::Relaxed) },
                    NOT_SLEEPING
                );
            }
        }
    }

    /// Only blocked threads that match are taken. One that a waker already
    /// made ready stays linked until it removes itself.
    #[test]
    fn take_ready_leaves_unmatched_and_woken_sleepers() {
        let list = SleepList::new();
        let (due, later, woken) = (mk_sleeper(10), mk_sleeper(99), mk_sleeper(10));
        for thread in [due, later, woken] {
            list.insert(0, thread);
        }
        unsafe { (*woken).set_state(ThreadState::Ready) };

        let taken: Vec<_> = list
            .take_ready(|thread| thread.parked_deadline_tsc.load(Ordering::Relaxed) <= 50)
            .collect();
        assert_eq!(taken, [due]);
        assert_eq!(list.len.load(Ordering::Relaxed), 2);

        list.remove(0, woken);
        assert_eq!(list.take_ready(|_| true).collect::<Vec<_>>(), [later]);
    }

    /// The host wakes a vCPU for the first thread that still waits, in whatever
    /// order they went to sleep.
    #[test]
    fn first_deadline_is_the_earliest_of_the_blocked_sleepers() {
        let list = SleepList::new();
        assert_eq!(list.first_deadline(), None);

        let sleepers = [mk_sleeper(30), mk_sleeper(20), mk_sleeper(40)];
        for thread in sleepers {
            list.insert(0, thread);
        }
        assert_eq!(list.first_deadline(), Some(20));

        // Its waker already queued this one.
        unsafe { (*sleepers[1]).set_state(ThreadState::Ready) };
        assert_eq!(list.first_deadline(), Some(30));

        for thread in sleepers {
            list.remove(0, thread);
        }
        assert_eq!(list.first_deadline(), None);
    }

    /// A vCPU that executes again after a wait must stop being a victim its
    /// siblings drain, also when no Activate command came with the resume.
    #[test]
    fn ended_wait_stops_siblings_draining_the_queue() {
        const WAITER: usize = MAX_SUPPORTED_VCPUS - 1;
        let waiter = Box::leak(Box::new(crate::percpu::PerVcpu::new(WAITER)));
        waiter
            .scheduler
            .movable_run_queue
            .lock()
            .enqueue_preserving_timestamp(mk_thread(100, ThreadPlacement::Movable));
        SCHEDULERS[WAITER].store(waiter, Ordering::SeqCst);
        let drained_by_sibling =
            || Scheduler::select_parked_steal_victim(MAX_SUPPORTED_VCPUS, 0, 1) == Some(WAITER);

        waiter.scheduler.set_parked_draining(true);
        assert!(drained_by_sibling(), "a waiting vCPU's queue is drained");

        waiter.scheduler.end_wait();
        assert!(!drained_by_sibling(), "a running vCPU keeps its queue");
        assert!(waiter.scheduler.resident_accounted);

        waiter.scheduler.release_resident_for_forced_parking();
        SCHEDULERS[WAITER].store(ptr::null_mut(), Ordering::SeqCst);
    }

    #[test]
    fn hlt_yield_notify_defaults_on() {
        assert!(hlt_yield_notify_enabled_from_env(None, None));
    }

    #[test]
    fn hlt_yield_notify_explicit_env_overrides_default() {
        assert!(!hlt_yield_notify_enabled_from_env(Some("0"), None));
        assert!(!hlt_yield_notify_enabled_from_env(
            Some("false"),
            Some("hlt")
        ));
        assert!(hlt_yield_notify_enabled_from_env(Some("1"), None));
    }

    #[test]
    fn legacy_yield_notify_selects_hlt_mode() {
        assert!(hlt_yield_notify_enabled_from_env(None, Some("hlt")));
        assert!(!hlt_yield_notify_enabled_from_env(None, Some("io")));
    }

    #[test]
    fn scheduler_stack_zero_policy_skips_only_clean_initial_boot() {
        assert!(!should_zero_scheduler_stack(
            SchedulerStackInitKind::InitialBoot,
            true
        ));
        assert!(should_zero_scheduler_stack(
            SchedulerStackInitKind::InitialBoot,
            false
        ));
        assert!(should_zero_scheduler_stack(
            SchedulerStackInitKind::Reentry,
            true
        ));
        assert!(should_zero_scheduler_stack(
            SchedulerStackInitKind::Reentry,
            false
        ));
    }

    #[test]
    fn spinning_vcpus_env_defaults_to_zero() {
        assert_eq!(spinning_vcpus_from_env_value(None, 8), 0);
    }

    #[test]
    fn spinning_vcpus_env_parses_valid_values() {
        assert_eq!(spinning_vcpus_from_env_value(Some("2"), 8), 2);
    }

    #[test]
    fn spinning_vcpus_env_invalid_values_disable_spinning() {
        assert_eq!(spinning_vcpus_from_env_value(Some("bad"), 8), 0);
    }

    #[test]
    fn spinning_vcpus_env_clamps_to_configured_vcpus() {
        assert_eq!(spinning_vcpus_from_env_value(Some("16"), 8), 8);
    }

    #[test]
    fn resident_counter_preserves_spin_floor_on_voluntary_yield() {
        let counter = AtomicUsize::new(2);

        assert!(!try_release_resident_counter_for_voluntary_yield(
            &counter, 2
        ));
        assert_eq!(counter.load(Ordering::Acquire), 2);

        assert!(try_release_resident_counter_for_voluntary_yield(
            &counter, 1
        ));
        assert_eq!(counter.load(Ordering::Acquire), 1);
    }

    #[test]
    fn idle_wait_policy_holds_packet_resident_without_spin_floor() {
        assert_eq!(
            idle_wait_action_for_reason(IdleWaitReason::PacketResidentHold, 0),
            IdleWaitAction::ResidentHold
        );
        assert_eq!(
            idle_wait_action_for_reason(IdleWaitReason::BlockedThreads, 0),
            IdleWaitAction::VoluntaryYield
        );
    }

    #[test]
    fn stack_request_answers_survive_counter_wrap() {
        assert!(stack_request_reached(5, 5));
        assert!(stack_request_reached(6, 5));
        assert!(!stack_request_reached(4, 5));
        assert!(stack_request_reached(0, usize::MAX));
        assert!(!stack_request_reached(usize::MAX, 0));
    }

    #[test]
    fn idle_wait_policy_routes_plain_waits_through_spin_floor() {
        for reason in [IdleWaitReason::PlainIdle, IdleWaitReason::BlockedThreads] {
            assert_eq!(
                idle_wait_action_for_reason(reason, 1),
                IdleWaitAction::VoluntaryYield
            );
        }
        assert_eq!(
            idle_wait_action_for_reason(IdleWaitReason::PacketResidentHold, 1),
            IdleWaitAction::ResidentHold
        );
    }

    #[test]
    fn async_interrupt_resume_defers_behind_ready_work() {
        assert!(should_defer_ready_resume(false, true, false, true));
        assert!(!should_defer_ready_resume(false, true, false, false));
        assert!(!should_defer_ready_resume(false, false, false, true));
    }

    #[test]
    fn direct_async_interrupt_return_defers_behind_ready_work() {
        assert!(should_defer_ready_resume(false, false, true, true));
        assert!(!should_defer_ready_resume(false, false, true, false));
    }

    #[test]
    fn forced_resident_release_bypasses_spin_floor() {
        let counter = AtomicUsize::new(1);
        release_resident_counter(&counter);
        assert_eq!(counter.load(Ordering::Acquire), 0);
    }
}

unsafe fn mark_current_thread_dead() {
    crate::interrupts::local_irq_disable();
    let sched = &mut get_percpu().scheduler;

    if !sched.current.is_null() {
        let current = sched.current;

        sched.assert_current_stack_matches_thread(current, "thread_exit");

        // Publish the uThread-to-scheduler handoff before waking a join waiter.
        // JoinState::mark_done() can enqueue that waiter through spinlocks that
        // deliberately reopen local IRQs while preemption is disabled. If the
        // current pointer still names this exiting thread in that window, a
        // forced-preempt interrupt can save into a descriptor that is already on
        // its death path. Keep this handoff non-preemptible by making the
        // switching ownership visible first.
        Scheduler::mark_preempt_owner_switching_to_scheduler();
        sched.post_switch_current = current;
        sched.current = ptr::null_mut();
        unsafe {
            (*current).set_state(ThreadState::Dead);
            JoinState::mark_done((*current).join_state);
        }

        unsafe {
            let to = &sched.scheduler_context as *const ThreadContext;
            crate::context::context_switch_nosave_noirq(to);
        }
    }

    crate::interrupts::local_irq_enable();
    loop {
        unsafe { asm!("hlt") }
    }
}

/// Only compiled into the dedicated single-vCPU benchmark guest.
#[cfg(feature = "core-transfer-probe")]
fn transfer_probe() -> &'static hyperflux_common::transfer_probe::TransferProbe {
    // SAFETY: the shared ABI reserves this aligned, identity-mapped page for
    // the VM lifetime. Every field is atomic; zeroed memory is a valid block.
    unsafe { &*(hyperflux_common::transfer_probe::TRANSFER_PROBE_ADDR as *const _) }
}
