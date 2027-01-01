use alloc::boxed::Box;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_common::{
    MAX_SUPPORTED_VCPUS, RUNTIME_CAPACITY_ABI_VERSION, RUNTIME_CAPACITY_BASE, RuntimeCapacityBlock,
    RuntimeCapacitySnapshot,
};

use crate::percpu::{preempt_disable, preempt_enable, preempt_is_disabled, rdgsbase};
use crate::sync::{CancellationToken, Cancelled};
use crate::tcache::{
    Tcache, TcacheOps, TcacheShared, tcache_alloc_preempt_disabled, tcache_free_preempt_disabled,
};
use crate::time::Instant;
use crate::wait_list::ThreadRef;

/// Bytes of every thread's stack, with its guard page and thread-local variables.
/// `FLUXOS_THREAD_STACK_KB` sets it when the guest is built; see `build.rs`.
//
// x264 and Packet-heavy paths can take forced-preempt interrupts while already
// deep in Rust encode/network frames. Keep enough headroom for the saved async
// frame and scheduler handoff so a normal yield does not enter the guard page.
pub const THREAD_STACK_SIZE: usize = include!(concat!(env!("OUT_DIR"), "/thread_stack_size"));
const CAPACITY_WAIT_POLL_INTERVAL: Duration = Duration::from_micros(50);

#[unsafe(link_section = ".data.fluxos_read_mostly")]
static RUNTIME_CONFIGURED_VCPUS: AtomicUsize = AtomicUsize::new(0);

pub fn set_runtime_configured_vcpus(n: usize) {
    RUNTIME_CONFIGURED_VCPUS.store(n, Ordering::Release);
}

pub fn num_configured_vcpus() -> usize {
    let n = RUNTIME_CONFIGURED_VCPUS.load(Ordering::Acquire);
    if n == 0 { MAX_SUPPORTED_VCPUS } else { n }
}

fn runtime_capacity_block() -> &'static RuntimeCapacityBlock {
    let block = unsafe { &*(RUNTIME_CAPACITY_BASE as *const RuntimeCapacityBlock) };
    assert_eq!(
        block.abi_version, RUNTIME_CAPACITY_ABI_VERSION,
        "runtime-capacity ABI version mismatch"
    );
    block
}

pub(crate) fn read_runtime_capacity_snapshot() -> RuntimeCapacitySnapshot {
    runtime_capacity_block().stable_snapshot()
}

pub(crate) fn wait_for_runtime_capacity_change(
    observed_generation: u64,
    timeout: Option<Duration>,
) -> RuntimeCapacitySnapshot {
    let deadline = timeout.map(|duration| {
        crate::time::Instant::now()
            .checked_add(duration)
            .expect("capacity-change deadline should be representable")
    });

    loop {
        let snapshot = read_runtime_capacity_snapshot();
        if snapshot.generation != observed_generation {
            return snapshot;
        }

        if let Some(deadline) = deadline {
            let now = crate::time::Instant::now();
            if now >= deadline {
                return snapshot;
            }

            let remaining = deadline.saturating_duration_since(now);
            let sleep_for = core::cmp::min(remaining, CAPACITY_WAIT_POLL_INTERVAL);
            let _ = crate::sched::park_current(Some(sleep_for));
        } else {
            let _ = crate::sched::park_current(Some(CAPACITY_WAIT_POLL_INTERVAL));
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct ThreadContext {
    pub rsp: u64,
    pub rbx: u64,
    pub rbp: u64,
    pub r12: u64,
    pub r13: u64,
    pub r14: u64,
    pub r15: u64,
    pub rip: u64,
}

const _: () = assert!(core::mem::size_of::<ThreadContext>() == 64);

impl ThreadContext {
    pub const fn new() -> Self {
        Self {
            rsp: 0,
            rbx: 0,
            rbp: 0,
            r12: 0,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: 0,
        }
    }
}

impl Default for ThreadContext {
    fn default() -> Self {
        Self::new()
    }
}

/// For `fxsave64`, or for `xsave64` with the AVX registers.
#[repr(C)]
#[cfg_attr(not(feature = "avx2"), repr(align(16)))]
#[cfg_attr(feature = "avx2", repr(align(64)))]
pub(crate) struct VectorSaveArea {
    pub bytes: [u8; Self::SIZE],
}

impl VectorSaveArea {
    // `xsave64` adds a header of 64 bytes and the upper halves of 16 registers.
    const SIZE: usize = if cfg!(feature = "avx2") {
        512 + 64 + 16 * 16
    } else {
        512
    };

    pub(crate) const fn new() -> Self {
        Self {
            bytes: [0; Self::SIZE],
        }
    }
}

#[repr(C)]
pub(crate) struct AsyncThreadContext {
    pub stack_ptr: u64,
    pub vectors: VectorSaveArea,
}

impl AsyncThreadContext {
    pub(crate) const fn new() -> Self {
        Self {
            stack_ptr: 0,
            vectors: VectorSaveArea::new(),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ThreadResumeKind {
    Cooperative = 0,
    AsyncInterrupt = 1,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ThreadState {
    Dead = 0,
    Ready = 1,
    Running = 2,
    Blocked = 3,
}

impl ThreadState {
    pub(crate) const fn as_u8(self) -> u8 {
        self as u8
    }
}

impl From<u8> for ThreadState {
    fn from(value: u8) -> Self {
        match value {
            1 => ThreadState::Ready,
            2 => ThreadState::Running,
            3 => ThreadState::Blocked,
            _ => ThreadState::Dead,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskClass {
    Default = 0,
    LatencySensitive = 1,
    Background = 2,
}

impl TaskClass {
    pub(crate) const fn as_u8(self) -> u8 {
        self as u8
    }
}

impl From<u8> for TaskClass {
    fn from(value: u8) -> Self {
        match value {
            1 => TaskClass::LatencySensitive,
            2 => TaskClass::Background,
            _ => TaskClass::Default,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ThreadPlacement {
    Movable = 0,
    Pinned = 1,
}

impl ThreadPlacement {
    pub(crate) const fn as_u8(self) -> u8 {
        self as u8
    }
}

impl From<u8> for ThreadPlacement {
    fn from(value: u8) -> Self {
        match value {
            1 => ThreadPlacement::Pinned,
            _ => ThreadPlacement::Movable,
        }
    }
}

#[repr(C)]
pub(crate) struct JoinState {
    done: AtomicBool,
    waiter: AtomicPtr<Thread>,
    refs: AtomicUsize,
}

impl JoinState {
    fn reset_state() -> Self {
        Self {
            done: AtomicBool::new(false),
            waiter: AtomicPtr::new(ptr::null_mut()),
            refs: AtomicUsize::new(2),
        }
    }

    pub(crate) fn alloc_preempt_disabled() -> *mut Self {
        let percpu_ptr = rdgsbase();
        if !percpu_ptr.is_null() {
            debug_assert!(preempt_is_disabled());
            let join_tc = make_join_state_tcache();
            let percpu = unsafe { &mut *percpu_ptr };
            let ptr = tcache_alloc_preempt_disabled(&join_tc, &mut percpu.join_state_tcache_local);
            if !ptr.is_null() {
                unsafe { ptr::write(ptr, Self::reset_state()) };
                return ptr;
            }
        }

        Box::into_raw(Box::new(Self::reset_state()))
    }

    pub(crate) fn new_preempt_disabled() -> *mut Self {
        Self::alloc_preempt_disabled()
    }

    pub(crate) unsafe fn mark_done(ptr: *mut Self) {
        if ptr.is_null() {
            return;
        }
        let state = unsafe { &*ptr };
        state.done.store(true, Ordering::Release);
        let waiter = state.waiter.swap(ptr::null_mut(), Ordering::AcqRel);
        if !waiter.is_null() {
            // The slot's reference: the waiter may see `done`, return from
            // join and exit before this wake is over.
            let waiter = unsafe { ThreadRef::from_raw(waiter) };
            crate::sched::unpark_thread_after_current_completion(waiter.as_ptr());
        }
    }

    pub(crate) unsafe fn done(ptr: *mut Self) -> bool {
        !ptr.is_null() && unsafe { &*ptr }.done.load(Ordering::Acquire)
    }

    pub(crate) unsafe fn try_register_waiter(ptr: *mut Self, waiter: *mut Thread) -> bool {
        if ptr.is_null() {
            return true;
        }
        let state = unsafe { &*ptr };
        let current = state.waiter.load(Ordering::Acquire);
        if current == waiter {
            return true;
        }
        // The slot holds a reference to the waiter.
        let slot_ref = unsafe { ThreadRef::new(waiter) };
        let registered = state
            .waiter
            .compare_exchange(ptr::null_mut(), waiter, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if registered {
            let _ = slot_ref.into_raw();
        }
        registered
    }

    pub(crate) unsafe fn clear_waiter(ptr: *mut Self, waiter: *mut Thread) {
        if ptr.is_null() {
            return;
        }
        let state = unsafe { &*ptr };
        if state
            .waiter
            .compare_exchange(waiter, ptr::null_mut(), Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            drop(unsafe { ThreadRef::from_raw(waiter) });
        }
    }

    pub(crate) unsafe fn release(ptr: *mut Self) {
        if ptr.is_null() {
            return;
        }
        let state = unsafe { &*ptr };
        if state.refs.fetch_sub(1, Ordering::AcqRel) == 1 {
            unsafe { Self::free(ptr) };
        }
    }

    pub(crate) unsafe fn release_local_no_preempt_enable(ptr: *mut Self) {
        if ptr.is_null() {
            return;
        }
        let state = unsafe { &*ptr };
        if state.refs.fetch_sub(1, Ordering::AcqRel) == 1 {
            unsafe { Self::free_local_no_preempt_enable(ptr) };
        }
    }

    unsafe fn free(ptr: *mut Self) {
        if !rdgsbase().is_null() {
            if preempt_is_disabled() {
                let join_tc = make_join_state_tcache();
                let percpu_ptr = rdgsbase();
                let percpu = unsafe { &mut *percpu_ptr };
                tcache_free_preempt_disabled(&join_tc, &mut percpu.join_state_tcache_local, ptr);
            } else {
                preempt_disable();
                let join_tc = make_join_state_tcache();
                let percpu_ptr = rdgsbase();
                if !percpu_ptr.is_null() {
                    let percpu = unsafe { &mut *percpu_ptr };
                    tcache_free_preempt_disabled(
                        &join_tc,
                        &mut percpu.join_state_tcache_local,
                        ptr,
                    );
                    preempt_enable();
                } else {
                    preempt_enable();
                    drop(unsafe { Box::from_raw(ptr) });
                }
            }
            return;
        }

        drop(unsafe { Box::from_raw(ptr) });
    }

    unsafe fn free_local_no_preempt_enable(ptr: *mut Self) {
        let percpu_ptr = rdgsbase();
        if !percpu_ptr.is_null() {
            let join_tc = make_join_state_tcache();
            let percpu = unsafe { &mut *percpu_ptr };
            join_tc.free(&mut percpu.join_state_tcache_local, ptr);
            return;
        }

        drop(unsafe { Box::from_raw(ptr) });
    }
}

pub(crate) struct JoinStateHeapBackend;

impl TcacheOps for JoinStateHeapBackend {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        let mut allocated = 0;
        for slot in items.iter_mut().take(count) {
            let ptr = Box::into_raw(Box::new(JoinState::reset_state()));
            *slot = ptr.cast::<u8>();
            allocated += 1;
        }
        allocated
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        for &ptr in items.iter().take(count) {
            if !ptr.is_null() {
                drop(unsafe { Box::from_raw(ptr.cast::<JoinState>()) });
            }
        }
    }
}

pub(crate) static JOIN_STATE_HEAP_BACKEND: JoinStateHeapBackend = JoinStateHeapBackend;
pub(crate) static JOIN_STATE_TCACHE_SHARED: TcacheShared = TcacheShared::new();

pub(crate) fn make_join_state_tcache() -> Tcache<'static, JoinState, JoinStateHeapBackend> {
    Tcache::new(&JOIN_STATE_HEAP_BACKEND, &JOIN_STATE_TCACHE_SHARED)
}

pub struct ParkTimeoutResult {
    timed_out: bool,
}

impl ParkTimeoutResult {
    pub fn timed_out(&self) -> bool {
        self.timed_out
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitOutcome {
    Ready,
    TimedOut,
    Cancelled,
}

pub(crate) fn wait_with_cancel(
    timeout: Option<Duration>,
    token: Option<&CancellationToken>,
) -> WaitOutcome {
    let current = crate::sched::current_thread_ptr();
    assert!(
        !current.is_null(),
        "cancel-aware waits require a running guest thread"
    );

    if let Some(token) = token
        && (token.is_cancelled() || !token.register_waiter(current))
    {
        return WaitOutcome::Cancelled;
    }

    let timed_out = crate::sched::park_current(timeout);

    if let Some(token) = token {
        token.unregister_waiter(current);
        if token.is_cancelled() {
            return WaitOutcome::Cancelled;
        }
    }

    if timed_out {
        WaitOutcome::TimedOut
    } else {
        WaitOutcome::Ready
    }
}

/// Wakes one thread. It can outlive the thread, and then does nothing.
#[derive(Clone)]
pub struct UnparkHandle {
    thread: ThreadRef,
}

impl UnparkHandle {
    /// Ends the park that the thread is in, or else its next one. What the thread does
    /// until then does not use the unpark up. Several unparks before a park count as one.
    ///
    /// Returns false if the thread still has an earlier unpark for its next park.
    pub fn unpark(&self) -> bool {
        let thread = self.thread.as_ptr();
        // Before the wake, so that the park that it ends finds the unpark.
        let first = !unsafe { (*thread).unparked.swap(true, Ordering::AcqRel) };
        crate::sched::unpark_thread(thread);
        first
    }
}

#[derive(Clone)]
pub struct CurrentThread {
    thread: ThreadRef,
}

impl CurrentThread {
    pub fn unpark_handle(&self) -> UnparkHandle {
        UnparkHandle {
            thread: self.thread.clone(),
        }
    }
}

pub struct JoinHandle {
    join_state: *mut JoinState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TryJoinError {
    Pending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinTimeoutError {
    TimedOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinWaitError {
    TimedOut,
    Cancelled,
}

impl JoinHandle {
    pub(crate) fn new(join_state: *mut JoinState) -> Self {
        Self { join_state }
    }

    pub fn is_finished(&self) -> bool {
        unsafe { JoinState::done(self.join_state) }
    }

    pub fn try_join(&self) -> Result<(), TryJoinError> {
        if self.is_finished() {
            Ok(())
        } else {
            Err(TryJoinError::Pending)
        }
    }

    /// Waits until the thread is done, `timeout` passes or `token` is cancelled.
    ///
    /// The thread can finish before the waiter is registered, and an unrelated
    /// wake can end a park. So this checks for completion after registering and
    /// after every park.
    fn wait_done(
        &self,
        timeout: Option<Duration>,
        token: Option<&CancellationToken>,
    ) -> WaitOutcome {
        let join_state = self.join_state;
        if join_state.is_null() || self.is_finished() {
            return WaitOutcome::Ready;
        }

        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let waiter = crate::sched::current_thread_ptr();
        assert!(!waiter.is_null(), "a join requires a running guest thread");
        assert!(
            unsafe { JoinState::try_register_waiter(join_state, waiter) },
            "concurrent join waiters are not supported"
        );

        let mut outcome = WaitOutcome::Ready;
        while outcome == WaitOutcome::Ready && !self.is_finished() {
            let remaining =
                deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
            outcome = if remaining == Some(Duration::ZERO) {
                WaitOutcome::TimedOut
            } else {
                wait_with_cancel(remaining, token)
            };
        }
        unsafe { JoinState::clear_waiter(join_state, waiter) };

        if self.is_finished() {
            WaitOutcome::Ready
        } else {
            outcome
        }
    }

    pub fn join_timeout(&self, duration: Duration) -> Result<(), JoinTimeoutError> {
        if self.wait_done(Some(duration), None) == WaitOutcome::TimedOut {
            return Err(JoinTimeoutError::TimedOut);
        }
        Ok(())
    }

    pub fn join_cancelable(&self, token: &CancellationToken) -> Result<(), Cancelled> {
        if self.wait_done(None, Some(token)) == WaitOutcome::Cancelled {
            return Err(Cancelled);
        }
        Ok(())
    }

    pub fn join_timeout_cancelable(
        &self,
        duration: Duration,
        token: &CancellationToken,
    ) -> Result<(), JoinWaitError> {
        match self.wait_done(Some(duration), Some(token)) {
            WaitOutcome::Ready => Ok(()),
            WaitOutcome::TimedOut => Err(JoinWaitError::TimedOut),
            WaitOutcome::Cancelled => Err(JoinWaitError::Cancelled),
        }
    }

    pub fn detach(self) {
        drop(self);
    }

    /// Gives the handle up as a pointer, for `new`.
    #[cfg(feature = "std")]
    pub(crate) fn into_raw(self) -> *mut JoinState {
        core::mem::ManuallyDrop::new(self).join_state
    }

    pub fn join(self) {
        let _ = self.wait_done(None, None);
    }
}

impl Drop for JoinHandle {
    fn drop(&mut self) {
        unsafe { JoinState::release(self.join_state) };
        self.join_state = ptr::null_mut();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnError {
    ResourceExhausted,
}

pub fn spawn(entry: fn()) -> Result<JoinHandle, SpawnError> {
    crate::sched::spawn(entry)
}

pub fn spawn_detached(entry: fn()) -> Result<(), SpawnError> {
    crate::sched::spawn_detached(entry)
}

pub fn spawn_pinned(entry: fn()) -> Result<JoinHandle, SpawnError> {
    crate::sched::spawn_pinned(entry)
}

pub fn spawn_head(entry: fn()) -> Result<JoinHandle, SpawnError> {
    crate::sched::spawn_head(entry)
}

pub fn spawn_batch(entries: &[fn()]) -> Result<alloc::vec::Vec<JoinHandle>, SpawnError> {
    crate::sched::spawn_batch(entries)
}

pub fn spawn_closure(f: Box<dyn FnOnce()>) -> Result<JoinHandle, SpawnError> {
    crate::sched::spawn_closure(f)
}

pub fn spawn_pinned_closure(f: Box<dyn FnOnce()>) -> Result<JoinHandle, SpawnError> {
    crate::sched::spawn_pinned_closure(f)
}

pub fn yield_now() {
    crate::sched::yield_now();
}

/// Yield cooperatively, placing the current thread behind work that is already ready.
///
/// This is useful for poll-style waits that want to hand off to runnable peers
/// without making the yielding thread compete in the normal run queues before
/// those peers have had a chance to run. By default, deferred-ready threads
/// re-enter the normal run queue so queue delay accounting and stealing can see
/// them; `HYPERFLUX_LOCAL_HANDOFF_QUEUE=1` restores the private same-vCPU
/// handoff queue.
pub fn yield_to_ready() {
    crate::sched::yield_to_ready();
}

/// Blocks the thread until it is unparked. Returns at once if that has happened since its
/// last park.
pub fn park() {
    let _ = wait_for_unpark(None, None);
}

/// Like [`park`], but for at most `duration`.
pub fn park_timeout(duration: Duration) -> ParkTimeoutResult {
    ParkTimeoutResult {
        timed_out: wait_for_unpark(Some(duration), None) == WaitOutcome::TimedOut,
    }
}

/// Like [`park`], but ends early if `token` is cancelled.
pub fn park_cancelable(token: &CancellationToken) -> Result<(), Cancelled> {
    match wait_for_unpark(None, Some(token)) {
        WaitOutcome::Cancelled => Err(Cancelled),
        WaitOutcome::Ready | WaitOutcome::TimedOut => Ok(()),
    }
}

/// Like [`park_timeout`], but ends early if `token` is cancelled.
pub fn park_timeout_cancelable(
    duration: Duration,
    token: &CancellationToken,
) -> Result<ParkTimeoutResult, Cancelled> {
    match wait_for_unpark(Some(duration), Some(token)) {
        WaitOutcome::Cancelled => Err(Cancelled),
        WaitOutcome::Ready => Ok(ParkTimeoutResult { timed_out: false }),
        WaitOutcome::TimedOut => Ok(ParkTimeoutResult { timed_out: true }),
    }
}

/// Waits until the thread is unparked, `timeout` passes or `token` is cancelled.
///
/// The wake of an unpark is not enough to know: any other wait can have used it up, and
/// a wake that was meant for an earlier wait can end this one. So this looks at
/// `Thread::unparked` before it waits and after every wake.
fn wait_for_unpark(timeout: Option<Duration>, token: Option<&CancellationToken>) -> WaitOutcome {
    let current = crate::sched::current_thread_ptr();
    assert!(!current.is_null(), "a park requires a running guest thread");

    let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
    loop {
        if token.is_some_and(CancellationToken::is_cancelled) {
            return WaitOutcome::Cancelled;
        }
        if unsafe { (*current).unparked.swap(false, Ordering::AcqRel) } {
            // If the wake of this unpark is still there, it would only disturb the next
            // wait. The thread is in no list now, so no other wake is lost.
            unsafe { (*current).consume_park_permit() };
            return WaitOutcome::Ready;
        }
        let remaining = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        if remaining == Some(Duration::ZERO) {
            return WaitOutcome::TimedOut;
        }
        if wait_with_cancel(remaining, token) == WaitOutcome::Cancelled {
            return WaitOutcome::Cancelled;
        }
    }
}

pub fn current() -> CurrentThread {
    let thread = crate::sched::current_thread_ptr();
    assert!(
        !thread.is_null(),
        "current() requires a running guest thread"
    );
    CurrentThread {
        thread: unsafe { ThreadRef::new(thread) },
    }
}

pub fn available_parallelism() -> usize {
    num_configured_vcpus()
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ThreadBlockReason {
    Generic = 0,
    ExternalIo = 1,
}

impl ThreadBlockReason {
    pub(crate) const fn as_u8(self) -> u8 {
        self as u8
    }
}

impl From<u8> for ThreadBlockReason {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::ExternalIo,
            _ => Self::Generic,
        }
    }
}

#[repr(C)]
pub(crate) struct Thread {
    pub id: usize,
    pub context: ThreadContext,
    pub async_context: AsyncThreadContext,
    pub resume_kind: ThreadResumeKind,
    pub(crate) state: AtomicU8,
    pub(crate) handoff_busy: AtomicBool,
    /// Set from a poll-style yield until the thread next runs. A sibling
    /// does not take such a queued thread over: it has nothing to run.
    pub(crate) poll_waiting: AtomicBool,
    pub(crate) queued: AtomicBool,
    pub runnable_tsc: u64,
    pub stack_base: *mut u8,
    pub stack_size: usize,
    pub join_state: *mut JoinState,
    /// Set by every wake, and used up by whatever wait the thread is in or starts next.
    pub park_permit: AtomicBool,
    /// Set by `UnparkHandle::unpark`. Only the public park functions clear it.
    pub(crate) unparked: AtomicBool,
    pub park_timed_out: AtomicBool,
    pub wait_queue_waiting: AtomicBool,
    pub wait_queue_owner: AtomicUsize,
    pub cancel_waiting: AtomicBool,
    pub block_reason: AtomicU8,
    pub parked_deadline_tsc: AtomicUsize,
    pub task_class: AtomicU8,
    pub parallelism_hint: AtomicUsize,
    pub placement: AtomicU8,
    pub pinned_vcpu: AtomicUsize,
    pub next: *mut Thread,
    // Separate wait-queue linkage from run-queue linkage: a waker can make a
    // thread runnable while it is still in a wait list.
    pub(crate) wait_next: *mut Thread,
    /// Whether the thread is in a `WaitList`, through `wait_next`.
    pub(crate) wait_linked: AtomicBool,
    /// Counted by `ThreadRef`. The descriptor is freed when it reaches zero.
    pub(crate) refs: AtomicUsize,
    pub cancel_next: *mut Thread,
    // Links in the sleep list of vCPU `sleep_vcpu`, all guarded by that list's
    // lock. `sleep_vcpu` is `NOT_SLEEPING` exactly when the thread is in none.
    pub(crate) sleep_next: *mut Thread,
    pub(crate) sleep_prev: *mut Thread,
    pub(crate) sleep_vcpu: AtomicUsize,
    pub home_vcpu_hint: AtomicUsize,
    /// Where the thread's thread-local variables are, for the FS base register.
    #[cfg(feature = "std")]
    pub(crate) tls_base: usize,
    /// What the thread waits for while it is in a list of `futex`, whose lock
    /// guards this.
    #[cfg(feature = "std")]
    pub(crate) futex_address: usize,
}

pub(crate) const NOT_SLEEPING: usize = usize::MAX;

unsafe impl Send for Thread {}
unsafe impl Sync for Thread {}

impl Thread {
    pub(crate) fn state(&self) -> ThreadState {
        ThreadState::from(self.state.load(Ordering::Acquire))
    }

    pub(crate) fn set_state(&self, state: ThreadState) {
        self.state.store(state.as_u8(), Ordering::Release);
    }

    pub(crate) fn compare_exchange_state(
        &self,
        current: ThreadState,
        new: ThreadState,
    ) -> Result<ThreadState, ThreadState> {
        self.state
            .compare_exchange(
                current.as_u8(),
                new.as_u8(),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(ThreadState::from)
            .map_err(ThreadState::from)
    }

    pub(crate) fn consume_park_permit(&self) -> bool {
        self.park_permit.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn set_wait_queue_waiting(&self, waiting: bool) {
        self.wait_queue_waiting.store(waiting, Ordering::Release);
        if !waiting {
            self.wait_queue_owner.store(0, Ordering::Release);
        }
    }

    pub(crate) fn take_wait_queue_waiting(&self) -> bool {
        let waiting = self.wait_queue_waiting.swap(false, Ordering::AcqRel);
        if waiting {
            self.wait_queue_owner.store(0, Ordering::Release);
        }
        waiting
    }

    pub(crate) fn set_wait_queue_waiting_for(&self, owner: usize) {
        self.wait_queue_owner.store(owner, Ordering::Release);
        self.wait_queue_waiting.store(true, Ordering::Release);
    }

    pub(crate) fn take_wait_queue_waiting_for(&self, owner: usize) -> bool {
        if self
            .wait_queue_owner
            .compare_exchange(owner, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        self.wait_queue_waiting.store(false, Ordering::Release);
        true
    }

    pub(crate) fn set_cancel_waiting(&self, waiting: bool) {
        self.cancel_waiting.store(waiting, Ordering::Release);
    }

    pub(crate) fn take_cancel_waiting(&self) -> bool {
        self.cancel_waiting.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn block_reason(&self) -> ThreadBlockReason {
        ThreadBlockReason::from(self.block_reason.load(Ordering::Acquire))
    }

    pub(crate) fn set_block_reason(&self, reason: ThreadBlockReason) {
        self.block_reason.store(reason.as_u8(), Ordering::Release);
    }

    pub(crate) fn placement(&self) -> ThreadPlacement {
        ThreadPlacement::from(self.placement.load(Ordering::Acquire))
    }
}

/// A leaked thread that is not in any list, for unit tests.
#[cfg(test)]
pub(crate) fn test_thread() -> *mut Thread {
    Box::leak(Box::new(Thread {
        id: 1,
        context: ThreadContext::new(),
        async_context: AsyncThreadContext::new(),
        resume_kind: ThreadResumeKind::Cooperative,
        state: AtomicU8::new(ThreadState::Running.as_u8()),
        handoff_busy: AtomicBool::new(false),
        poll_waiting: AtomicBool::new(false),
        queued: AtomicBool::new(false),
        runnable_tsc: 0,
        stack_base: ptr::null_mut(),
        stack_size: 0,
        join_state: ptr::null_mut(),
        park_permit: AtomicBool::new(false),
        unparked: AtomicBool::new(false),
        park_timed_out: AtomicBool::new(false),
        wait_queue_waiting: AtomicBool::new(false),
        wait_queue_owner: AtomicUsize::new(0),
        cancel_waiting: AtomicBool::new(false),
        block_reason: AtomicU8::new(ThreadBlockReason::Generic.as_u8()),
        parked_deadline_tsc: AtomicUsize::new(0),
        task_class: AtomicU8::new(TaskClass::Default.as_u8()),
        parallelism_hint: AtomicUsize::new(0),
        placement: AtomicU8::new(ThreadPlacement::Movable.as_u8()),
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
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_queue_owner_prevents_cross_event_take() {
        let thread = unsafe { &*test_thread() };
        thread.set_wait_queue_waiting_for(0xabc);

        assert!(!thread.take_wait_queue_waiting_for(0xdef));
        assert!(thread.wait_queue_waiting.load(Ordering::Acquire));
        assert_eq!(thread.wait_queue_owner.load(Ordering::Acquire), 0xabc);

        assert!(thread.take_wait_queue_waiting_for(0xabc));
        assert!(!thread.wait_queue_waiting.load(Ordering::Acquire));
        assert_eq!(thread.wait_queue_owner.load(Ordering::Acquire), 0);
    }
}
