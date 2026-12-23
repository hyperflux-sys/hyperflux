use core::alloc::Layout;
use core::ptr;
use core::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};

use hyperflux_common::cache::CachePadded;
use hyperflux_common::tcache::TcacheOps;
use hyperflux_common::{MAX_SUPPORTED_VCPUS, PAGE_SIZE};

use crate::percpu::preempt_is_disabled;
use crate::sync::SpinLock;
use crate::tcache::{Tcache, TcacheLocal, TcacheShared};
use crate::thread::THREAD_STACK_SIZE;

const STACK_GUARD_SIZE: usize = PAGE_SIZE;
pub const STACK_MAG_SIZE: usize = 8;

#[repr(C)]
pub struct StackTcacheNode {
    _next: *mut u8,
    _next_magazine: *mut u8,
}

pub static STACK_TCACHE_SHARED: TcacheShared = TcacheShared::new();

#[repr(C)]
pub struct FreeStackPool {
    head: SpinLock<*mut u8>,
    count: AtomicUsize,
}

unsafe impl Send for FreeStackPool {}
unsafe impl Sync for FreeStackPool {}

impl FreeStackPool {
    pub const fn new() -> Self {
        Self {
            head: SpinLock::new(ptr::null_mut()),
            count: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn usable_area(stack_ptr: *mut u8) -> *mut u8 {
        unsafe { stack_ptr.add(STACK_GUARD_SIZE) }
    }

    pub fn push(&self, stack_ptr: *mut u8) {
        if stack_ptr.is_null() {
            return;
        }

        let mut head = self.head.lock();
        let usable = Self::usable_area(stack_ptr);
        unsafe {
            *(usable as *mut *mut u8) = *head;
        }
        *head = stack_ptr;
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn pop(&self) -> *mut u8 {
        let mut head = self.head.lock();
        let stack_ptr = *head;
        if stack_ptr.is_null() {
            return ptr::null_mut();
        }

        let usable = Self::usable_area(stack_ptr);
        let next = unsafe { *(usable as *const *mut u8) };
        *head = next;
        self.count.fetch_sub(1, Ordering::Relaxed);
        stack_ptr
    }

    pub fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        let mut allocated = 0;
        let limit = core::cmp::min(count, items.len());

        for slot in items.iter_mut().take(limit) {
            let stack_ptr = self.pop();
            if !stack_ptr.is_null() {
                *slot = Self::usable_area(stack_ptr);
                allocated += 1;
                continue;
            }

            let layout =
                unsafe { Layout::from_size_align_unchecked(THREAD_STACK_SIZE, STACK_GUARD_SIZE) };
            let stack_ptr = STACK_ALLOCATOR.alloc_stack(layout);
            if stack_ptr.is_null() {
                break;
            }

            *slot = Self::usable_area(stack_ptr);
            allocated += 1;
        }

        allocated
    }

    pub fn free_batch(&self, count: usize, items: &[*mut u8]) {
        // Link the batch first. The first write to a stack can miss the cache,
        // and the lock is shared by every vCPU.
        let mut first: *mut u8 = ptr::null_mut();
        let mut last: *mut u8 = ptr::null_mut();
        let mut linked = 0;
        for &usable_ptr in items.iter().take(core::cmp::min(count, items.len())) {
            if usable_ptr.is_null() {
                continue;
            }
            unsafe { *(usable_ptr as *mut *mut u8) = first };
            first = unsafe { usable_ptr.sub(STACK_GUARD_SIZE) };
            if last.is_null() {
                last = usable_ptr;
            }
            linked += 1;
        }
        if linked == 0 {
            return;
        }

        let mut head = self.head.lock();
        unsafe { *(last as *mut *mut u8) = *head };
        *head = first;
        self.count.fetch_add(linked, Ordering::Relaxed);
    }
}

impl TcacheOps for FreeStackPool {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        FreeStackPool::alloc_batch(self, count, items)
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        FreeStackPool::free_batch(self, count, items);
    }
}

pub struct StackAllocator {
    #[cfg(feature = "stack-diag")]
    start: AtomicUsize,
    next: AtomicUsize,
    end: AtomicUsize,
}

impl StackAllocator {
    pub const fn new() -> Self {
        Self {
            #[cfg(feature = "stack-diag")]
            start: AtomicUsize::new(0),
            next: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
        }
    }

    pub fn init(&self, start: usize, end: usize) {
        #[cfg(feature = "stack-diag")]
        self.start.store(start, Ordering::Release);
        self.next.store(start, Ordering::Release);
        self.end.store(end, Ordering::Release);
    }

    #[cfg(feature = "stack-diag")]
    pub fn start(&self) -> usize {
        self.start.load(Ordering::Acquire)
    }

    #[cfg(feature = "stack-diag")]
    pub fn cursor(&self) -> usize {
        self.next.load(Ordering::Acquire)
    }

    #[cfg(feature = "stack-diag")]
    pub fn end(&self) -> usize {
        self.end.load(Ordering::Acquire)
    }

    pub fn alloc_stack(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();
        let align = layout.align();
        let upper_bound = self.end.load(Ordering::Acquire);

        if upper_bound == 0 {
            return core::ptr::null_mut();
        }

        loop {
            let current = self.next.load(Ordering::Acquire);
            // Align UP from current
            let aligned = (current + align - 1) & !(align - 1);
            let next_ptr = match aligned.checked_add(size) {
                Some(n) => n,
                None => return core::ptr::null_mut(),
            };

            if next_ptr > upper_bound {
                return core::ptr::null_mut();
            }

            if self
                .next
                .compare_exchange(current, next_ptr, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return aligned as *mut u8;
            }
        }
    }
}

impl Default for StackAllocator {
    fn default() -> Self {
        Self::new()
    }
}

pub static STACK_ALLOCATOR: StackAllocator = StackAllocator::new();
pub static FREE_STACK_POOL: FreeStackPool = FreeStackPool::new();

pub fn make_stack_tcache() -> Tcache<'static, StackTcacheNode, FreeStackPool, STACK_MAG_SIZE> {
    Tcache::new(&FREE_STACK_POOL, &STACK_TCACHE_SHARED)
}

/// Magazines of free stacks that a vCPU has put where the others can take them.
/// Each vCPU writes its own slots, so vCPUs that park together do not wait for
/// each other, as they would for the lock of the depot or the free list.
struct SharedStacks([AtomicPtr<u8>; 2]);

static SHARED_STACKS: [CachePadded<SharedStacks>; MAX_SUPPORTED_VCPUS] =
    [const { CachePadded::new(SharedStacks([const { AtomicPtr::new(ptr::null_mut()) }; 2])) };
        MAX_SUPPORTED_VCPUS];

/// Lets every vCPU take the stacks that this one has cached.
pub fn share_cached_stacks(vcpu_id: usize, local: &mut TcacheLocal<StackTcacheNode>) {
    debug_assert!(preempt_is_disabled());
    if local.is_empty() {
        return;
    }
    let cache = make_stack_tcache();
    for (slot, mag) in SHARED_STACKS[vcpu_id]
        .0
        .iter()
        .zip(cache.take_magazines(local))
    {
        if mag.is_null() {
            continue;
        }
        let unused = slot.swap(mag, Ordering::AcqRel);
        if !unused.is_null() {
            unsafe { cache.release(local, unused) };
        }
    }
}

/// Moves one magazine that `vcpu_id` shared into an empty local cache.
fn take_shared_stacks(vcpu_id: usize, local: &mut TcacheLocal<StackTcacheNode>) -> bool {
    for slot in &SHARED_STACKS[vcpu_id].0 {
        // Reading first keeps a scan of empty slots from writing to them.
        if slot.load(Ordering::Relaxed).is_null() {
            continue;
        }
        let mag = slot.swap(ptr::null_mut(), Ordering::AcqRel);
        if !mag.is_null() {
            unsafe { make_stack_tcache().install(local, mag) };
            return true;
        }
    }
    false
}

/// Takes a stack from this vCPU's cache, the stacks it shared, the common pool,
/// or the stacks another vCPU shared, in this order. Returns null if all of
/// them are empty. Running vCPUs may still have some in their caches.
pub fn alloc_stack(
    vcpu_id: usize,
    local: &mut TcacheLocal<StackTcacheNode>,
) -> *mut StackTcacheNode {
    debug_assert!(preempt_is_disabled());
    let cache = make_stack_tcache();
    if local.is_empty() {
        take_shared_stacks(vcpu_id, local);
    }
    let stack = cache.alloc(local);
    if !stack.is_null() {
        return stack;
    }
    if (0..MAX_SUPPORTED_VCPUS).any(|other| take_shared_stacks(other, local)) {
        return cache.alloc(local);
    }
    ptr::null_mut()
}

#[allow(dead_code)]
pub fn stack_free(stack_ptr: *mut u8) {
    FREE_STACK_POOL.push(stack_ptr);
}
