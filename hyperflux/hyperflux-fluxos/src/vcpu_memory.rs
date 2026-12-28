//! The memory a vCPU needs to run: its scheduler stacks and its `PerVcpu` block.
//!
//! A vCPU can start at any time, also when the application has used up all
//! stacks and the whole heap, and it cannot do anything without this memory.
//! So boot sets it aside for every configured vCPU.

use core::fmt;
use core::mem::size_of;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_common::PAGE_SIZE;

use crate::page_pool::PAGE_ALLOCATOR;
use crate::percpu::PerVcpu;
use crate::sched::{PREEMPT_STACK_SIZE, RUNTIME_STACK_SIZE};
use crate::stack_pool::STACK_ALLOCATOR;
use crate::thread::THREAD_STACK_SIZE;

const STACKS_SIZE: usize = RUNTIME_STACK_SIZE + PREEMPT_STACK_SIZE;
const PERCPU_PAGES: usize = size_of::<PerVcpu>().div_ceil(PAGE_SIZE);

static STACKS: Slots = Slots::new(STACKS_SIZE);
static PERCPU: Slots = Slots::new(PERCPU_PAGES * PAGE_SIZE);

/// One slot for each configured vCPU, next to each other.
struct Slots {
    slot_size: usize,
    base: AtomicUsize,
    count: AtomicUsize,
}

impl Slots {
    const fn new(slot_size: usize) -> Self {
        Self {
            slot_size,
            base: AtomicUsize::new(0),
            count: AtomicUsize::new(0),
        }
    }

    fn init(&self, base: usize, count: usize) {
        self.base.store(base, Ordering::Release);
        self.count.store(count, Ordering::Release);
    }

    fn get(&self, vcpu_id: usize) -> *mut u8 {
        let count = self.count.load(Ordering::Acquire);
        assert!(vcpu_id < count, "no memory set aside for vCPU {vcpu_id}");
        (self.base.load(Ordering::Acquire) + vcpu_id * self.slot_size) as *mut u8
    }
}

/// The VM has too little memory for its number of vCPUs.
#[derive(Debug, PartialEq, Eq)]
pub struct NotEnoughMemory {
    num_vcpus: usize,
    region: &'static str,
    needed: usize,
    available: usize,
}

impl fmt::Display for NotEnoughMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "a VM with {} vCPUs needs at least {} KB for {}, but this one has {} KB. \
             Give the VM more memory or fewer vCPUs",
            self.num_vcpus,
            self.needed / 1024,
            self.region,
            self.available / 1024
        )
    }
}

/// Sets aside the memory of `num_vcpus` vCPUs, and gives the rest of
/// `[stack_start, heap_start)` to thread stacks and of `[heap_start, heap_end)`
/// to the heap. Boot calls this once, before anything allocates.
pub fn init_memory(
    num_vcpus: usize,
    stack_start: usize,
    heap_start: usize,
    heap_end: usize,
) -> Result<(), NotEnoughMemory> {
    let check = |region, needed, available| {
        if needed > available {
            return Err(NotEnoughMemory {
                num_vcpus,
                region,
                needed,
                available,
            });
        }
        Ok(())
    };
    let stacks = num_vcpus * STACKS_SIZE;
    // The main thread needs a stack too.
    check(
        "stacks",
        stacks + THREAD_STACK_SIZE,
        heap_start.saturating_sub(stack_start),
    )?;
    let percpu_pages = num_vcpus * PERCPU_PAGES;
    check(
        "the heap",
        percpu_pages * PAGE_SIZE,
        heap_end.saturating_sub(heap_start),
    )?;

    STACKS.init(stack_start, num_vcpus);
    STACK_ALLOCATOR.init(stack_start + stacks, heap_start);

    PAGE_ALLOCATOR.init(heap_start, heap_end);
    let percpu = PAGE_ALLOCATOR.alloc_pages(percpu_pages);
    assert!(!percpu.is_null(), "the empty heap has room for this");
    PERCPU.init(percpu as usize, num_vcpus);
    Ok(())
}

/// Returns the runtime stack of a vCPU, with its preempt stack right above.
pub(crate) fn scheduler_stacks(vcpu_id: usize) -> *mut u8 {
    STACKS.get(vcpu_id)
}

pub(crate) fn percpu(vcpu_id: usize) -> *mut PerVcpu {
    PERCPU.get(vcpu_id).cast()
}
