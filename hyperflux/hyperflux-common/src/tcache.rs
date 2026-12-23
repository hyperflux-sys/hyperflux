use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::{align_of, size_of};
use core::ops::{Deref, DerefMut};
use core::ptr;
use core::sync::atomic::{AtomicBool, Ordering};

use crate::cache::CachePadded;

pub const DEFAULT_MAGAZINE_SIZE: usize = 8;
/// How many magazines a depot keeps unless it is made with another limit.
pub const DEFAULT_DEPOT_MAGAZINES: usize = 64;

pub trait TcacheOps {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize;
    fn free_batch(&self, count: usize, items: &[*mut u8]);
}

#[repr(C)]
pub struct TcacheLocal<T> {
    loaded: *mut u8,
    previous: *mut u8,
    rounds: usize,
    capacity: usize,
    _marker: PhantomData<fn() -> T>,
}

impl<T> TcacheLocal<T> {
    pub const fn new() -> Self {
        Self::with_capacity(DEFAULT_MAGAZINE_SIZE)
    }

    pub const fn with_capacity(capacity: usize) -> Self {
        Self {
            loaded: ptr::null_mut(),
            previous: ptr::null_mut(),
            rounds: 0,
            capacity,
            _marker: PhantomData,
        }
    }

    pub fn reset(&mut self, capacity: usize) {
        *self = Self::with_capacity(capacity);
    }

    pub const fn rounds(&self) -> usize {
        self.rounds
    }

    pub fn has_loaded(&self) -> bool {
        !self.loaded.is_null()
    }

    pub fn has_previous(&self) -> bool {
        !self.previous.is_null()
    }

    pub fn is_empty(&self) -> bool {
        self.rounds == 0 && self.previous.is_null()
    }

    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(feature = "diagnostics")]
    pub const fn loaded_head(&self) -> *mut u8 {
        self.loaded
    }

    #[cfg(feature = "diagnostics")]
    pub const fn previous_head(&self) -> *mut u8 {
        self.previous
    }
}

impl<T> Default for TcacheLocal<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Full magazines, linked through the second word of each one's first item.
/// The first word links the items within a magazine.
struct TcacheDepot {
    head: *mut u8,
    len: usize,
    limit: usize,
}

unsafe impl Send for TcacheDepot {}

impl TcacheDepot {
    const fn new(limit: usize) -> Self {
        Self {
            head: ptr::null_mut(),
            len: 0,
            limit,
        }
    }

    fn push(&mut self, mag: *mut u8) -> bool {
        if self.len >= self.limit {
            return false;
        }
        unsafe { ptr::write(mag.cast::<*mut u8>().add(1), self.head) };
        self.head = mag;
        self.len += 1;
        true
    }

    fn pop(&mut self) -> *mut u8 {
        let mag = self.head;
        if !mag.is_null() {
            self.head = unsafe { ptr::read(mag.cast::<*mut u8>().add(1)) };
            self.len -= 1;
        }
        mag
    }
}

/// Every vCPU takes the depot lock when its magazines run empty or full, so
/// the depot has its own cache lines.
#[repr(C)]
pub struct TcacheShared {
    depot: CachePadded<SpinLock<TcacheDepot>>,
}

impl TcacheShared {
    pub const fn new() -> Self {
        Self::with_limit(DEFAULT_DEPOT_MAGAZINES)
    }

    /// A depot that keeps at most `limit` magazines. The rest go back to the
    /// backend, one batch at a time.
    pub const fn with_limit(limit: usize) -> Self {
        Self {
            depot: CachePadded::new(SpinLock::new(TcacheDepot::new(limit))),
        }
    }

    fn pop_mag(&self) -> *mut u8 {
        self.depot.lock().pop()
    }

    fn push_mag(&self, mag: *mut u8) -> bool {
        self.depot.lock().push(mag)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.depot.lock().len
    }

    #[cfg(feature = "diagnostics")]
    pub fn snapshot_heads(&self, heads: &mut [*mut u8]) -> usize {
        let depot = self.depot.lock();
        let mut mag = depot.head;
        let mut count = 0;
        while !mag.is_null() && count < heads.len() {
            heads[count] = mag;
            count += 1;
            mag = unsafe { ptr::read(mag.cast::<*mut u8>().add(1)) };
        }
        count
    }
}

impl Default for TcacheShared {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Tcache<'a, T, O, const MAG_SIZE: usize = DEFAULT_MAGAZINE_SIZE>
where
    O: TcacheOps,
{
    ops: &'a O,
    shared: &'a TcacheShared,
    _marker: PhantomData<fn() -> T>,
}

impl<'a, T, O, const MAG_SIZE: usize> Tcache<'a, T, O, MAG_SIZE>
where
    O: TcacheOps,
{
    pub fn new(ops: &'a O, shared: &'a TcacheShared) -> Self {
        assert!(MAG_SIZE > 0, "magazine size must be non-zero");
        assert!(
            size_of::<T>() >= 2 * size_of::<usize>(),
            "items must have room for the item and magazine links"
        );
        assert!(
            align_of::<T>() >= align_of::<usize>(),
            "items must be pointer-aligned"
        );

        Self {
            ops,
            shared,
            _marker: PhantomData,
        }
    }

    pub fn init_local(&self, local: &mut TcacheLocal<T>) {
        self.init_local_with_capacity(local, MAG_SIZE);
    }

    /// Uses magazines of `capacity` items, at most `MAG_SIZE`. Every local
    /// cache of one depot has to use the same capacity.
    pub fn init_local_with_capacity(&self, local: &mut TcacheLocal<T>, capacity: usize) {
        assert!(
            capacity > 0 && capacity <= MAG_SIZE,
            "magazine capacity out of range"
        );
        local.reset(capacity);
    }

    #[inline]
    pub fn alloc(&self, local: &mut TcacheLocal<T>) -> *mut T {
        if local.rounds == 0 {
            return self.alloc_slow(local);
        }

        local.rounds -= 1;
        let item = local.loaded;
        local.loaded = unsafe { next_of(item) };
        item.cast::<T>()
    }

    #[inline]
    pub fn free(&self, local: &mut TcacheLocal<T>, item: *mut T) {
        let item = item.cast::<u8>();
        if item.is_null() {
            return;
        }

        if local.rounds >= local.capacity {
            self.free_slow(local, item);
            return;
        }

        local.rounds += 1;
        unsafe { set_next(item, local.loaded) };
        local.loaded = item;
    }

    /// Empties the local cache and returns its magazines, which may be null.
    /// Pass each one to `install` or `release` later, on any vCPU.
    pub fn take_magazines(&self, local: &mut TcacheLocal<T>) -> [*mut u8; 2] {
        local.rounds = 0;
        [
            core::mem::replace(&mut local.previous, ptr::null_mut()),
            core::mem::replace(&mut local.loaded, ptr::null_mut()),
        ]
    }

    /// Makes `mag` the content of an empty local cache.
    ///
    /// # Safety
    /// `mag` came from `take_magazines` of a cache with the same depot, and
    /// nothing else uses it.
    pub unsafe fn install(&self, local: &mut TcacheLocal<T>, mag: *mut u8) {
        debug_assert!(local.is_empty());
        local.rounds = unsafe { mag_len(mag) };
        local.loaded = mag;
        debug_assert!(local.rounds <= local.capacity);
    }

    /// Gives a magazine to the depot if it is full and to the backend if not.
    ///
    /// # Safety
    /// As for `install`.
    pub unsafe fn release(&self, local: &TcacheLocal<T>, mag: *mut u8) {
        if unsafe { mag_len(mag) } == local.capacity {
            self.release_full_mag(mag);
        } else {
            self.free_mag(mag);
        }
    }

    fn release_full_mag(&self, mag: *mut u8) {
        if !self.shared.push_mag(mag) {
            self.free_mag(mag);
        }
    }

    fn alloc_slow(&self, local: &mut TcacheLocal<T>) -> *mut T {
        debug_assert_eq!(local.rounds, 0);
        debug_assert!(local.loaded.is_null());

        if !local.previous.is_null() {
            local.loaded = local.previous;
            local.previous = ptr::null_mut();
            return self.take_loaded_item(local, local.capacity);
        }

        let shared_mag = self.shared.pop_mag();
        if !shared_mag.is_null() {
            local.loaded = shared_mag;
            return self.take_loaded_item(local, local.capacity);
        }

        let mut items = [ptr::null_mut(); MAG_SIZE];
        let nr = self
            .ops
            .alloc_batch(local.capacity, &mut items[..local.capacity]);
        if nr == 0 {
            return ptr::null_mut();
        }

        debug_assert!(nr <= local.capacity);
        local.loaded = link_items(&items[..nr]);
        self.take_loaded_item(local, nr)
    }

    fn free_slow(&self, local: &mut TcacheLocal<T>, item: *mut u8) {
        debug_assert_eq!(local.rounds, local.capacity);
        debug_assert!(!local.loaded.is_null());

        if local.previous.is_null() {
            local.previous = local.loaded;
        } else {
            self.release_full_mag(local.previous);
            local.previous = local.loaded;
        }

        local.rounds = 1;
        local.loaded = item;
        unsafe { set_next(item, ptr::null_mut()) };
    }

    fn take_loaded_item(&self, local: &mut TcacheLocal<T>, nr: usize) -> *mut T {
        debug_assert!(nr > 0);
        local.rounds = nr - 1;
        let item = local.loaded;
        local.loaded = unsafe { next_of(item) };
        item.cast::<T>()
    }

    fn free_mag(&self, mut head: *mut u8) {
        let mut items = [ptr::null_mut(); MAG_SIZE];
        let mut count = 0;

        while !head.is_null() && count < MAG_SIZE {
            items[count] = head;
            count += 1;
            head = unsafe { next_of(head) };
        }

        debug_assert!(head.is_null(), "magazine exceeded configured size");
        self.ops.free_batch(count, &items[..count]);
    }
}

#[inline]
fn link_items(items: &[*mut u8]) -> *mut u8 {
    if items.is_empty() {
        return ptr::null_mut();
    }

    for pair in items.windows(2) {
        unsafe { set_next(pair[0], pair[1]) };
    }
    unsafe { set_next(*items.last().unwrap(), ptr::null_mut()) };
    items[0]
}

unsafe fn mag_len(mut mag: *mut u8) -> usize {
    let mut len = 0;
    while !mag.is_null() {
        len += 1;
        mag = unsafe { next_of(mag) };
    }
    len
}

#[inline]
unsafe fn next_of(item: *mut u8) -> *mut u8 {
    unsafe { ptr::read(item.cast::<*mut u8>()) }
}

#[inline]
unsafe fn set_next(item: *mut u8, next: *mut u8) {
    unsafe { ptr::write(item.cast::<*mut u8>(), next) };
}

#[repr(C)]
struct SpinLock<T> {
    locked: AtomicBool,
    value: UnsafeCell<T>,
}

unsafe impl<T: Send> Send for SpinLock<T> {}
unsafe impl<T: Send> Sync for SpinLock<T> {}

impl<T> SpinLock<T> {
    const fn new(value: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            value: UnsafeCell::new(value),
        }
    }

    fn lock(&self) -> SpinLockGuard<'_, T> {
        loop {
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return SpinLockGuard { lock: self };
            }

            while self.locked.load(Ordering::Relaxed) {
                core::hint::spin_loop();
            }
        }
    }
}

struct SpinLockGuard<'a, T> {
    lock: &'a SpinLock<T>,
}

impl<T> Deref for SpinLockGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> DerefMut for SpinLockGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T> Drop for SpinLockGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.locked.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::vec::Vec;

    #[repr(C)]
    struct TestItem {
        next: usize,
        next_magazine: usize,
        id: usize,
    }

    #[allow(clippy::vec_box)]
    struct BackendState {
        owned: Vec<Box<TestItem>>,
        available: Vec<*mut u8>,
        alloc_calls: usize,
        free_calls: usize,
        freed_batches: Vec<Vec<*mut u8>>,
    }

    struct TestBackend {
        state: RefCell<BackendState>,
    }

    impl TestBackend {
        fn new(item_count: usize) -> Self {
            let mut owned = Vec::with_capacity(item_count);
            let mut available = Vec::with_capacity(item_count);
            for id in 0..item_count {
                let mut item = Box::new(TestItem {
                    next: 0,
                    next_magazine: 0,
                    id,
                });
                available.push((&mut *item as *mut TestItem).cast::<u8>());
                owned.push(item);
            }

            Self {
                state: RefCell::new(BackendState {
                    owned,
                    available,
                    alloc_calls: 0,
                    free_calls: 0,
                    freed_batches: Vec::new(),
                }),
            }
        }

        fn alloc_calls(&self) -> usize {
            self.state.borrow().alloc_calls
        }

        fn free_calls(&self) -> usize {
            self.state.borrow().free_calls
        }

        fn freed_batches(&self) -> Vec<Vec<usize>> {
            self.state
                .borrow()
                .freed_batches
                .iter()
                .map(|batch| batch.iter().map(|ptr| *ptr as usize).collect())
                .collect()
        }
    }

    impl TcacheOps for TestBackend {
        fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
            let mut state = self.state.borrow_mut();
            state.alloc_calls += 1;

            let mut nr = 0;
            while nr < count && nr < items.len() {
                let Some(item) = state.available.pop() else {
                    break;
                };
                items[nr] = item;
                nr += 1;
            }

            nr
        }

        fn free_batch(&self, count: usize, items: &[*mut u8]) {
            let mut state = self.state.borrow_mut();
            state.free_calls += 1;
            state.freed_batches.push(items[..count].to_vec());
            state.available.extend(items[..count].iter().copied());
        }
    }

    fn ptr_ids(items: &[*mut TestItem]) -> Vec<usize> {
        items.iter().map(|ptr| *ptr as usize).collect()
    }

    #[test]
    fn alloc_returns_items_until_backend_is_empty() {
        let backend = TestBackend::new(4);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        let items = [
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
        ];

        assert!(items.iter().all(|ptr| !ptr.is_null()));
        assert!(cache.alloc(&mut local).is_null());
        assert_eq!(backend.alloc_calls(), 3);
    }

    #[test]
    fn depot_keeps_whole_magazines_up_to_its_limit() {
        let backend = TestBackend::new(12);
        let shared = TcacheShared::with_limit(2);
        let mut items = [ptr::null_mut(); 12];
        assert_eq!(backend.alloc_batch(12, &mut items), 12);

        let mags = [0, 4, 8].map(|start| link_items(&items[start..start + 4]));
        assert!(shared.push_mag(mags[0]));
        assert!(shared.push_mag(mags[1]));
        assert!(!shared.push_mag(mags[2]), "the depot is full");
        assert_eq!(shared.len(), 2);

        for (mag, start) in [(mags[1], 4), (mags[0], 0)] {
            assert_eq!(shared.pop_mag(), mag);
            let mut item = mag;
            for expected in &items[start..start + 4] {
                assert_eq!(item, *expected);
                item = unsafe { next_of(item) };
            }
            assert!(item.is_null());
        }
        assert!(shared.pop_mag().is_null());
        assert_eq!(shared.len(), 0);
    }

    #[test]
    fn free_then_alloc_returns_same_items_in_lifo_order() {
        let backend = TestBackend::new(4);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 4>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        let allocated = [
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
        ];

        for item in allocated {
            cache.free(&mut local, item);
        }

        let reallocated = [
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
        ];

        assert_eq!(
            ptr_ids(&reallocated),
            ptr_ids(&allocated.into_iter().rev().collect::<Vec<_>>())
        );
    }

    #[test]
    fn alloc_slow_path_swaps_previous_magazine_before_touching_backend() {
        let backend = TestBackend::new(4);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        let a = cache.alloc(&mut local);
        let b = cache.alloc(&mut local);
        let c = cache.alloc(&mut local);
        let d = cache.alloc(&mut local);
        assert_eq!(backend.alloc_calls(), 2);

        cache.free(&mut local, a);
        cache.free(&mut local, b);
        cache.free(&mut local, c);
        cache.free(&mut local, d);

        assert_eq!(cache.alloc(&mut local), d);
        assert_eq!(cache.alloc(&mut local), c);
        assert_eq!(backend.alloc_calls(), 2);
        assert_eq!(cache.alloc(&mut local), b);
        assert_eq!(backend.alloc_calls(), 2);
        assert_eq!(cache.alloc(&mut local), a);
    }

    #[test]
    fn free_overflow_moves_magazine_through_shared_depot() {
        let backend = TestBackend::new(6);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut producer = TcacheLocal::default();
        let mut consumer = TcacheLocal::default();
        cache.init_local(&mut producer);
        cache.init_local(&mut consumer);

        let a = cache.alloc(&mut producer);
        let b = cache.alloc(&mut producer);
        let c = cache.alloc(&mut producer);
        let d = cache.alloc(&mut producer);
        let e = cache.alloc(&mut producer);

        cache.free(&mut producer, a);
        cache.free(&mut producer, b);
        cache.free(&mut producer, c);
        cache.free(&mut producer, d);
        cache.free(&mut producer, e);

        assert_eq!(shared.len(), 1);
        let calls_before = backend.alloc_calls();
        let from_depot = cache.alloc(&mut consumer);
        assert!(!from_depot.is_null());
        assert_eq!(shared.len(), 0);
        assert_eq!(backend.alloc_calls(), calls_before);
    }

    #[test]
    fn depot_overflow_returns_magazine_to_backend() {
        let backend = TestBackend::new(8);
        let shared = TcacheShared::with_limit(1);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        let items = [
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
            cache.alloc(&mut local),
        ];

        for item in items {
            cache.free(&mut local, item);
        }

        assert_eq!(shared.len(), 1);
        assert_eq!(backend.free_calls(), 1);
        assert_eq!(backend.freed_batches()[0].len(), 2);
    }

    /// Every item one cache held is usable by another, whether its magazines
    /// are installed there or released.
    #[test]
    fn taken_magazines_keep_every_item() {
        for held in 1..=6 {
            for install in [false, true] {
                let backend = TestBackend::new(6);
                let shared = TcacheShared::with_limit(1);
                let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
                let mut idle = TcacheLocal::default();
                let mut busy = TcacheLocal::default();
                cache.init_local(&mut idle);
                cache.init_local(&mut busy);

                let items: Vec<_> = (0..held).map(|_| cache.alloc(&mut idle)).collect();
                for item in items {
                    cache.free(&mut idle, item);
                }
                let mags = cache.take_magazines(&mut idle);
                assert!(idle.is_empty() && !idle.has_loaded());

                let mut taken = Vec::new();
                for mag in mags.into_iter().filter(|mag| !mag.is_null()) {
                    if install {
                        unsafe { cache.install(&mut busy, mag) };
                        while !busy.is_empty() {
                            taken.push(cache.alloc(&mut busy) as usize);
                        }
                    } else {
                        unsafe { cache.release(&busy, mag) };
                    }
                }
                while taken.len() < 6 {
                    let item = cache.alloc(&mut busy);
                    assert!(!item.is_null(), "held {held}, install {install}");
                    taken.push(item as usize);
                }
                assert!(cache.alloc(&mut busy).is_null());
                taken.sort_unstable();
                taken.dedup();
                assert_eq!(taken.len(), 6);
            }
        }
    }

    #[test]
    fn oom_returns_null_when_backend_cannot_supply_items() {
        let backend = TestBackend::new(0);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        assert!(cache.alloc(&mut local).is_null());
        assert_eq!(backend.alloc_calls(), 1);
    }

    #[test]
    fn backend_partial_fill_is_still_consumed() {
        let backend = TestBackend::new(1);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();
        cache.init_local(&mut local);

        let first = cache.alloc(&mut local);
        assert!(!first.is_null());
        assert!(cache.alloc(&mut local).is_null());
    }

    #[test]
    fn backend_owns_test_items() {
        let backend = TestBackend::new(1);
        assert_eq!(backend.state.borrow().owned.len(), 1);
    }

    #[test]
    fn test_local_accessors_report_state() {
        let backend = TestBackend::new(6);
        let shared = TcacheShared::with_limit(4);
        let cache = Tcache::<TestItem, _, 2>::new(&backend, &shared);
        let mut local = TcacheLocal::default();

        assert!(!local.has_loaded());
        assert!(!local.has_previous());

        cache.init_local(&mut local);
        assert!(!local.has_loaded());
        assert!(!local.has_previous());

        let a = cache.alloc(&mut local);
        assert!(!a.is_null());
        assert!(local.has_loaded());
        assert!(!local.has_previous());

        let b = cache.alloc(&mut local);
        let c = cache.alloc(&mut local);
        let d = cache.alloc(&mut local);
        assert!(!b.is_null());
        assert!(!c.is_null());
        assert!(!d.is_null());

        cache.free(&mut local, a);
        assert!(local.has_loaded());
        assert!(!local.has_previous());

        cache.free(&mut local, b);
        assert!(local.has_loaded());
        assert!(!local.has_previous());

        cache.free(&mut local, c);
        assert!(local.has_loaded());
        assert!(local.has_previous());

        cache.free(&mut local, d);
        assert!(local.has_loaded());
        assert!(local.has_previous());
    }
}
