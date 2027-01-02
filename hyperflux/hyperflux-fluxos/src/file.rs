//! Open files.
//!
//! A call to the host takes longer than what the host does for a small file. So a call brings
//! more than the program has asked for: opening a small file brings all of it, and reading a
//! small piece brings what comes next too. A program that goes on there needs no call.
//!
//! Others can change the file meanwhile. So FluxOS uses what a call has brought only until
//! [`VALID`] after the end of that call.

use alloc::boxed::Box;
use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::ops::{Deref, DerefMut, Range};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_common::attached_dir::{
    AttachedDirError, AttachedDirResponse, MAX_CLOSES_PER_CALL, NO_HANDLE, OP_CLOSE, OP_FSTAT,
    OP_OPEN, OP_READ,
};
use hyperflux_common::cache::CachePadded;
use hyperflux_common::layout::PAGE_SIZE;

use crate::attached_dir::Call;
use crate::page_pool::PAGE_ALLOCATOR;
use crate::percpu::{PerVcpu, current_percpu_ptr_checked, preempt_disable, preempt_enable};
use crate::time::Instant;

type Result<T> = core::result::Result<T, AttachedDirError>;

/// A file up to this size comes as a whole, and a larger one that the program reads in small
/// pieces comes in pieces of this size.
const PIECE_SIZE: usize = 64 * 1024;

/// How long after a call FluxOS uses what it has brought, before it asks the host again. This
/// does not count the time of the call, because then nothing would be left of it if the disk is
/// slow. A call every
/// millisecond costs a program about a hundredth of its time.
const VALID: Duration = Duration::from_millis(1);

pub(crate) struct File {
    handle: u32,
    size_at_open: u64,
    known: UnsafeCell<Known>,
    /// Whether a thread uses `known`. Others ask the host instead of waiting for it.
    known_in_use: AtomicBool,
}

// SAFETY: only one thread at a time has access to `known`.
unsafe impl Send for File {}
unsafe impl Sync for File {}

/// What the host has told beyond what the program wanted.
struct Known {
    until: Option<Instant>,
    /// What `open` has returned.
    metadata: Option<AttachedDirResponse>,
    /// Where a program is that goes on reading.
    next: u64,
    /// What the file has there.
    ahead: Option<Ahead>,
    /// Whether the file ends after `ahead`.
    at_end: bool,
}

struct Ahead {
    buffer: Buffer,
    /// The part of `buffer` that the program has not read. It is not empty.
    unread: Range<usize>,
}

impl File {
    /// For the meaning of both arguments see `hyperflux_common::attached_dir`.
    pub(crate) fn open(dir_handle: u8, path: &[u8]) -> Result<Self> {
        let mut buffer = Buffer::take();
        let mut call = Call::new(OP_OPEN).path(dir_handle, path)?;
        if let Some(buffer) = &mut buffer {
            call = call.buffer(buffer);
        }
        let response = call.make()?;
        let mut known = Known::nothing();
        known.learn(0, &response, buffer);
        known.metadata = Some(response.clone());
        Ok(Self {
            handle: response.handle,
            size_at_open: response.file_size,
            known: UnsafeCell::new(known),
            known_in_use: AtomicBool::new(false),
        })
    }

    pub(crate) fn size_at_open(&self) -> u64 {
        self.size_at_open
    }

    /// The response to `OP_FSTAT`.
    #[cfg_attr(not(feature = "std"), expect(dead_code))]
    pub(crate) fn metadata(&self) -> Result<AttachedDirResponse> {
        if let Some(known) = self.known()
            && known.is_valid()
            && let Some(metadata) = &known.metadata
        {
            return Ok(metadata.clone());
        }
        Call::new(OP_FSTAT).file(self.handle).make()
    }

    /// Returns how many bytes it has read. That can be less than there are, but it is 0 only
    /// at the end of the file.
    pub(crate) fn read_at(&self, buffer: &mut [MaybeUninit<u8>], offset: u64) -> Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let mut of_file = self.known();
        let mut nothing = Known::nothing();
        let known = of_file.as_deref_mut().unwrap_or(&mut nothing);
        if known.is_valid()
            && let Some(len) = known.read(buffer, offset)
        {
            return Ok(len);
        }

        let call = Call::new(OP_READ).file(self.handle).offset(offset);
        let goes_on = offset == known.next;
        known.forget();
        // A program that reads large pieces gets them where it wants them.
        let more = goes_on && buffer.len() <= PIECE_SIZE / 2;
        let on_heap = is_on_heap(buffer);
        if (more || !on_heap)
            && let Some(mut piece) = Buffer::take()
        {
            let len = if more { PIECE_SIZE } else { buffer.len() };
            let response = call.buffer(&mut piece[..len.min(PIECE_SIZE)]).make()?;
            known.learn(offset, &response, Some(piece));
            return Ok(known.read(buffer, offset).unwrap_or(0));
        }
        let response = if on_heap {
            call.buffer(buffer).make()?
        } else {
            // The host writes only to the heap.
            let mut copy = Box::new_uninit_slice(buffer.len().min(PAGE_SIZE));
            let response = call.buffer(&mut copy).make()?;
            let len = response.len as usize;
            buffer[..len].copy_from_slice(&copy[..len]);
            response
        };
        known.learn(offset + u64::from(response.len), &response, None);
        Ok(response.len as usize)
    }

    fn known(&self) -> Option<KnownGuard<'_>> {
        let free = !self.known_in_use.swap(true, Ordering::Acquire);
        // A guard that exists also gives the access back.
        free.then(|| KnownGuard(self))
    }
}

impl Drop for File {
    fn drop(&mut self) {
        // While the host has a file open, its content takes space on the disk, even if somebody
        // deletes it.
        if self.size_at_open <= PIECE_SIZE as u64 {
            close_with_next_call(self.handle);
        } else {
            close(self.handle);
        }
    }
}

struct KnownGuard<'a>(&'a File);

impl Deref for KnownGuard<'_> {
    type Target = Known;

    fn deref(&self) -> &Known {
        // SAFETY: nobody else uses it until the drop.
        unsafe { &*self.0.known.get() }
    }
}

impl DerefMut for KnownGuard<'_> {
    fn deref_mut(&mut self) -> &mut Known {
        // SAFETY: nobody else uses it until the drop.
        unsafe { &mut *self.0.known.get() }
    }
}

impl Drop for KnownGuard<'_> {
    fn drop(&mut self) {
        self.0.known_in_use.store(false, Ordering::Release);
    }
}

impl Known {
    const fn nothing() -> Self {
        Self {
            until: None,
            metadata: None,
            next: u64::MAX,
            ahead: None,
            at_end: false,
        }
    }

    fn is_valid(&self) -> bool {
        self.until.is_some_and(|until| Instant::now() < until)
    }

    fn forget(&mut self) {
        *self = Self::nothing();
    }

    /// `response` is about the file at `next`, and its data is in `buffer`.
    fn learn(&mut self, next: u64, response: &AttachedDirResponse, buffer: Option<Buffer>) {
        let unread = 0..response.len as usize;
        *self = Self {
            until: Instant::now().checked_add(VALID),
            metadata: None,
            next,
            ahead: buffer
                .filter(|_| !unread.is_empty())
                .map(|buffer| Ahead { buffer, unread }),
            at_end: response.at_end != 0,
        };
    }

    /// Like `File::read_at`, with what is here. Returns nothing if that does not help.
    fn read(&mut self, buffer: &mut [MaybeUninit<u8>], offset: u64) -> Option<usize> {
        let skipped = usize::try_from(offset.checked_sub(self.next)?).ok()?;
        let unread = self.ahead.as_ref().map_or(0, |ahead| ahead.unread.len());
        if skipped >= unread {
            return self.at_end.then_some(0);
        }
        let ahead = self.ahead.as_mut()?;
        let start = ahead.unread.start + skipped;
        let len = buffer.len().min(unread - skipped);
        buffer[..len].copy_from_slice(&ahead.buffer[start..start + len]);
        ahead.unread.start = start + len;
        if ahead.unread.is_empty() {
            self.ahead = None;
        }
        self.next = offset + len as u64;
        Some(len)
    }
}

pub(crate) fn is_on_heap(buffer: &[MaybeUninit<u8>]) -> bool {
    let range = buffer.as_ptr_range();
    PAGE_ALLOCATOR.heap_base() <= range.start as usize
        && range.end as usize <= PAGE_ALLOCATOR.heap_pool_end()
}

// What each vCPU keeps

/// What a vCPU keeps for the next file.
pub(crate) struct VcpuFiles {
    buffer: Option<Buffer>,
    /// Files that the next call closes, or `NO_HANDLE`.
    closing: [u32; MAX_CLOSES_PER_CALL],
    /// How many of the next reads will probably have to wait.
    expected_waits: u8,
    /// What `expected_waits` was at the start.
    last_guess: u8,
}

const NOTHING_TO_CLOSE: [u32; MAX_CLOSES_PER_CALL] = [NO_HANDLE; MAX_CLOSES_PER_CALL];

impl VcpuFiles {
    pub(crate) const fn new() -> Self {
        Self {
            buffer: None,
            closing: NOTHING_TO_CLOSE,
            expected_waits: 0,
            last_guess: 0,
        }
    }
}

/// Runs `use_files`, which must be short, with what the current vCPU has. Returns nothing while
/// FluxOS starts.
fn with_vcpu<R>(use_files: impl FnOnce(&mut VcpuFiles) -> R) -> Option<R> {
    preempt_disable();
    let vcpu: *mut PerVcpu = current_percpu_ptr_checked();
    // SAFETY: only the current vCPU uses it, and it runs nothing else meanwhile.
    let result = (!vcpu.is_null()).then(|| use_files(unsafe { &mut (*vcpu).files }));
    preempt_enable();
    result
}

/// Adds files that this vCPU still has to close to those that a call closes, as many as it has
/// room for.
pub(crate) fn add_files_to_close(of_call: &mut [u32; MAX_CLOSES_PER_CALL]) {
    with_vcpu(|files| {
        let free = of_call.iter_mut().filter(|slot| **slot == NO_HANDLE);
        let files = files.closing.iter_mut().filter(|slot| **slot != NO_HANDLE);
        for (slot, file) in free.zip(files) {
            *slot = core::mem::replace(file, NO_HANDLE);
        }
    });
}

// If what a program reads is not in the memory of the host, this is probably also true for what
// it reads next. Then it is a waste of time that the vCPU asks and waits for the answer. So
// after a read that had to wait, FluxOS expects the same of one more, then of 3, 7 and 15, and
// asks again after them.

/// Whether the next read will probably have to wait.
pub(crate) fn next_read_will_wait() -> bool {
    with_vcpu(|files| {
        let expected = files.expected_waits > 0;
        files.expected_waits -= u8::from(expected);
        expected
    })
    .unwrap_or(false)
}

/// Takes note of whether a read had to wait of which nobody knew it.
pub(crate) fn read_has_waited(waited: bool) {
    const LARGEST_GUESS: u8 = 15;

    with_vcpu(|files| {
        files.last_guess = match waited {
            true => (2 * files.last_guess + 1).min(LARGEST_GUESS),
            false => 0,
        };
        files.expected_waits = files.last_guess;
    });
}

/// Closes a file or a directory.
pub(crate) fn close(handle: u32) {
    // It cannot fail.
    let _ = Call::new(OP_CLOSE).closing(handle).make();
}

/// Closes a file as soon as the current vCPU makes a call for another reason, or when the VM
/// ends.
fn close_with_next_call(handle: u32) {
    let there_was_room = with_vcpu(|files| {
        let free = files.closing.iter_mut().find(|slot| **slot == NO_HANDLE);
        free.map(|slot| *slot = handle).is_some()
    });
    if there_was_room != Some(true) {
        // This takes others along, so there is room for the next ones.
        close(handle);
    }
}

/// Memory for a piece of a file.
struct Buffer(*mut [MaybeUninit<u8>; PIECE_SIZE]);

// SAFETY: it owns the memory.
unsafe impl Send for Buffer {}

/// How many there are.
static BUFFERS: CachePadded<AtomicUsize> = CachePadded::new(AtomicUsize::new(0));

impl Buffer {
    /// Returns nothing if too much of the heap is used for this already. That happens if a
    /// program has many files open that it does not read to the end.
    fn take() -> Option<Self> {
        const SHARE_OF_HEAP: usize = 16;

        if let Some(buffer) = with_vcpu(|files| files.buffer.take()).flatten() {
            return Some(buffer);
        }
        let heap = PAGE_ALLOCATOR.heap_pool_end() - PAGE_ALLOCATOR.heap_base();
        let most = heap / SHARE_OF_HEAP / PIECE_SIZE;
        let memory = if BUFFERS.fetch_add(1, Ordering::Relaxed) < most {
            PAGE_ALLOCATOR.alloc_pages(PIECE_SIZE / PAGE_SIZE)
        } else {
            core::ptr::null_mut()
        };
        if memory.is_null() {
            BUFFERS.fetch_sub(1, Ordering::Relaxed);
            return None;
        }
        Some(Self(memory.cast()))
    }
}

impl Deref for Buffer {
    type Target = [MaybeUninit<u8>];

    fn deref(&self) -> &Self::Target {
        // SAFETY: the memory belongs to this, and needs no initialization.
        unsafe { &*self.0 }
    }
}

impl DerefMut for Buffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: the memory belongs to this, and needs no initialization.
        unsafe { &mut *self.0 }
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        // The next file gets the same memory, which is probably still in the cache of the CPU.
        let kept = with_vcpu(|files| {
            let free = files.buffer.is_none();
            if free {
                files.buffer = Some(Self(self.0));
            }
            free
        });
        if kept != Some(true) {
            PAGE_ALLOCATOR.free_pages(self.0.cast(), PIECE_SIZE / PAGE_SIZE);
            BUFFERS.fetch_sub(1, Ordering::Relaxed);
        }
    }
}
