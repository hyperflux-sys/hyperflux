//! Work on files of the host that may have to wait, for example for a disk.
//!
//! A vCPU thread may not sleep in a system call: meanwhile it would keep a core that it does
//! not use, and afterwards it would run without anybody having given it a core. So it only
//! takes what is in memory, and gives the rest of its work to this module as a [`Job`].
//!
//! One thread, the driver, serves all VMs. It tells the kernel through io_uring what to open
//! and to read, many files at a time, and goes on with a job when the kernel has done its
//! part. For most jobs no thread sleeps. Some need one that does, because io_uring cannot do
//! them, or because nobody knows how long they take: those go to [`waiting_threads`]. So do
//! all jobs if the host has no io_uring.
//!
//! The threads here never run guest code, and they decide nothing about cores.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, OnceLock, mpsc};

use io_uring::types::{Fd, OpenHow};
use io_uring::{EnterFlags, IoUring, Probe, opcode, squeue};
use slab::Slab;
use vmm_sys_util::eventfd::EventFd;

use crate::waiting_threads;

/// How many jobs of a VM the kernel works on at a time. The others wait for their turn, so a VM
/// that reads a lot delays the next read of another one only by these. The driver also does not
/// take more new ones from one VM before it looks after the others.
const MAX_RUNNING_PER_VM: usize = 32;

/// The most that the driver tells the kernel at once. There can be more jobs.
const RING_SIZE: u32 = 256;
const COMPLETIONS_SIZE: u32 = 4096;

/// How many messages the driver takes in a round.
const MAX_NEW_MESSAGES: usize = 256;

/// The kernel opens a file whose name is not in memory with a thread of its own, which sleeps.
/// The default limit depends on the number of CPUs, and a slow disk could use it up.
const MAX_KERNEL_THREADS: u32 = 1024;

/// Work on a file that consists of parts, each of which can wait.
///
/// # Safety
///
/// What `next` returns refers to files and memory. They must stay valid until the job gets the
/// result, or as long as it exists.
pub(crate) unsafe trait Job: Send {
    /// A number for the VM.
    fn vm(&self) -> usize;

    /// What the kernel has to do next. Nothing if io_uring is not the way to do it.
    fn next(&self) -> Option<Work>;

    /// Takes the result of what `next` returned: what the system call would return. Returns
    /// the job if it is not done.
    fn go_on(self: Box<Self>, result: io::Result<usize>) -> Option<Box<dyn Job>>;

    /// Does all that is left. This may sleep.
    fn finish_in_thread(self: Box<Self>);

    /// Whether nobody needs the rest, because the VM is gone. Then the job is dropped.
    fn is_over(&self) -> bool;
}

pub(crate) enum Work {
    /// Like `openat2`. The result is a file descriptor, which belongs to the job.
    Open {
        directory: RawFd,
        path: *const libc::c_char,
        how: OpenHow,
    },
    /// Like `pread`.
    Read(Read),
}

/// A part of a file, and where it goes.
#[derive(Clone, Copy)]
pub(crate) struct Read {
    pub(crate) file: RawFd,
    pub(crate) offset: u64,
    pub(crate) buffer: *mut [u8],
}

/// Where a VM leaves jobs for the driver.
pub(crate) trait JobSource: Send {
    /// A number for the VM, the same as for its jobs.
    fn vm(&self) -> usize;

    /// Takes the next job. This may not wait.
    fn next(&mut self) -> NextJob;

    /// Whether there will be no more.
    fn has_ended(&self) -> bool;
}

pub(crate) enum NextJob {
    Job(Box<dyn Job>),
    /// There was one, but nothing was left to do.
    Done,
    None,
}

/// Has other threads do `job`. This never waits for them.
pub(crate) fn run(job: Box<dyn Job>) {
    match driver().filter(|_| next_part(&*job).is_some()) {
        Some(driver) => driver.send(Message::Job(job)),
        None => run_in_thread(job),
    }
}

/// Has the driver do the jobs of `source` whenever somebody writes to `bell`, and until somebody
/// does so after the source has ended. Fails if there is no driver.
pub(crate) fn watch(source: Box<dyn JobSource>, bell: EventFd) -> io::Result<()> {
    let driver = driver().ok_or(io::ErrorKind::Unsupported)?;
    driver.send(Message::Source(source, bell));
    Ok(())
}

/// What the kernel has to do next for the job.
fn next_part(job: &dyn Job) -> Option<Work> {
    // A test that holds up the disk does so with the threads that wait.
    job.next()
        .filter(|_| !waiting_threads::test_disk_is_held_up())
}

/// Has a thread that may sleep do the rest of `job`.
pub(crate) fn run_in_thread(job: Box<dyn Job>) {
    let started = waiting_threads::run(move || {
        waiting_threads::pass_test_gate();
        if !job.is_over() {
            job.finish_in_thread();
        }
    });
    if let Err(error) = started {
        tracing::warn!(%error, "no thread to wait for a file");
    }
}

/// The cores that the threads for files may use. Any, if nobody has said it.
static CORES: OnceLock<Vec<usize>> = OnceLock::new();

/// Starts the driver on these cores. All other threads that wait for files use them too, also
/// those of the kernel. Call it before the first VM starts; only the first call counts.
pub fn start(cores: Vec<usize>) {
    let _ = CORES.set(cores);
    driver();
}

/// Moves the current thread, which is new, to the cores for files. It may run only where the one
/// that started it may, and that can be the one core of a vCPU.
pub(crate) fn leave_core_of_vcpu() {
    let cores = file_cores();
    // SAFETY: the call only reads `cores`.
    if unsafe { libc::sched_setaffinity(0, size_of_val(&cores), &cores) } != 0 {
        let error = io::Error::last_os_error();
        tracing::warn!(%error, "a thread that waits for files stays on the core of a vCPU");
    }
}

fn file_cores() -> libc::cpu_set_t {
    // SAFETY: zero is an empty set, and the calls only use `set`.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        match CORES.get() {
            Some(cores) => cores.iter().for_each(|&core| libc::CPU_SET(core, &mut set)),
            // Those that the main thread may use.
            None => {
                libc::sched_getaffinity(libc::getpid(), size_of_val(&set), &mut set);
            }
        }
        set
    }
}

// The driver

/// How other threads reach the driver.
struct DriverHandle {
    messages: mpsc::Sender<Message>,
    wake: Arc<Wake>,
}

enum Message {
    Job(Box<dyn Job>),
    Source(Box<dyn JobSource>, EventFd),
}

/// Wakes the driver when it has a message.
struct Wake {
    /// Whether the driver sleeps or is about to. Otherwise it looks for messages by itself.
    needed: AtomicBool,
    eventfd: EventFd,
}

/// Returns nothing if the host has no io_uring that we can use.
fn driver() -> Option<&'static DriverHandle> {
    static DRIVER: OnceLock<Option<DriverHandle>> = OnceLock::new();
    let start = || {
        start_driver()
            .inspect_err(|error| {
                tracing::warn!(%error, "no io_uring: each read that waits for a disk takes a thread");
            })
            .ok()
    };
    DRIVER.get_or_init(start).as_ref()
}

fn start_driver() -> io::Result<DriverHandle> {
    let eventfd = EventFd::new(libc::EFD_CLOEXEC)?;
    let for_driver = eventfd.try_clone()?;
    let wake = Arc::new(Wake {
        needed: AtomicBool::new(false),
        eventfd,
    });
    let (sender, messages) = mpsc::channel();
    let (started, result) = mpsc::channel();
    let handle = DriverHandle {
        messages: sender,
        wake: wake.clone(),
    };
    std::thread::Builder::new()
        .name("hf-files".into())
        .spawn(move || {
            leave_core_of_vcpu();
            // Only the thread that makes the ring can use it.
            match new_ring() {
                Ok(ring) => {
                    let _ = started.send(Ok(()));
                    Driver::new(ring, messages, wake).run(for_driver);
                }
                Err(error) => {
                    let _ = started.send(Err(error));
                }
            }
        })?;
    result.recv().map_err(io::Error::other)??;
    Ok(handle)
}

fn new_ring() -> io::Result<IoUring> {
    let mut builder = IoUring::builder();
    builder.setup_cqsize(COMPLETIONS_SIZE);
    let ring = builder
        .clone()
        .setup_single_issuer()
        .setup_defer_taskrun()
        .build(RING_SIZE)
        // Linux before 6.1 does not have these.
        .or_else(|_| builder.build(RING_SIZE))?;

    let submitter = ring.submitter();
    let mut probe = Probe::new();
    submitter.register_probe(&mut probe)?;
    if ![opcode::OpenAt2::CODE, opcode::Read::CODE]
        .into_iter()
        .all(|code| probe.is_supported(code))
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    // Else they could run on the cores of the VMs.
    submitter.register_iowq_aff(&file_cores())?;
    // The second number is for files that are not on a disk.
    submitter.register_iowq_max_workers(&mut [MAX_KERNEL_THREADS, 0])?;
    Ok(ring)
}

impl DriverHandle {
    fn send(&self, message: Message) {
        // The driver never ends.
        let _ = self.messages.send(message);
        // Either the driver sees the message, or this sees that the driver is about to sleep.
        fence(Ordering::SeqCst);
        let needed = &self.wake.needed;
        if needed.load(Ordering::Relaxed) && needed.swap(false, Ordering::Relaxed) {
            let _ = self.wake.eventfd.write(1);
        }
    }
}

struct Driver {
    ring: IoUring,
    messages: mpsc::Receiver<Message>,
    wake: Arc<Wake>,
    /// The jobs that the kernel works on.
    running: Slab<Running>,
    bells: Slab<Bell>,
    vms: HashMap<usize, VmJobs>,
    /// The VMs that may have jobs to start, each of them once.
    ready: VecDeque<usize>,
    /// What the kernel has completed: `user_data` and result.
    completed: VecDeque<(u64, i32)>,
}

struct Running {
    job: Box<dyn Job>,
    vm: usize,
    /// The kernel reads it.
    _how: Option<Box<OpenHow>>,
}

/// An eventfd to which others write when there is something to do.
struct Bell {
    eventfd: EventFd,
    /// The kernel writes to it.
    count: Box<u64>,
    /// The one without a source is for messages.
    source: Option<Box<dyn JobSource>>,
}

#[derive(Default)]
struct VmJobs {
    running: usize,
    waiting: VecDeque<Box<dyn Job>>,
    /// The bell of the VM, if its source may have jobs.
    rung: Option<usize>,
    /// Whether the VM is in `Driver::ready`.
    is_ready: bool,
}

/// In `user_data`, this stands for a bell, and the rest is its number. Otherwise it is the
/// number of a running job.
const BELL: u64 = 1 << 63;

impl Driver {
    fn new(ring: IoUring, messages: mpsc::Receiver<Message>, wake: Arc<Wake>) -> Self {
        Self {
            ring,
            messages,
            wake,
            running: Slab::new(),
            bells: Slab::new(),
            vms: HashMap::new(),
            ready: VecDeque::new(),
            completed: VecDeque::new(),
        }
    }

    fn run(mut self, eventfd: EventFd) -> ! {
        /// The kernel could still write to the memory of jobs that are gone.
        struct AbortOnPanic;
        impl Drop for AbortOnPanic {
            fn drop(&mut self) {
                std::process::abort();
            }
        }
        let _abort_on_panic = AbortOnPanic;

        self.add_bell(eventfd, None);
        // Each step of a round does only what was there when the step began. The kernel can
        // complete a read while it takes it, so otherwise one step could go on forever.
        loop {
            for _ in 0..self.completed.len() {
                let (what, result) = self.completed.pop_front().expect("counted");
                if what & BELL != 0 {
                    self.rang((what & !BELL) as usize);
                } else {
                    self.complete(what as usize, result);
                }
            }
            for _ in 0..MAX_NEW_MESSAGES {
                let Ok(message) = self.messages.try_recv() else {
                    break;
                };
                self.receive(message);
            }
            for _ in 0..self.ready.len() {
                let vm = self.ready.pop_front().expect("counted");
                self.start_jobs_of(vm);
            }

            self.wake.needed.store(true, Ordering::Relaxed);
            // See `DriverHandle::send`.
            fence(Ordering::SeqCst);
            if let Ok(message) = self.messages.try_recv() {
                self.receive(message);
            }
            let nothing_to_do = self.completed.is_empty() && self.ready.is_empty();
            self.tell_kernel(nothing_to_do);
            self.wake.needed.store(false, Ordering::Relaxed);
        }
    }

    fn receive(&mut self, message: Message) {
        match message {
            Message::Job(job) => {
                let vm = job.vm();
                self.vms.entry(vm).or_default().waiting.push_back(job);
                self.mark_ready(vm);
            }
            Message::Source(source, eventfd) => self.add_bell(eventfd, Some(source)),
        }
    }

    fn mark_ready(&mut self, vm: usize) {
        let jobs = self.vms.entry(vm).or_default();
        if !jobs.is_ready {
            jobs.is_ready = true;
            self.ready.push_back(vm);
        }
    }

    /// Starts as many jobs of the VM as it may have. If it has more after that many, they have
    /// their turn after the other VMs.
    fn start_jobs_of(&mut self, vm: usize) {
        let mut may_have_more = true;
        for _ in 0..MAX_RUNNING_PER_VM {
            let Some(jobs) = self.vms.get_mut(&vm) else {
                return;
            };
            if jobs.running == MAX_RUNNING_PER_VM {
                break;
            }
            let source = jobs.rung.and_then(|bell| self.bells[bell].source.as_mut());
            let next = match (jobs.waiting.pop_front(), source) {
                (Some(job), _) => NextJob::Job(job),
                (None, Some(source)) => source.next(),
                (None, None) => NextJob::None,
            };
            match next {
                NextJob::Job(job) => {
                    jobs.running += 1;
                    self.start_part(vm, job);
                }
                NextJob::Done => {}
                NextJob::None => {
                    jobs.rung = None;
                    may_have_more = false;
                    break;
                }
            }
        }
        let Some(jobs) = self.vms.get_mut(&vm) else {
            return;
        };
        jobs.is_ready = false;
        // If it has as many as it may have, the next one that ends makes it ready again.
        if may_have_more && jobs.running < MAX_RUNNING_PER_VM {
            self.mark_ready(vm);
        } else if jobs.running == 0 {
            self.vms.remove(&vm);
        }
    }

    /// Starts the next part of a job that counts as running.
    fn start_part(&mut self, vm: usize, job: Box<dyn Job>) {
        if job.is_over() {
            drop(job);
            return self.ended(vm);
        }
        let Some(work) = next_part(&*job) else {
            run_in_thread(job);
            return self.ended(vm);
        };
        let number = self.running.vacant_key() as u64;
        let (entry, how) = match work {
            Work::Open {
                directory,
                path,
                how,
            } => {
                let how = Box::new(how);
                let open = opcode::OpenAt2::new(Fd(directory), path, &raw const *how);
                // The caller has found out that the name is not in memory, so a thread of the
                // kernel has to sleep for it.
                let entry = open.build().flags(squeue::Flags::ASYNC);
                (entry, Some(how))
            }
            Work::Read(Read {
                file,
                offset,
                buffer,
            }) => {
                let read = opcode::Read::new(Fd(file), buffer.cast(), buffer.len() as u32);
                (read.offset(offset).build(), None)
            }
        };
        self.running.insert(Running { job, vm, _how: how });
        // SAFETY: the job keeps what it refers to, and this keeps the job until the kernel is
        // done.
        unsafe { self.submit(&entry.user_data(number)) };
    }

    fn complete(&mut self, number: usize, result: i32) {
        let Running { job, vm, _how } = self.running.remove(number);
        let result = match usize::try_from(result) {
            Ok(value) => Ok(value),
            Err(_) => Err(io::Error::from_raw_os_error(-result)),
        };
        match job.go_on(result) {
            Some(job) => self.start_part(vm, job),
            None => self.ended(vm),
        }
    }

    fn ended(&mut self, vm: usize) {
        if let Some(jobs) = self.vms.get_mut(&vm) {
            jobs.running -= 1;
        }
        self.mark_ready(vm);
    }

    fn add_bell(&mut self, eventfd: EventFd, source: Option<Box<dyn JobSource>>) {
        let bell = self.bells.insert(Bell {
            eventfd,
            count: Box::new(0),
            source,
        });
        self.listen_to(bell);
    }

    fn listen_to(&mut self, number: usize) {
        let bell = &mut self.bells[number];
        let count: *mut u64 = &mut *bell.count;
        let eventfd = Fd(bell.eventfd.as_raw_fd());
        let read = opcode::Read::new(eventfd, count.cast(), size_of::<u64>() as u32).build();
        // SAFETY: the count and the file stay until this is completed, see `rang`.
        unsafe { self.submit(&read.user_data(BELL | number as u64)) };
    }

    /// The kernel has read from the eventfd of this bell, and does nothing with it now.
    fn rang(&mut self, number: usize) {
        let Some(source) = &self.bells[number].source else {
            return self.listen_to(number);
        };
        let vm = source.vm();
        let has_ended = source.has_ended();
        if has_ended {
            self.bells.remove(number);
        } else {
            self.listen_to(number);
        }
        self.vms.entry(vm).or_default().rung = (!has_ended).then_some(number);
        self.mark_ready(vm);
    }

    /// # Safety
    ///
    /// What `entry` refers to must stay valid until the kernel has completed it.
    unsafe fn submit(&mut self, entry: &squeue::Entry) {
        // SAFETY: the caller guarantees it.
        while unsafe { self.ring.submission().push(entry) }.is_err() {
            self.tell_kernel(false);
        }
    }

    /// Gives the kernel all that was submitted, and takes what it has completed. If `wait`, this
    /// waits until there is something.
    fn tell_kernel(&mut self, wait: bool) {
        let submitted = self.ring.submission().len() as u32;
        // Otherwise, it would return completions only if this waits.
        let flags = EnterFlags::GETEVENTS.bits();
        // SAFETY: what the entries refer to is valid, and there is no further argument.
        let entered = unsafe {
            let submitter = self.ring.submitter();
            submitter.enter::<libc::sigset_t>(submitted, wait.into(), flags, None)
        };
        if let Err(error) = entered
            && error.kind() != io::ErrorKind::Interrupted
        {
            // The kernel has no memory at the moment. The entries stay for the next time.
            tracing::warn!(%error, "io_uring");
            std::thread::yield_now();
        }
        let completions = self.ring.completion();
        self.completed
            .extend(completions.map(|entry| (entry.user_data(), entry.result())));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::sync::mpsc::Sender;
    use std::time::Duration;

    const SOON: Duration = Duration::from_secs(10);

    /// Reads a byte from a pipe, which takes as long as the test wants, and sends the number
    /// and the byte. Then it ends, in a thread if `in_thread`.
    struct ReadPipe {
        number: usize,
        vm: usize,
        pipe: Arc<OwnedFd>,
        byte: Box<[u8; 1]>,
        read: bool,
        in_thread: bool,
        over: Arc<AtomicBool>,
        done: Sender<(usize, u8)>,
    }

    // SAFETY: the job has the buffer and the file.
    unsafe impl Job for ReadPipe {
        fn vm(&self) -> usize {
            self.vm
        }

        fn next(&self) -> Option<Work> {
            (!self.read).then(|| {
                Work::Read(Read {
                    file: self.pipe.as_raw_fd(),
                    offset: 0,
                    buffer: std::ptr::slice_from_raw_parts_mut(self.byte.as_ptr().cast_mut(), 1),
                })
            })
        }

        fn go_on(mut self: Box<Self>, result: io::Result<usize>) -> Option<Box<dyn Job>> {
            assert_eq!(result.unwrap(), 1);
            self.read = true;
            if self.in_thread {
                return Some(self);
            }
            self.finish_in_thread();
            None
        }

        fn finish_in_thread(self: Box<Self>) {
            // SAFETY: the byte is initialized, and the kernel has finished.
            let byte = unsafe { self.byte.as_ptr().read_volatile() };
            self.done.send((self.number, byte)).unwrap();
        }

        fn is_over(&self) -> bool {
            self.over.load(Ordering::Relaxed)
        }
    }

    /// Reads a file that is in memory again and again, until `stop`.
    struct ReadAgain {
        vm: usize,
        file: Arc<File>,
        buffer: Box<[u8; 4096]>,
        stop: Arc<AtomicBool>,
    }

    // SAFETY: the job has the buffer and the file.
    unsafe impl Job for ReadAgain {
        fn vm(&self) -> usize {
            self.vm
        }

        fn next(&self) -> Option<Work> {
            let start = self.buffer.as_ptr().cast_mut();
            Some(Work::Read(Read {
                file: self.file.as_raw_fd(),
                offset: 0,
                buffer: std::ptr::slice_from_raw_parts_mut(start, self.buffer.len()),
            }))
        }

        fn go_on(self: Box<Self>, result: io::Result<usize>) -> Option<Box<dyn Job>> {
            assert!(result.unwrap() > 0);
            Some(self)
        }

        fn finish_in_thread(self: Box<Self>) {
            unreachable!("there is always something to read")
        }

        fn is_over(&self) -> bool {
            self.stop.load(Ordering::Relaxed)
        }
    }

    fn pipe() -> (Arc<OwnedFd>, File) {
        let mut ends = [0; 2];
        // SAFETY: the call writes two file descriptors, which then belong to this.
        unsafe {
            assert_eq!(libc::pipe2(ends.as_mut_ptr(), libc::O_CLOEXEC), 0);
            (
                Arc::new(OwnedFd::from_raw_fd(ends[0])),
                File::from_raw_fd(ends[1]),
            )
        }
    }

    #[test]
    fn jobs_wait_side_by_side_and_each_vm_has_its_share() {
        if driver().is_none() {
            eprintln!("SKIP: this host has no io_uring");
            return;
        }
        let (done, results) = mpsc::channel();
        let start = |number, vm, pipe: &Arc<OwnedFd>, in_thread| {
            run(Box::new(ReadPipe {
                number,
                vm,
                pipe: pipe.clone(),
                byte: Box::new([0]),
                read: false,
                in_thread,
                over: Arc::default(),
                done: done.clone(),
            }));
        };
        // More than one VM can have at a time, and the kernel can take them all at once.
        const JOBS: usize = 2 * MAX_RUNNING_PER_VM + 1;
        let (slow_pipe, mut slow) = pipe();
        for number in 0..JOBS {
            start(number, 1, &slow_pipe, number % 2 == 0);
        }

        // Another VM has nothing to do with that.
        let (fast_pipe, mut fast) = pipe();
        for number in 100..110 {
            fast.write_all(&[7]).unwrap();
            start(number, 2, &fast_pipe, false);
            assert_eq!(results.recv_timeout(SOON), Ok((number, 7)));
        }

        slow.write_all(&[9; JOBS]).unwrap();
        let mut finished: Vec<_> = (0..JOBS)
            .map(|_| results.recv_timeout(SOON).unwrap())
            .collect();
        finished.sort_unstable();
        assert!(finished.into_iter().eq((0..JOBS).map(|number| (number, 9))));
    }

    /// The kernel can finish such reads while it takes them, so there is always a result.
    #[test]
    fn a_job_gets_its_turn_next_to_many_that_never_wait() {
        if driver().is_none() {
            eprintln!("SKIP: this host has no io_uring");
            return;
        }
        // Not where the sources are, because that can be a network filesystem.
        let path = std::env::temp_dir().join(format!("read-again-{}", std::process::id()));
        std::fs::write(&path, [1; 4096]).unwrap();
        let file = Arc::new(File::open(&path).unwrap());
        std::fs::remove_file(&path).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        // More than the kernel takes at once.
        for number in 0..2 * RING_SIZE as usize {
            run(Box::new(ReadAgain {
                vm: 1000 + number / MAX_RUNNING_PER_VM,
                file: file.clone(),
                buffer: Box::new([0; 4096]),
                stop: stop.clone(),
            }));
        }
        let (done, results) = mpsc::channel();
        let (pipe, mut writer) = pipe();
        for number in 0..10 {
            writer.write_all(&[7]).unwrap();
            run(Box::new(ReadPipe {
                number,
                vm: 999,
                pipe: pipe.clone(),
                byte: Box::new([0]),
                read: false,
                in_thread: false,
                over: Arc::default(),
                done: done.clone(),
            }));
            let result = results.recv_timeout(SOON);
            if result.is_err() {
                // Else the other tests would fail too.
                stop.store(true, Ordering::Relaxed);
            }
            assert_eq!(result, Ok((number, 7)));
        }
        stop.store(true, Ordering::Relaxed);
    }

    #[test]
    fn nothing_new_starts_for_a_vm_that_is_gone() {
        if driver().is_none() {
            eprintln!("SKIP: this host has no io_uring");
            return;
        }
        let (done, results) = mpsc::channel();
        let (pipe, mut writer) = pipe();
        let over = Arc::new(AtomicBool::new(false));
        for number in 0..3 * MAX_RUNNING_PER_VM {
            run(Box::new(ReadPipe {
                number,
                vm: 3,
                pipe: pipe.clone(),
                byte: Box::new([0]),
                read: false,
                in_thread: number % 2 == 0,
                over: over.clone(),
                done: done.clone(),
            }));
        }
        drop(done);
        writer.write_all(&[7]).unwrap();
        results.recv_timeout(SOON).unwrap();
        over.store(true, Ordering::Relaxed);

        // The kernel needs a byte for each read that it has begun, and no other.
        writer.write_all(&[7; MAX_RUNNING_PER_VM]).unwrap();
        let mut finished = 1;
        loop {
            match results.recv_timeout(SOON) {
                Ok(_) => finished += 1,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("some jobs are still there"),
            }
        }
        assert!(finished <= 1 + MAX_RUNNING_PER_VM, "{finished} finished");
    }
}
