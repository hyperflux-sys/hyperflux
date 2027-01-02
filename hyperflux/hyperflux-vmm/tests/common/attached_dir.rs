//! Calls the host side of `attached_dir` like a guest, without a VM.

use std::fs;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use hyperflux_common::attached_dir::{
    AttachedDirCall, AttachedDirError, AttachedDirRequest, AttachedDirResponse, CallList,
    CallState, FILES_EVENT, FINISHED_CALLS_ADDR, MAX_PATH_LEN, OP_CLOSE, OP_OPEN, OP_OPEN_DIR,
    OP_READ,
};
use hyperflux_common::host_events::{HOST_EVENTS_BASE, HostEvents};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};
use hyperflux_vmm::memory::MemoryRegion;
use hyperflux_vmm::{AttachedDirSpec, AttachedDirState, HostCall, OnFixedCore};

/// Fake guest memory.
pub const MEM_SIZE: u64 = 0x2000_0000;

/// Where the tests put their calls, and the paths in them.
pub const CALL_ADDR: u64 = 0x1000;
const PATH_ADDR: u64 = 0x2000;

pub fn heap_start() -> u64 {
    stack_pd_boundary(MEM_SIZE)
}

pub fn heap_end() -> u64 {
    net_region_base(MEM_SIZE)
}

/// Lets this process have as many files open as the system allows, like the daemon does.
pub fn allow_many_files() {
    // SAFETY: both calls only use `limit`.
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        limit.rlim_cur = limit.rlim_max;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    }
}

/// A directory that is deleted at the end of the test.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(tag: &str) -> Self {
        use std::time::SystemTime;
        let ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path =
            std::env::temp_dir().join(format!("hf-ad-{}-{}-{}", tag, std::process::id(), ns));
        fs::create_dir_all(&path).expect("tmpdir create");
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The parts of a response that most tests look at.
#[derive(Debug)]
pub struct Resp {
    pub error: AttachedDirError,
    pub handle: u32,
    pub len: u64,
    pub at_end: bool,
    pub file_size: u64,
}

impl From<AttachedDirResponse> for Resp {
    fn from(response: AttachedDirResponse) -> Self {
        Self {
            error: AttachedDirError::from_u32(response.error),
            handle: response.handle,
            len: response.len.into(),
            at_end: response.at_end != 0,
            file_size: response.file_size,
        }
    }
}

/// A request, and the path that it refers to.
#[derive(Clone)]
pub struct Request {
    request: AttachedDirRequest,
    path: Vec<u8>,
}

impl Request {
    pub fn new(op_kind: u8) -> Self {
        Self {
            request: AttachedDirRequest::new(op_kind),
            path: Vec::new(),
        }
    }
}

impl Deref for Request {
    type Target = AttachedDirRequest;

    fn deref(&self) -> &AttachedDirRequest {
        &self.request
    }
}

impl DerefMut for Request {
    fn deref_mut(&mut self) -> &mut AttachedDirRequest {
        &mut self.request
    }
}

/// Thin wrapper that holds the fake guest memory and an `AttachedDirState` that uses it.
pub struct Harness {
    pub scratch: MemoryRegion,
    pub state: Arc<AttachedDirState>,
}

impl Harness {
    pub fn new(specs: &[AttachedDirSpec]) -> Self {
        let scratch = MemoryRegion::new(0, MEM_SIZE, 0).expect("memory");
        let state = AttachedDirState::new(specs, scratch.shared(), MEM_SIZE)
            .expect("AttachedDirState::new");
        Self { scratch, state }
    }

    pub fn with_dir(label: &str, dir: &TempDir) -> Self {
        Self::new(&[AttachedDirSpec {
            label: label.into(),
            host_path: dir.path().to_path_buf(),
        }])
    }

    /// Makes a call like a guest: if the host has to wait, this waits for the end.
    pub fn call(&mut self, req: Request) -> AttachedDirResponse {
        let response = self.ring(req, &mut OnFixedCore);
        match CallState::from_u8(response.state) {
            CallState::Done => response,
            CallState::Pending => self.finished(),
            CallState::Busy => panic!("no other call is under way"),
        }
    }

    /// Waits until the host has finished the call of the last `ring`.
    pub fn finished(&mut self) -> AttachedDirResponse {
        // SAFETY: the addresses are inside `scratch`, and the host uses what is there only
        // through atomics.
        let (events, finished, call) = unsafe {
            let memory = self.scratch.as_slice().as_ptr();
            (
                &*memory.add(HOST_EVENTS_BASE as usize).cast::<HostEvents>(),
                &*memory.add(FINISHED_CALLS_ADDR as usize).cast::<CallList>(),
                &*memory.add(CALL_ADDR as usize).cast::<AttachedDirCall>(),
            )
        };
        let started = Instant::now();
        loop {
            match events.take() {
                0 => assert!(started.elapsed() < Duration::from_secs(10), "no event"),
                taken => break assert_eq!(taken, 1 << FILES_EVENT),
            }
            std::thread::yield_now();
        }
        assert_eq!(finished.take(), CALL_ADDR);
        assert_eq!(call.next.load(Ordering::Relaxed), 0, "no other call");
        call.response.clone()
    }

    /// Puts `req` into fake guest memory, fires the doorbell once, and returns the response.
    pub fn ring(&mut self, req: Request, host_call: &mut dyn HostCall) -> AttachedDirResponse {
        let Request { mut request, path } = req;
        if !path.is_empty() {
            self.scratch.write_at(PATH_ADDR, &path).unwrap();
            request.path = PATH_ADDR;
        }
        let mut new_call = AttachedDirCall::new(request.op_kind);
        new_call.request = request;
        let memory = self.scratch.as_mut_slice().as_mut_ptr();
        // SAFETY: the address is inside `scratch`, and a multiple of 64.
        let call = unsafe { memory.add(CALL_ADDR as usize).cast::<AttachedDirCall>() };
        unsafe { call.write(new_call) };
        self.state
            .handle_doorbell(&(CALL_ADDR as u32).to_le_bytes(), host_call);
        unsafe { (&raw const (*call).response).read_volatile() }
    }

    pub fn issue(&mut self, req: Request) -> Resp {
        self.call(req).into()
    }

    /// Read `len` bytes from the fake guest memory at `gpa` (post-OP_READ).
    pub fn guest_slice(&self, gpa: u64, len: usize) -> &[u8] {
        &self.scratch.as_slice()[gpa as usize..gpa as usize + len]
    }
}

pub fn req_path(op_kind: u8, dir_handle: u8, path: &str) -> Request {
    assert!(path.len() <= MAX_PATH_LEN + 1);
    let mut request = Request::new(op_kind);
    request.dir_handle = dir_handle;
    request.path_len = path.len() as u16;
    request.path = path.into();
    request
}

pub fn req_open_dir(label: &str) -> Request {
    req_path(OP_OPEN_DIR, 0, label)
}

pub fn req_open(dir_handle: u8, path: &str) -> Request {
    req_path(OP_OPEN, dir_handle, path)
}

pub fn req_read(file_handle: u32, offset: u64, len: u64, gpa: u64) -> Request {
    let mut request = Request::new(OP_READ);
    request.file_handle = file_handle;
    request.offset = offset;
    request.len = len as u32;
    request.buffer = gpa;
    request
}

pub fn req_close(file_handle: u32) -> Request {
    let mut request = Request::new(OP_CLOSE);
    request.close[0] = file_handle;
    request
}
