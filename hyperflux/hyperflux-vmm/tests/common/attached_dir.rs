//! Calls the host side of `attached_dir` like a guest, without a VM: a `Vec<u8>` is the
//! guest memory.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hyperflux_common::attached_dir::{
    AttachedDirCall, AttachedDirError, AttachedDirRequest, AttachedDirResponse, OP_CLOSE, OP_OPEN,
    OP_OPEN_DIR, OP_READ,
};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};
use hyperflux_vmm::{AttachedDirSpec, AttachedDirState, HostCall, OnFixedCore};

/// Fake guest memory.
pub const MEM_SIZE: u64 = 0x2000_0000;

/// Where the tests put their calls.
pub const CALL_ADDR: usize = 0x1000;

pub fn heap_start() -> u64 {
    stack_pd_boundary(MEM_SIZE)
}

pub fn heap_end() -> u64 {
    net_region_base(MEM_SIZE)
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
    pub value: u64,
    pub file_size: u64,
}

impl From<AttachedDirResponse> for Resp {
    fn from(response: AttachedDirResponse) -> Self {
        Self {
            error: AttachedDirError::from_u32(response.error),
            value: response.value,
            file_size: response.file_size,
        }
    }
}

/// Thin wrapper that holds the fake guest memory and an `AttachedDirState`
/// whose `guest_mem_base` points into `scratch`.
///
/// # Safety invariant
/// `scratch` must not be moved while `state` is alive. `Vec` never moves its
/// heap buffer unless you push/insert past capacity; we never do that here.
pub struct Harness {
    pub scratch: Vec<u8>,
    pub state: Arc<AttachedDirState>,
}

impl Harness {
    pub fn new(specs: &[AttachedDirSpec]) -> Self {
        let mut scratch = vec![0u8; MEM_SIZE as usize];
        let state = AttachedDirState::new(specs, scratch.as_mut_ptr(), MEM_SIZE)
            .expect("AttachedDirState::new");
        Self { scratch, state }
    }

    pub fn with_dir(label: &str, dir: &TempDir) -> Self {
        Self::new(&[AttachedDirSpec {
            label: label.into(),
            host_path: dir.path().to_path_buf(),
        }])
    }

    /// Puts `req` into fake guest memory, fires the doorbell, and returns the response.
    pub fn call(&mut self, req: AttachedDirRequest) -> AttachedDirResponse {
        self.call_with(req, &mut OnFixedCore)
    }

    pub fn call_with(
        &mut self,
        req: AttachedDirRequest,
        host_call: &mut dyn HostCall,
    ) -> AttachedDirResponse {
        let call = self.scratch[CALL_ADDR..].as_mut_ptr() as *mut AttachedDirCall;
        // SAFETY: the call is inside `scratch`.
        unsafe { (&raw mut (*call).request).write_unaligned(req) };
        self.state
            .handle_doorbell(&(CALL_ADDR as u32).to_le_bytes(), host_call);
        unsafe { (&raw const (*call).response).read_unaligned() }
    }

    pub fn issue(&mut self, req: AttachedDirRequest) -> Resp {
        self.call(req).into()
    }

    /// Read `len` bytes from the fake guest memory at `gpa` (post-OP_READ).
    pub fn guest_slice(&self, gpa: u64, len: usize) -> &[u8] {
        &self.scratch[gpa as usize..gpa as usize + len]
    }
}

pub fn req_path(op_kind: u8, dir_handle: u8, path: &str) -> AttachedDirRequest {
    let mut request = AttachedDirRequest::new(op_kind);
    request.dir_handle = dir_handle;
    request.set_path(path.as_bytes()).unwrap();
    request
}

pub fn req_open_dir(label: &str) -> AttachedDirRequest {
    req_path(OP_OPEN_DIR, 0, label)
}

pub fn req_open(dir_handle: u8, path: &str) -> AttachedDirRequest {
    req_path(OP_OPEN, dir_handle, path)
}

pub fn req_read(file_handle: u32, offset: u64, len: u64, gpa: u64) -> AttachedDirRequest {
    let mut request = AttachedDirRequest::new(OP_READ);
    request.file_handle = file_handle;
    request.offset = offset;
    request.len = len;
    request.guest_dst_gpa = gpa;
    request
}

pub fn req_close(file_handle: u32) -> AttachedDirRequest {
    let mut request = AttachedDirRequest::new(OP_CLOSE);
    request.file_handle = file_handle;
    request
}
