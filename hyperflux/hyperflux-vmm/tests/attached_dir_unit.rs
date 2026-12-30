//! Host-side unit tests for the `attached_dir` subsystem.
//!
//! These complement the inline `#[cfg(test)]` block inside
//! `hyperflux-vmm/src/attached_dir.rs`, which already covers:
//! label/config grammar, path grammar, GPA-function validity, errno mapping,
//! and empty-state construction smoke.
//!
//! This file adds tests that exercise the **full dispatch path** via
//! `AttachedDirState::handle_doorbell`:
//!  - Happy paths for all four ops (OP_OPEN_DIR, OP_OPEN, OP_READ, OP_CLOSE)
//!  - Error paths: NotFound, LabelNotFound, IsDirectory, SymlinkRejected,
//!    InvalidHandle, HandleTableFull, NotConfigured, InvalidOpKind,
//!    InvalidArgument (ABI version mismatch)
//!  - GPA boundary cases through the full dispatch chain
//!  - Handle-table fill/drain at scale (16 open → HandleTableFull → close → re-open)
//!
//! No real VM boot. All tests use a 32 MB `Vec<u8>` as fake "guest memory".

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use hyperflux_common::attached_dir::{
    ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_BLOCK_BASE, ATTACHED_DIR_REQUEST_OFFSET,
    ATTACHED_DIR_RESPONSE_OFFSET, AttachedDirError, AttachedDirRequest, MAX_FILE_HANDLES_PER_VM,
    OP_CLOSE, OP_OPEN, OP_OPEN_DIR, OP_READ,
};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};
use hyperflux_vmm::{AttachedDirSpec, AttachedDirState};

// ── Memory layout constants for tests ───────────────────────────────────────

/// 32 MB fake guest memory — the standard VMM test size.
const MEM_SIZE: u64 = 0x2000_0000;

fn heap_start() -> u64 {
    stack_pd_boundary(MEM_SIZE)
}
fn heap_end() -> u64 {
    net_region_base(MEM_SIZE)
}

// ── TempDir ──────────────────────────────────────────────────────────────────

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        use std::time::SystemTime;
        let ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path =
            std::env::temp_dir().join(format!("hf-ad-unit-{}-{}-{}", tag, std::process::id(), ns));
        fs::create_dir_all(&path).expect("tmpdir create");
        Self(path)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// ── Response ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
struct Resp {
    error: AttachedDirError,
    boh: u64, // bytes_read_or_handle
    file_size: u64,
}

// ── Harness ──────────────────────────────────────────────────────────────────

/// Thin wrapper that holds the fake guest memory and an `AttachedDirState`
/// whose `guest_mem_base` points into `scratch`.
///
/// # Safety invariant
/// `scratch` must not be moved while `state` is alive. `Vec` never moves its
/// heap buffer unless you push/insert past capacity; we never do that here.
struct Harness {
    scratch: Vec<u8>,
    state: Arc<AttachedDirState>,
}

impl Harness {
    fn new(specs: &[AttachedDirSpec]) -> Self {
        let mut scratch = vec![0u8; MEM_SIZE as usize];
        let state = AttachedDirState::new(specs, scratch.as_mut_ptr(), MEM_SIZE)
            .expect("AttachedDirState::new");
        Self { scratch, state }
    }

    /// Write `req` into fake guest memory at the shared block offset, fire the
    /// doorbell, then parse and return the three response fields.
    fn issue(&mut self, req: AttachedDirRequest) -> Resp {
        let req_off = ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_REQUEST_OFFSET;
        // SAFETY: req_off + size_of::<AttachedDirRequest>() ≤ 0xE0800 < MEM_SIZE.
        unsafe {
            let dst = self.scratch.as_mut_ptr().add(req_off) as *mut AttachedDirRequest;
            core::ptr::write_unaligned(dst, req);
        }
        self.state.handle_doorbell();
        // Read response fields individually (packed struct → addr_of + read_unaligned).
        let resp_off = ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_RESPONSE_OFFSET;
        unsafe {
            let base = self.scratch.as_ptr().add(resp_off);
            let error_u32 = (base.add(4) as *const u32).read_unaligned();
            let boh = (base.add(8) as *const u64).read_unaligned();
            let file_size = (base.add(16) as *const u64).read_unaligned();
            Resp {
                error: AttachedDirError::from_u32(error_u32),
                boh,
                file_size,
            }
        }
    }

    /// Read `len` bytes from the fake guest memory at `gpa` (post-OP_READ).
    fn guest_slice(&self, gpa: u64, len: usize) -> &[u8] {
        &self.scratch[gpa as usize..gpa as usize + len]
    }
}

// ── Request builders ─────────────────────────────────────────────────────────

fn req_open_dir(label: &str) -> AttachedDirRequest {
    let mut pb = [0u8; 256];
    let lb = label.as_bytes();
    pb[..lb.len()].copy_from_slice(lb);
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_OPEN_DIR,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle: 0,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: lb.len() as u16,
        _pad3: [0; 6],
        path_bytes: pb,
        _reserved: [0; 1744],
    }
}

fn req_open(dir_handle: u8, path: &str) -> AttachedDirRequest {
    let mut pb = [0u8; 256];
    let p = path.as_bytes();
    pb[..p.len()].copy_from_slice(p);
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_OPEN,
        _pad1: [0; 3],
        dir_handle,
        _pad2: [0; 3],
        file_handle: 0,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: p.len() as u16,
        _pad3: [0; 6],
        path_bytes: pb,
        _reserved: [0; 1744],
    }
}

fn req_read(file_handle: u32, offset: u64, len: u64, gpa: u64) -> AttachedDirRequest {
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_READ,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle,
        offset,
        len,
        guest_dst_gpa: gpa,
        path_len: 0,
        _pad3: [0; 6],
        path_bytes: [0; 256],
        _reserved: [0; 1744],
    }
}

fn req_close(file_handle: u32) -> AttachedDirRequest {
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_CLOSE,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: 0,
        _pad3: [0; 6],
        path_bytes: [0; 256],
        _reserved: [0; 1744],
    }
}

/// Build a request with a custom ABI version and op_kind, all other fields zero.
fn req_raw(abi_version: u32, op_kind: u8) -> AttachedDirRequest {
    AttachedDirRequest {
        abi_version,
        op_kind,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle: 0,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: 0,
        _pad3: [0; 6],
        path_bytes: [0; 256],
        _reserved: [0; 1744],
    }
}

/// Attach a single tempdir as label "data".
fn harness_with_dir(dir: &TempDir) -> Harness {
    Harness::new(&[AttachedDirSpec {
        label: "data".into(),
        host_path: dir.path().to_path_buf(),
    }])
}

/// Open the "data" dir and then open `path` within it. Returns the file handle.
fn open_file(h: &mut Harness, path: &str) -> u32 {
    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let r = h.issue(req_open(dir_h, path));
    assert_eq!(
        r.error,
        AttachedDirError::Ok,
        "open_file({path:?}) failed: {:?}",
        r.error
    );
    r.boh as u32
}

// ── Happy-path tests ─────────────────────────────────────────────────────────

#[test]
fn test_op_open_dir_happy() {
    let d = TempDir::new("open-dir");
    let mut h = harness_with_dir(&d);

    let r = h.issue(req_open_dir("data"));
    assert_eq!(r.error, AttachedDirError::Ok, "OP_OPEN_DIR should succeed");
    assert_eq!(r.boh, 0, "first attachment → dir_handle index 0");
    assert_eq!(r.file_size, 0, "file_size is 0 for OP_OPEN_DIR");
}

#[test]
fn test_op_open_happy_file_size() {
    let d = TempDir::new("open-fsize");
    let content = b"hello hyperflux";
    fs::write(d.path().join("f.txt"), content).unwrap();
    let mut h = harness_with_dir(&d);

    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let r = h.issue(req_open(dir_h, "/f.txt"));
    assert_eq!(r.error, AttachedDirError::Ok);
    assert_eq!(
        r.file_size,
        content.len() as u64,
        "file_size must match actual size"
    );
    h.issue(req_close(r.boh as u32));
}

#[test]
fn test_op_read_happy_byte_match() {
    let d = TempDir::new("read-byte");
    // 256 bytes 0..=255
    let content: Vec<u8> = (0u8..=255).collect();
    fs::write(d.path().join("seq.bin"), &content).unwrap();
    let mut h = harness_with_dir(&d);

    let fh = open_file(&mut h, "/seq.bin");
    let gpa = heap_start();

    let r = h.issue(req_read(fh, 0, 256, gpa));
    assert_eq!(r.error, AttachedDirError::Ok);
    assert_eq!(r.boh, 256, "should read all 256 bytes");
    assert_eq!(
        h.guest_slice(gpa, 256),
        content.as_slice(),
        "byte-exact match"
    );

    h.issue(req_close(fh));
}

#[test]
fn test_op_read_offset_read() {
    let d = TempDir::new("read-offset");
    fs::write(d.path().join("ab.bin"), b"abcdefgh").unwrap();
    let mut h = harness_with_dir(&d);

    let fh = open_file(&mut h, "/ab.bin");
    let gpa = heap_start();

    let r = h.issue(req_read(fh, 3, 3, gpa));
    assert_eq!(r.error, AttachedDirError::Ok);
    assert_eq!(r.boh, 3);
    assert_eq!(h.guest_slice(gpa, 3), b"def");

    h.issue(req_close(fh));
}

#[test]
fn test_op_read_eof_returns_zero() {
    let d = TempDir::new("read-eof");
    fs::write(d.path().join("s.bin"), b"ab").unwrap();
    let mut h = harness_with_dir(&d);

    let fh = open_file(&mut h, "/s.bin");
    let gpa = heap_start();

    // Read exactly to end
    let r1 = h.issue(req_read(fh, 0, 2, gpa));
    assert_eq!(r1.boh, 2);

    // Read at EOF offset
    let r2 = h.issue(req_read(fh, 2, 100, gpa));
    assert_eq!(r2.error, AttachedDirError::Ok);
    assert_eq!(r2.boh, 0, "pread at EOF should return 0 bytes");

    h.issue(req_close(fh));
}

#[test]
fn test_op_close_happy_invalidates_handle() {
    let d = TempDir::new("close-ok");
    fs::write(d.path().join("c.bin"), b"data").unwrap();
    let mut h = harness_with_dir(&d);

    let fh = open_file(&mut h, "/c.bin");

    let rc = h.issue(req_close(fh));
    assert_eq!(rc.error, AttachedDirError::Ok, "OP_CLOSE should succeed");

    // READ on closed handle → InvalidHandle
    let rr = h.issue(req_read(fh, 0, 4, heap_start()));
    assert_eq!(rr.error, AttachedDirError::InvalidHandle);

    // Double-close → InvalidHandle
    let rc2 = h.issue(req_close(fh));
    assert_eq!(rc2.error, AttachedDirError::InvalidHandle);
}

// ── Error-path tests ─────────────────────────────────────────────────────────

#[test]
fn test_not_found_missing_file() {
    let d = TempDir::new("not-found");
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;

    let r = h.issue(req_open(dir_h, "/no-such.bin"));
    assert_eq!(r.error, AttachedDirError::NotFound);
}

#[test]
fn test_label_not_found() {
    let d = TempDir::new("lbl-nf");
    let mut h = harness_with_dir(&d);

    let r = h.issue(req_open_dir("ghost"));
    assert_eq!(r.error, AttachedDirError::LabelNotFound);
}

#[test]
fn test_not_configured_empty_state() {
    // VM has zero attached directories.
    let mut h = Harness::new(&[]);
    let r = h.issue(req_open_dir("data"));
    assert_eq!(r.error, AttachedDirError::NotConfigured);
}

#[test]
fn test_invalid_op_kind_zero() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(ATTACHED_DIR_ABI_VERSION, 0)).error,
        AttachedDirError::InvalidOpKind
    );
}

#[test]
fn test_invalid_op_kind_five() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(ATTACHED_DIR_ABI_VERSION, 5)).error,
        AttachedDirError::InvalidOpKind
    );
}

#[test]
fn test_invalid_op_kind_255() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(ATTACHED_DIR_ABI_VERSION, 255)).error,
        AttachedDirError::InvalidOpKind
    );
}

#[test]
fn test_invalid_abi_version_mismatch() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(2, OP_OPEN_DIR)).error,
        AttachedDirError::InvalidArgument,
        "ABI mismatch → InvalidArgument"
    );
}

#[test]
fn test_invalid_abi_version_zero() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(0, OP_OPEN_DIR)).error,
        AttachedDirError::InvalidArgument
    );
}

#[test]
fn test_invalid_handle_on_read() {
    let d = TempDir::new("inv-rd");
    let mut h = harness_with_dir(&d);
    // Handle 42 was never allocated
    let r = h.issue(req_read(42, 0, 4, heap_start()));
    assert_eq!(r.error, AttachedDirError::InvalidHandle);
}

#[test]
fn test_invalid_handle_on_close() {
    let d = TempDir::new("inv-cl");
    let mut h = harness_with_dir(&d);
    let r = h.issue(req_close(99));
    assert_eq!(r.error, AttachedDirError::InvalidHandle);
}

#[test]
fn test_is_directory() {
    let d = TempDir::new("is-dir");
    fs::create_dir(d.path().join("subdir")).unwrap();
    let mut h = harness_with_dir(&d);

    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let r = h.issue(req_open(dir_h, "/subdir"));
    assert_eq!(
        r.error,
        AttachedDirError::IsDirectory,
        "OP_OPEN on a directory → IsDirectory"
    );
}

/// Attaches `inside`, which has a file and a directory next to it, `outside`.
fn harness_with_outside(d: &TempDir) -> (PathBuf, Harness, u8) {
    let (inside, outside) = (d.path().join("inside"), d.path().join("outside"));
    for directory in [&inside, &outside] {
        fs::create_dir(directory).unwrap();
        fs::write(directory.join("file"), directory.to_str().unwrap()).unwrap();
    }
    let mut h = Harness::new(&[AttachedDirSpec {
        label: "data".into(),
        host_path: inside.clone(),
    }]);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    (inside, h, dir_h)
}

#[test]
fn test_symlink_inside_the_directory_is_followed() {
    let d = TempDir::new("symlink-in");
    let (inside, mut h, dir_h) = harness_with_outside(&d);
    fs::create_dir(inside.join("sub")).unwrap();
    std::os::unix::fs::symlink("../file", inside.join("sub/link")).unwrap();
    std::os::unix::fs::symlink("sub", inside.join("sub-link")).unwrap();

    for path in ["/sub/link", "/sub-link/link"] {
        let r = h.issue(req_open(dir_h, path));
        assert_eq!(r.error, AttachedDirError::Ok, "{path}");
        assert_eq!(r.file_size, inside.to_str().unwrap().len() as u64);
    }
}

#[test]
fn test_symlink_out_of_the_directory_is_rejected() {
    let d = TempDir::new("symlink-out");
    let (inside, mut h, dir_h) = harness_with_outside(&d);
    let outside = d.path().join("outside");
    std::os::unix::fs::symlink("../outside/file", inside.join("relative")).unwrap();
    std::os::unix::fs::symlink(outside.join("file"), inside.join("absolute")).unwrap();
    std::os::unix::fs::symlink("../outside", inside.join("directory")).unwrap();
    std::os::unix::fs::symlink("loop", inside.join("loop")).unwrap();

    for path in ["/relative", "/absolute", "/directory/file", "/loop"] {
        let r = h.issue(req_open(dir_h, path));
        assert_eq!(r.error, AttachedDirError::SymlinkRejected, "{path}");
    }
}

#[test]
fn test_open_does_not_touch_what_is_not_a_file() {
    let d = TempDir::new("pipe");
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let _socket = std::os::unix::net::UnixListener::bind(d.path().join("socket")).unwrap();
    let pipe = d.path().join("pipe");
    let path = std::ffi::CString::new(pipe.to_str().unwrap()).unwrap();
    // SAFETY: `path` is a C string.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);

    // Waits until someone opens the pipe for reading.
    let to_pipe = pipe.clone();
    let writer = std::thread::spawn(move || drop(fs::File::options().write(true).open(to_pipe)));
    std::thread::sleep(std::time::Duration::from_millis(50));
    for path in ["/pipe", "/socket"] {
        let r = h.issue(req_open(dir_h, path));
        assert_eq!(r.error, AttachedDirError::PermissionDenied, "{path}");
    }
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(!writer.is_finished());
    fs::File::open(pipe).unwrap();
    writer.join().unwrap();
}

/// There, `/proc/self/mem` would be the memory of the process that runs the VMs.
#[test]
fn test_proc_is_out_of_reach() {
    let mut h = Harness::new(&[AttachedDirSpec {
        label: "all".into(),
        host_path: "/".into(),
    }]);
    let dir_h = h.issue(req_open_dir("all")).boh as u8;
    let own = format!("/proc/{}/mem", std::process::id());
    for path in ["/proc/self/mem", "/proc/self/maps", "/proc/version", &own] {
        let r = h.issue(req_open(dir_h, path));
        assert_eq!(r.error, AttachedDirError::PermissionDenied, "{path}");
    }
}

// ── Handle-table capacity ────────────────────────────────────────────────────

#[test]
fn test_handle_table_full_at_16() {
    let d = TempDir::new("tbl-full");
    fs::write(d.path().join("f.bin"), b"x").unwrap();
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;

    let mut handles = Vec::with_capacity(MAX_FILE_HANDLES_PER_VM);
    for i in 0..MAX_FILE_HANDLES_PER_VM {
        let r = h.issue(req_open(dir_h, "/f.bin"));
        assert_eq!(
            r.error,
            AttachedDirError::Ok,
            "open #{i} should succeed (slots 0..{MAX_FILE_HANDLES_PER_VM})"
        );
        handles.push(r.boh as u32);
    }
    // 17th open must fail
    let r17 = h.issue(req_open(dir_h, "/f.bin"));
    assert_eq!(
        r17.error,
        AttachedDirError::HandleTableFull,
        "17th open must return HandleTableFull"
    );
    // Clean up
    for fh in handles {
        h.issue(req_close(fh));
    }
}

#[test]
fn test_close_frees_slot() {
    let d = TempDir::new("free-slot");
    fs::write(d.path().join("g.bin"), b"y").unwrap();
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;

    // Fill all 16 slots
    let mut handles: Vec<u32> = (0..MAX_FILE_HANDLES_PER_VM)
        .map(|_| {
            let r = h.issue(req_open(dir_h, "/g.bin"));
            assert_eq!(r.error, AttachedDirError::Ok);
            r.boh as u32
        })
        .collect();

    // Table is full
    assert_eq!(
        h.issue(req_open(dir_h, "/g.bin")).error,
        AttachedDirError::HandleTableFull
    );

    // Release one slot
    let released = handles.swap_remove(4);
    assert_eq!(h.issue(req_close(released)).error, AttachedDirError::Ok);

    // Now one more open must succeed
    let re = h.issue(req_open(dir_h, "/g.bin"));
    assert_eq!(
        re.error,
        AttachedDirError::Ok,
        "re-open after free should succeed"
    );

    // Clean up all remaining handles
    for fh in handles {
        h.issue(req_close(fh));
    }
    h.issue(req_close(re.boh as u32));
}

// ── GPA boundary tests (full dispatch) ───────────────────────────────────────

/// Open "/f.bin" in a fresh harness for GPA tests.
fn gpa_harness_with_file() -> (TempDir, Harness, u32) {
    let d = TempDir::new("gpa");
    fs::write(d.path().join("f.bin"), b"data").unwrap();
    let mut h = harness_with_dir(&d);
    let fh = open_file(&mut h, "/f.bin");
    (d, h, fh)
}

#[test]
fn test_gpa_at_zero_rejected() {
    let (_d, mut h, fh) = gpa_harness_with_file();
    let r = h.issue(req_read(fh, 0, 4, 0));
    assert_eq!(
        r.error,
        AttachedDirError::InvalidGpa,
        "gpa=0 (control zone) → InvalidGpa"
    );
    h.issue(req_close(fh));
}

#[test]
fn test_gpa_at_heap_end_rejected() {
    let (_d, mut h, fh) = gpa_harness_with_file();
    // heap_end is the first byte OUTSIDE the heap (= net_region_base)
    let r = h.issue(req_read(fh, 0, 1, heap_end()));
    assert_eq!(
        r.error,
        AttachedDirError::InvalidGpa,
        "gpa=heap_end → InvalidGpa"
    );
    h.issue(req_close(fh));
}

#[test]
fn test_gpa_spanning_past_heap_end_rejected() {
    let (_d, mut h, fh) = gpa_harness_with_file();
    // gpa = heap_end - 1, len = 2 → gpa + len = heap_end + 1 → out of range
    let r = h.issue(req_read(fh, 0, 2, heap_end() - 1));
    assert_eq!(
        r.error,
        AttachedDirError::InvalidGpa,
        "range spanning past heap_end → InvalidGpa"
    );
    h.issue(req_close(fh));
}

#[test]
fn test_gpa_overflow_u64_rejected() {
    let (_d, mut h, fh) = gpa_harness_with_file();
    // gpa + len overflows u64
    let r = h.issue(req_read(fh, 0, 2, u64::MAX - 1));
    assert_eq!(
        r.error,
        AttachedDirError::InvalidGpa,
        "u64 overflow → InvalidGpa"
    );
    h.issue(req_close(fh));
}

#[test]
fn test_gpa_at_heap_end_minus_1_len_1_accepted() {
    // Sanity: the last valid byte of the heap should succeed.
    let d = TempDir::new("gpa-ok");
    // File must be at least 1 byte
    fs::write(d.path().join("ok.bin"), [42u8]).unwrap();
    let mut h = harness_with_dir(&d);
    let fh = open_file(&mut h, "/ok.bin");

    let gpa = heap_end() - 1;
    let r = h.issue(req_read(fh, 0, 1, gpa));
    assert_eq!(
        r.error,
        AttachedDirError::Ok,
        "last heap byte is a valid GPA"
    );
    assert_eq!(h.guest_slice(gpa, 1), &[42u8]);

    h.issue(req_close(fh));
}

// ── EMFILE skip (intentionally ignored) ─────────────────────────────────────

#[test]
#[ignore = "EMFILE requires exhausting process fd limit; not safe in shared CI"]
fn test_host_out_of_fds_ignored() {
    // To test: use setrlimit(RLIMIT_NOFILE, 1) in a child process, then try to
    // open a file through the subsystem; expect HostOutOfFds.
    // Skipped because manipulating fd limits affects the whole test process.
}
