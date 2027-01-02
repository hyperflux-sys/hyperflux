//! Host-side unit tests for the `attached_dir` subsystem.
//!
//! These complement the inline `#[cfg(test)]` block inside
//! `hyperflux-vmm/src/attached_dir.rs`, which already covers:
//! label/config grammar, GPA-function validity, errno mapping,
//! and empty-state construction smoke.
//!
//! This file adds tests that exercise the **full dispatch path** via
//! `AttachedDirState::handle_doorbell`: every operation, its errors, what paths can
//! reach, the limits of guest memory, and the table of open files.
//!
//! No real VM boot. All tests use fake "guest memory".

use std::fs;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use hyperflux_common::attached_dir::{
    ANY_DIR, ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_V1_CALL_ADDR, AttachedDirCall,
    AttachedDirError, CallState, FileKind, MAX_CHUNK_SIZE, MAX_FILE_HANDLES_PER_VM, MAX_PATH_LEN,
    MIN_LIST_LEN, NO_HANDLE, OP_FSTAT, OP_LIST, OP_LSTAT, OP_OPEN, OP_OPEN_DIR, OP_OPEN_LIST,
    OP_RESOLVE, OP_STAT,
};
use hyperflux_vmm::{AttachedDirSpec, HostCall, OnFixedCore};

mod common;
use common::attached_dir::{
    CALL_ADDR, Harness, MEM_SIZE, Request, Resp, TempDir, allow_many_files, heap_end, heap_start,
    req_close, req_open, req_open_dir, req_path, req_read,
};

/// Build a request with a custom ABI version and op_kind, all other fields zero.
fn req_raw(abi_version: u32, op_kind: u8) -> Request {
    let mut request = Request::new(op_kind);
    request.abi_version = abi_version;
    request
}

/// A request for a path that starts with the label. If the operation returns data, it goes to
/// the start of the heap.
fn req_any_path(op_kind: u8, path: &str) -> Request {
    let mut request = req_path(op_kind, ANY_DIR, path);
    request.buffer = heap_start();
    request.len = 4096;
    request
}

/// Attach a single tempdir as label "data".
fn harness_with_dir(dir: &TempDir) -> Harness {
    Harness::with_dir("data", dir)
}

impl Harness {
    /// Like `issue`, for a path that starts with the label.
    fn issue_path(&mut self, op_kind: u8, path: &str) -> Resp {
        self.issue(req_any_path(op_kind, path))
    }

    /// The kind of `path`, or the error.
    fn kind(&mut self, op_kind: u8, path: &str) -> Result<FileKind, AttachedDirError> {
        let response = self.call(req_any_path(op_kind, path));
        match AttachedDirError::from_u32(response.error) {
            AttachedDirError::Ok => Ok(FileKind::from_u8(response.kind)),
            error => Err(error),
        }
    }

    /// The entries of `path`, read with a buffer of `len` bytes, sorted by name.
    fn list(&mut self, path: &str, len: usize) -> Vec<(FileKind, String)> {
        let mut request = req_any_path(OP_OPEN_LIST, path);
        request.len = len as u32;
        let mut entries = Vec::new();
        loop {
            let read = self.issue(request);
            assert_eq!(read.error, AttachedDirError::Ok, "{path}");
            assert!(read.len <= len as u64);
            let mut rest = self.guest_slice(heap_start(), read.len as usize);
            while let [kind, len_low, len_high, after @ ..] = rest {
                let (name, after) =
                    after.split_at(u16::from_le_bytes([*len_low, *len_high]) as usize);
                entries.push((
                    FileKind::from_u8(*kind),
                    String::from_utf8(name.to_vec()).unwrap(),
                ));
                rest = after;
            }
            assert!(rest.is_empty());
            request = req_read(read.handle, 0, len as u64, heap_start());
            request.op_kind = OP_LIST;
            if read.at_end {
                assert_eq!(read.handle, NO_HANDLE);
                break;
            }
        }
        entries.sort_by(|a, b| a.1.cmp(&b.1));
        entries
    }

    fn resolve(&mut self, path: &str) -> Result<String, AttachedDirError> {
        let response = self.issue_path(OP_RESOLVE, path);
        match response.error {
            AttachedDirError::Ok => {
                let resolved = self.guest_slice(heap_start(), response.len as usize);
                Ok(String::from_utf8(resolved.to_vec()).unwrap())
            }
            error => Err(error),
        }
    }
}

/// Open the "data" dir and then open `path` within it. Returns the file handle.
fn open_file(h: &mut Harness, path: &str) -> u32 {
    let dir_h = h.issue(req_open_dir("data")).handle as u8;
    let r = h.issue(req_open(dir_h, path));
    assert_eq!(
        r.error,
        AttachedDirError::Ok,
        "open_file({path:?}) failed: {:?}",
        r.error
    );
    r.handle
}

// ── Happy-path tests ─────────────────────────────────────────────────────────

#[test]
fn test_op_open_dir_happy() {
    let d = TempDir::new("open-dir");
    let mut h = harness_with_dir(&d);

    let r = h.issue(req_open_dir("data"));
    assert_eq!(r.error, AttachedDirError::Ok, "OP_OPEN_DIR should succeed");
    assert_eq!(r.handle, 0, "first attachment → dir_handle index 0");
    assert_eq!(r.file_size, 0, "file_size is 0 for OP_OPEN_DIR");
}

#[test]
fn test_op_open_happy_file_size() {
    let d = TempDir::new("open-fsize");
    let content = b"hello hyperflux";
    fs::write(d.path().join("f.txt"), content).unwrap();
    let mut h = harness_with_dir(&d);

    let dir_h = h.issue(req_open_dir("data")).handle as u8;
    let r = h.issue(req_open(dir_h, "/f.txt"));
    assert_eq!(r.error, AttachedDirError::Ok);
    assert_eq!(
        r.file_size,
        content.len() as u64,
        "file_size must match actual size"
    );
    h.issue(req_close(r.handle));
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
    assert_eq!(r.len, 256, "should read all 256 bytes");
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
    assert_eq!(r.len, 3);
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
    assert_eq!(r1.len, 2);

    // Read at EOF offset
    let r2 = h.issue(req_read(fh, 2, 100, gpa));
    assert_eq!(r2.error, AttachedDirError::Ok);
    assert_eq!(r2.len, 0, "pread at EOF should return 0 bytes");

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

    // To close what is not open does nothing.
    for handle in [fh, 99, NO_HANDLE] {
        assert_eq!(h.issue(req_close(handle)).error, AttachedDirError::Ok);
    }
}

// ── Error-path tests ─────────────────────────────────────────────────────────

#[test]
fn test_not_found_missing_file() {
    let d = TempDir::new("not-found");
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).handle as u8;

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
fn test_invalid_op_kind_after_the_last() {
    let mut h = Harness::new(&[]);
    assert_eq!(
        h.issue(req_raw(ATTACHED_DIR_ABI_VERSION, OP_RESOLVE + 1))
            .error,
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
        h.issue(req_raw(ATTACHED_DIR_ABI_VERSION + 1, OP_OPEN_DIR))
            .error,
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
fn test_is_directory() {
    let d = TempDir::new("is-dir");
    fs::create_dir(d.path().join("subdir")).unwrap();
    let mut h = harness_with_dir(&d);

    let dir_h = h.issue(req_open_dir("data")).handle as u8;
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
    let dir_h = h.issue(req_open_dir("data")).handle as u8;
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
        let expected = match path {
            "/loop" => AttachedDirError::SymlinkRejected,
            _ => AttachedDirError::OutsideDirectory,
        };
        assert_eq!(r.error, expected, "{path}");
    }
}

#[test]
fn test_open_does_not_touch_what_is_not_a_file() {
    let d = TempDir::new("pipe");
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).handle as u8;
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
    let dir_h = h.issue(req_open_dir("all")).handle as u8;
    let own = format!("/proc/{}/mem", std::process::id());
    for path in ["/proc/self/mem", "/proc/self/maps", "/proc/version", &own] {
        let r = h.issue(req_open(dir_h, path));
        assert_eq!(r.error, AttachedDirError::PermissionDenied, "{path}");
    }
    for op_kind in [OP_STAT, OP_LSTAT, OP_OPEN_LIST, OP_RESOLVE] {
        let r = h.issue_path(op_kind, "/all/proc/self");
        assert_eq!(r.error, AttachedDirError::PermissionDenied, "{op_kind}");
    }
}

// ── Paths ────────────────────────────────────────────────────────────────────

#[test]
fn test_paths_cannot_leave_the_directory() {
    let d = TempDir::new("dotdot");
    let (inside, mut h, dir_h) = harness_with_outside(&d);
    fs::create_dir(inside.join("sub")).unwrap();

    for (path, error) in [
        ("/sub/../file", AttachedDirError::Ok),
        ("/../outside/file", AttachedDirError::OutsideDirectory),
        ("/../inside/file", AttachedDirError::OutsideDirectory),
        (
            "/sub/../../outside/file",
            AttachedDirError::OutsideDirectory,
        ),
        ("//sub//.././file", AttachedDirError::Ok),
        ("file", AttachedDirError::InvalidPath),
        ("", AttachedDirError::InvalidPath),
        ("/fi\0le", AttachedDirError::InvalidPath),
        ("/file/", AttachedDirError::NotDirectory),
        ("/file/more", AttachedDirError::NotDirectory),
        ("/", AttachedDirError::IsDirectory),
    ] {
        assert_eq!(h.issue(req_open(dir_h, path)).error, error, "{path:?}");
    }
    for op_kind in [OP_STAT, OP_LSTAT, OP_OPEN_LIST, OP_RESOLVE] {
        assert_eq!(
            h.issue_path(op_kind, "/data/../outside").error,
            AttachedDirError::OutsideDirectory
        );
    }
}

#[test]
fn test_paths_can_have_any_name() {
    let d = TempDir::new("names");
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).handle as u8;
    let long = "n".repeat(255);
    for name in [
        "with space",
        "naïve.txt",
        "[slug].tsx",
        "line\nbreak",
        "@types",
        &long,
    ] {
        fs::write(d.path().join(name), name).unwrap();
        let r = h.issue(req_open(dir_h, &format!("/{name}")));
        assert_eq!(r.error, AttachedDirError::Ok, "{name}");
        assert_eq!(r.file_size, name.len() as u64);
    }
    let r = h.issue(req_open(dir_h, &format!("/{long}n")));
    assert_eq!(r.error, AttachedDirError::PathTooLong);
}

#[test]
fn test_paths_that_start_with_the_label() {
    let (d, other) = (TempDir::new("label-a"), TempDir::new("label-b"));
    fs::write(d.path().join("file"), b"12345").unwrap();
    let spec = |label: &str, dir: &TempDir| AttachedDirSpec {
        label: label.into(),
        host_path: dir.path().to_path_buf(),
    };
    let mut h = Harness::new(&[spec("data", &d), spec("other", &other)]);

    for path in [
        "/data/file",
        "//data//file",
        "/./data/./file",
        "/../data/file",
        "data/file",
        "../data/file",
    ] {
        let r = h.issue_path(OP_OPEN, path);
        assert_eq!((r.error, r.file_size), (AttachedDirError::Ok, 5), "{path}");
    }
    for path in ["/other/file", "/dat/file", "/nothing", "/data/nothing"] {
        assert_eq!(
            h.issue_path(OP_OPEN, path).error,
            AttachedDirError::NotFound
        );
    }
    for path in ["/", ".", "/data", "data", "/data/", "/other/."] {
        assert_eq!(
            h.issue_path(OP_OPEN, path).error,
            AttachedDirError::IsDirectory
        );
        assert_eq!(h.kind(OP_STAT, path), Ok(FileKind::Directory));
    }
    assert_eq!(
        h.list("/", MIN_LIST_LEN),
        [
            (FileKind::Directory, "data".into()),
            (FileKind::Directory, "other".into())
        ]
    );
}

// ── OP_STAT, OP_LSTAT, OP_FSTAT, OP_LIST, OP_RESOLVE ─────────────────────────

/// `data` with `file`, `dir/deep`, `pipe`, and links to each of these and to
/// nothing.
fn harness_with_each_kind(d: &TempDir) -> Harness {
    fs::write(d.path().join("file"), b"12345").unwrap();
    fs::create_dir(d.path().join("dir")).unwrap();
    fs::write(d.path().join("dir/deep"), b"").unwrap();
    let pipe = std::ffi::CString::new(d.path().join("pipe").to_str().unwrap()).unwrap();
    // SAFETY: `pipe` is a C string.
    assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);
    for target in ["file", "dir", "pipe", "nothing"] {
        std::os::unix::fs::symlink(target, d.path().join(format!("to-{target}"))).unwrap();
    }
    harness_with_dir(d)
}

#[test]
fn test_stat() {
    let d = TempDir::new("stat");
    let mut h = harness_with_each_kind(&d);
    for (path, followed, itself) in [
        ("file", Ok(FileKind::File), FileKind::File),
        ("dir", Ok(FileKind::Directory), FileKind::Directory),
        ("dir/deep", Ok(FileKind::File), FileKind::File),
        ("pipe", Ok(FileKind::Other), FileKind::Other),
        ("to-file", Ok(FileKind::File), FileKind::Symlink),
        ("to-dir", Ok(FileKind::Directory), FileKind::Symlink),
        ("to-dir/deep", Ok(FileKind::File), FileKind::File),
        ("to-pipe", Ok(FileKind::Other), FileKind::Symlink),
        (
            "to-nothing",
            Err(AttachedDirError::NotFound),
            FileKind::Symlink,
        ),
    ] {
        let path = format!("/data/{path}");
        assert_eq!(h.kind(OP_STAT, &path), followed, "{path}");
        assert_eq!(h.kind(OP_LSTAT, &path), Ok(itself), "{path}");
    }
}

#[test]
fn test_size_and_time_of_an_open_file_are_current() {
    let d = TempDir::new("fstat");
    let mut h = harness_with_each_kind(&d);
    let file = fs::File::options()
        .write(true)
        .open(d.path().join("file"))
        .unwrap();
    let set = |size, time| {
        file.set_len(size).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_nanos(time))
            .unwrap();
    };

    set(7, 1_700_000_000_123_456_789);
    let opened = h.call(req_path(OP_OPEN, ANY_DIR, "/data/to-file"));
    assert_eq!(opened.file_size, 7);
    assert_eq!(opened.modified_ns, 1_700_000_000_123_456_789);

    set(9, 5);
    let mut request = Request::new(OP_FSTAT);
    request.file_handle = opened.handle;
    let now = h.call(request);
    assert_eq!(FileKind::from_u8(now.kind), FileKind::File);
    assert_eq!((now.file_size, now.modified_ns), (9, 5));
}

#[test]
fn test_list() {
    let d = TempDir::new("list");
    let mut h = harness_with_each_kind(&d);
    assert_eq!(
        h.list("/data", 4096),
        [
            (FileKind::Directory, "dir"),
            (FileKind::File, "file"),
            (FileKind::Other, "pipe"),
            (FileKind::Symlink, "to-dir"),
            (FileKind::Symlink, "to-file"),
            (FileKind::Symlink, "to-nothing"),
            (FileKind::Symlink, "to-pipe"),
        ]
        .map(|(kind, name)| (kind, name.to_string()))
    );
    assert_eq!(h.list("/data/to-dir", 4096).len(), 1);
    fs::create_dir(d.path().join("empty")).unwrap();
    assert_eq!(h.list("/data/empty", 4096), []);

    let file = h.issue_path(OP_OPEN_LIST, "/data/file");
    assert_eq!(file.error, AttachedDirError::NotDirectory);
}

#[test]
fn test_list_in_many_steps() {
    let d = TempDir::new("list-many");
    // Names of up to the maximum length, more than the host returns at once.
    let mut names: Vec<_> = (0..3000)
        .map(|i| format!("{i:04}{}", "x".repeat(i % 252)))
        .collect();
    for name in &names {
        fs::write(d.path().join(name), b"").unwrap();
    }
    names.sort();
    let mut h = harness_with_dir(&d);
    for len in [MIN_LIST_LEN, 1000, 1 << 20] {
        let listed = h.list("/data", len);
        assert!(listed.iter().map(|(_, name)| name).eq(&names), "{len}");
    }
}

#[test]
fn test_list_checks_its_arguments() {
    let d = TempDir::new("list-args");
    let mut h = harness_with_each_kind(&d);
    // Too many entries for the smallest buffer.
    for number in 0..3 {
        fs::write(d.path().join(format!("{number}").repeat(200)), b"").unwrap();
    }
    let len = MIN_LIST_LEN as u64;
    let mut request = req_any_path(OP_OPEN_LIST, "/data");
    request.len = len as u32 - 1;
    assert_eq!(
        h.issue(request.clone()).error,
        AttachedDirError::BufferTooSmall
    );
    request.len = len as u32;
    let directory = h.issue(request);
    assert!(!directory.at_end);
    let directory = directory.handle;
    let file = h.issue_path(OP_OPEN, "/data/file").handle;
    for (handle, len, gpa, error) in [
        (
            directory,
            len - 1,
            heap_start(),
            AttachedDirError::BufferTooSmall,
        ),
        (
            directory,
            len,
            heap_start() - 1,
            AttachedDirError::InvalidGpa,
        ),
        (directory, len, heap_end() - 1, AttachedDirError::InvalidGpa),
        (file, len, heap_start(), AttachedDirError::NotDirectory),
        (99, len, heap_start(), AttachedDirError::InvalidHandle),
    ] {
        let mut request = req_read(handle, 0, len, gpa);
        request.op_kind = OP_LIST;
        assert_eq!(h.issue(request).error, error);
    }
    let read = h.issue(req_read(directory, 0, 1, heap_start()));
    assert_eq!(read.error, AttachedDirError::IsDirectory);
}

#[test]
fn test_resolve() {
    let d = TempDir::new("resolve");
    let mut h = harness_with_each_kind(&d);
    // What the kernel adds to the path of a file that is gone.
    fs::write(d.path().join("here (deleted)"), "").unwrap();
    for (path, resolved) in [
        ("/", Ok("/")),
        ("/data/here (deleted)", Ok("/data/here (deleted)")),
        ("/..", Ok("/")),
        ("/data", Ok("/data")),
        ("/data/.", Ok("/data")),
        ("//data//to-file", Ok("/data/file")),
        ("/data/to-dir/../to-dir/deep", Ok("/data/dir/deep")),
        ("/data/dir/", Ok("/data/dir")),
        ("/data/to-nothing", Err(AttachedDirError::NotFound)),
        ("/nothing", Err(AttachedDirError::NotFound)),
    ] {
        assert_eq!(h.resolve(path), resolved.map(String::from), "{path}");
    }
}

// ── The doorbell ─────────────────────────────────────────────────────────────

/// Such a guest would take the zeros at the place of the error for success.
#[test]
fn test_guests_of_old_abi_versions_get_an_error() {
    let d = TempDir::new("old-abi");
    for version in 1..=3u32 {
        let mut h = harness_with_dir(&d);
        let (call, doorbell) = match version {
            1 => (ATTACHED_DIR_V1_CALL_ADDR, vec![0]),
            // These have it on a stack, and only a multiple of 8.
            _ => (0x3008, 0x3008u32.to_le_bytes().to_vec()),
        };
        h.scratch.write_at(call, &version.to_le_bytes()).unwrap();
        h.scratch.write_at(call + 4, &[OP_OPEN_DIR]).unwrap();
        h.state.handle_doorbell(&doorbell, &mut OnFixedCore);
        assert_eq!(
            h.guest_slice(call + 2048 + 4, 4),
            (AttachedDirError::InvalidArgument as u32).to_le_bytes(),
            "version {version}"
        );
    }
}

#[test]
fn test_what_cannot_be_a_call_is_ignored() {
    let d = TempDir::new("no-call");
    let mut h = harness_with_dir(&d);
    let version = ATTACHED_DIR_ABI_VERSION.to_le_bytes();
    let misplaced = CALL_ADDR + 8;
    h.scratch.write_at(misplaced, &version).unwrap();
    for address in [
        MEM_SIZE as u32 - size_of::<AttachedDirCall>() as u32 + 1,
        MEM_SIZE as u32,
        u32::MAX,
        misplaced as u32,
    ] {
        h.state
            .handle_doorbell(&address.to_le_bytes(), &mut OnFixedCore);
    }
    assert!(
        h.guest_slice(misplaced + 4, 4096)
            .iter()
            .all(|&byte| byte == 0)
    );
}

#[test]
fn test_path_has_to_be_in_guest_memory() {
    let d = TempDir::new("path-address");
    let mut h = harness_with_dir(&d);
    let mut request = Request::new(OP_STAT);
    request.dir_handle = ANY_DIR;
    for (address, len, error) in [
        (MEM_SIZE - 4, 5, AttachedDirError::InvalidGpa),
        (u64::MAX - 1, 5, AttachedDirError::InvalidGpa),
        (
            0x2000,
            MAX_PATH_LEN as u16 + 1,
            AttachedDirError::PathTooLong,
        ),
        (0x2000, 0, AttachedDirError::InvalidPath),
        (MEM_SIZE - 5, 5, AttachedDirError::NotFound),
    ] {
        (*request).path = address;
        request.path_len = len;
        assert_eq!(h.issue(request.clone()).error, error, "{address:#x} {len}");
    }
}

// ── Calls that take long ─────────────────────────────────────────────────────

/// Counts how often the vCPU could lose its core.
struct Steps {
    count: usize,
    /// After this many, the VM shuts down.
    until_shutdown: usize,
}

impl HostCall for Steps {
    fn step(&mut self) -> io::Result<()> {
        self.count += 1;
        if self.count <= self.until_shutdown {
            return Ok(());
        }
        assert_eq!(self.count, self.until_shutdown + 1, "the call has to end");
        Err(io::Error::other("the VM shuts down"))
    }
}

/// A file whose data the host has to read from the disk.
fn write_cold_file(path: &Path, content: &[u8]) {
    fs::write(path, content).unwrap();
    let file = fs::File::open(path).unwrap();
    file.sync_all().unwrap();
    // SAFETY: the call uses no memory.
    unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
}

#[test]
fn test_a_read_does_not_wait_for_the_disk() {
    let d = TempDir::new("cold-read");
    let content: Vec<u8> = (0..1_000_003u32).flat_map(u32::to_le_bytes).collect();
    write_cold_file(&d.path().join("f.bin"), &content);
    let mut h = harness_with_dir(&d);
    let file = h.issue_path(OP_OPEN, "/data/f.bin").handle;

    let whole = |offset: usize| {
        let len = content.len() as u64 + 1;
        req_read(file, offset as u64, len, heap_start())
    };
    let read = h.ring(whole(4097), &mut OnFixedCore);
    assert_eq!(
        CallState::from_u8(read.state),
        CallState::Pending,
        "the file was in memory"
    );
    let read = Resp::from(h.finished());
    assert_eq!(read.error, AttachedDirError::Ok);
    assert_eq!(read.len as usize, content.len() - 4097);
    assert!(h.guest_slice(heap_start(), read.len as usize) == &content[4097..]);

    // Now it is in memory, except for the start, and a call is answered at once.
    assert_eq!(h.issue(req_read(file, 0, 1, heap_start())).len, 1);
    let request = whole(0);
    let mut steps = Steps {
        count: 0,
        until_shutdown: usize::MAX,
    };
    let read = h.ring(request.clone(), &mut steps);
    assert_eq!(CallState::from_u8(read.state), CallState::Done);
    assert_eq!(read.len as usize, content.len());
    assert!(steps.count > 1, "{} steps", steps.count);

    for until_shutdown in 0..steps.count {
        let mut steps = Steps {
            count: 0,
            until_shutdown,
        };
        let read = Resp::from(h.ring(request.clone(), &mut steps));
        assert_eq!(read.error, AttachedDirError::HostIoError);
    }
}

/// What is in the memory of the host needs no other thread. Otherwise the many small calls of
/// a program would each cost the time that it takes to wake one.
#[test]
fn test_what_is_in_memory_is_answered_at_once() {
    let d = TempDir::new("warm");
    fs::write(d.path().join("f.bin"), b"content").unwrap();
    // SAFETY: zero is valid for every field, and the call only writes to it.
    let filesystem = unsafe {
        let mut filesystem: libc::statfs = std::mem::zeroed();
        let dir = fs::File::open(d.path()).unwrap();
        assert_eq!(libc::fstatfs(dir.as_raw_fd(), &mut filesystem), 0);
        filesystem
    };
    if ![
        libc::EXT4_SUPER_MAGIC,
        libc::XFS_SUPER_MAGIC,
        libc::TMPFS_MAGIC,
    ]
    .contains(&filesystem.f_type)
    {
        eprintln!(
            "SKIP: {} is on another kind of filesystem",
            d.path().display()
        );
        return;
    }
    let mut h = harness_with_dir(&d);
    let mut at_once = |request| {
        let response = h.ring(request, &mut OnFixedCore);
        assert_eq!(CallState::from_u8(response.state), CallState::Done);
        let response = Resp::from(response);
        assert_eq!(response.error, AttachedDirError::Ok);
        response
    };
    at_once(req_any_path(OP_STAT, "/data/f.bin"));
    at_once(req_any_path(OP_RESOLVE, "/data/f.bin"));
    let file = at_once(req_any_path(OP_OPEN, "/data/f.bin"));
    assert_eq!((file.len, file.at_end), (7, true));
    let file = file.handle;
    assert_eq!(at_once(req_read(file, 0, 100, heap_start())).len, 7);
    assert_eq!(at_once(req_read(file, 7, 100, heap_start())).len, 0);
    at_once(req_close(file));
}

/// A small file comes as a whole with its handle.
#[test]
fn test_open_brings_the_content() {
    const CAPACITY: u64 = 4096;
    let d = TempDir::new("open-content");
    let content: Vec<u8> = (0..=CAPACITY).map(|i| (i % 251) as u8).collect();
    for size in [0, 1, CAPACITY, CAPACITY + 1] {
        fs::write(d.path().join(size.to_string()), &content[..size as usize]).unwrap();
    }
    let mut h = harness_with_dir(&d);
    let mut open = |size: u64, capacity: u64| {
        h.scratch
            .write_at(heap_start(), &[0xff; CAPACITY as usize + 1])
            .unwrap();
        let mut request = req_any_path(OP_OPEN, &format!("/data/{size}"));
        request.len = capacity as u32;
        let opened = h.issue(request);
        assert_eq!(opened.error, AttachedDirError::Ok);
        assert_eq!(opened.file_size, size);
        let buffer = h.guest_slice(heap_start(), content.len());
        let (data, rest) = buffer.split_at(opened.len as usize);
        assert!(data == &content[..data.len()] && rest.iter().all(|&byte| byte == 0xff));
        // The file is open in any case.
        let all = h.issue(req_read(opened.handle, 0, size + 1, heap_start()));
        assert_eq!((all.len, all.at_end), (size, true));
        (opened.len, opened.at_end)
    };
    for size in [0, 1, CAPACITY] {
        assert_eq!(open(size, CAPACITY), (size, true), "{size}");
    }
    assert_eq!(open(CAPACITY + 1, CAPACITY), (0, false));
    assert_eq!(open(1, 0), (0, false));
}

/// Also if the disk is slow: the guest does not have to ask twice.
#[test]
fn test_open_waits_for_the_content() {
    let d = TempDir::new("open-cold");
    write_cold_file(&d.path().join("f.bin"), b"content");
    let mut h = harness_with_dir(&d);
    let opened = h.ring(req_any_path(OP_OPEN, "/data/f.bin"), &mut OnFixedCore);
    assert_eq!(
        CallState::from_u8(opened.state),
        CallState::Pending,
        "the file was in memory"
    );
    let opened = Resp::from(h.finished());
    assert_eq!((opened.len, opened.at_end), (7, true));
    assert_eq!(h.guest_slice(heap_start(), 7), b"content");
}

/// A guest that asks for a piece of the file also learns that it is the last one.
#[test]
fn test_read_tells_where_the_file_ends() {
    let (d, mut h, file) = gpa_harness_with_file();
    let path = d.path().join("f.bin");
    let size = fs::metadata(&path).unwrap().len();
    let mut read = |offset, len| {
        let read = h.issue(req_read(file, offset, len, heap_start()));
        (read.len, read.at_end)
    };
    assert_eq!(read(0, size + 1), (size, true));
    assert_eq!(read(0, size - 1), (size - 1, false));
    assert_eq!(read(size, 1), (0, true));
    assert_eq!(read(u64::MAX, 1), (0, true));
    // Filesystems that are not local may take long to say it.
    let whole = read(0, size);
    assert_eq!(whole.0, size);

    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"more")
        .unwrap();
    assert_eq!(read(size, 100), (4, true));
}

#[test]
fn test_every_call_can_close_files() {
    let d = TempDir::new("close-along");
    fs::write(d.path().join("f"), b"x").unwrap();
    let mut h = harness_with_dir(&d);
    let is_open = |h: &mut Harness, handle| {
        let read = h.issue(req_read(handle, 0, 1, heap_start()));
        read.error == AttachedDirError::Ok
    };
    let files: [u32; 4] = std::array::from_fn(|_| h.issue_path(OP_OPEN, "/data/f").handle);
    assert!(files.into_iter().all(|file| is_open(&mut h, file)));

    let mut request = req_any_path(OP_STAT, "/data/f");
    request.close[1..3].copy_from_slice(&files[..2]);
    assert_eq!(h.issue(request).error, AttachedDirError::Ok);
    assert_eq!(
        files.map(|file| is_open(&mut h, file)),
        [false, false, true, true]
    );

    // Even if the call itself fails.
    let mut request = req_any_path(OP_OPEN, "/data/missing");
    request.close[3] = files[2];
    assert_eq!(h.issue(request).error, AttachedDirError::NotFound);
    assert!(!is_open(&mut h, files[2]));

    // A guest of another version may mean something else with this field.
    let mut request = req_any_path(OP_STAT, "/data/f");
    request.abi_version -= 1;
    request.close[0] = files[3];
    assert_eq!(h.issue(request).error, AttachedDirError::InvalidArgument);
    assert!(is_open(&mut h, files[3]));
}

/// The kernel does not say whether a read of such a file would wait.
#[test]
fn test_reads_a_file_that_is_not_in_the_page_cache() {
    let directory = Path::new("/sys/kernel/security");
    let Ok(content) = fs::read(directory.join("lsm")) else {
        eprintln!("SKIP: this machine has no {}", directory.display());
        return;
    };
    let mut h = Harness::new(&[AttachedDirSpec {
        label: "data".into(),
        host_path: directory.into(),
    }]);
    let opened = h.issue_path(OP_OPEN, "/data/lsm");
    let read = h.issue(req_read(opened.handle, 0, 4096, heap_start()));
    for response in [opened, read] {
        assert_eq!(response.error, AttachedDirError::Ok);
        assert!(response.at_end);
        assert_eq!(h.guest_slice(heap_start(), response.len as usize), content);
    }
}

#[test]
fn test_read_checks_its_length() {
    let (_d, mut h, file) = gpa_harness_with_file();
    let too_long = req_read(file, 0, MAX_CHUNK_SIZE as u64 + 1, heap_start());
    assert_eq!(h.issue(too_long).error, AttachedDirError::InvalidArgument);
    assert_eq!(h.issue(req_read(file, 0, 0, heap_start())).len, 0);
}

// ── Handle-table capacity ────────────────────────────────────────────────────

#[test]
fn test_handle_table_full() {
    allow_many_files();
    let d = TempDir::new("tbl-full");
    fs::write(d.path().join("f.bin"), b"x").unwrap();
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).handle as u8;

    let mut handles = Vec::with_capacity(MAX_FILE_HANDLES_PER_VM);
    for i in 0..MAX_FILE_HANDLES_PER_VM {
        let r = h.issue(req_open(dir_h, "/f.bin"));
        assert_eq!(
            r.error,
            AttachedDirError::Ok,
            "open #{i} should succeed (slots 0..{MAX_FILE_HANDLES_PER_VM})"
        );
        handles.push(r.handle);
    }
    let one_more = h.issue(req_open(dir_h, "/f.bin"));
    assert_eq!(
        one_more.error,
        AttachedDirError::HandleTableFull,
        "one more open must return HandleTableFull"
    );
    // Clean up
    for fh in handles {
        h.issue(req_close(fh));
    }
}

#[test]
fn test_close_frees_slot() {
    allow_many_files();
    let d = TempDir::new("free-slot");
    fs::write(d.path().join("g.bin"), b"y").unwrap();
    let mut h = harness_with_dir(&d);
    let dir_h = h.issue(req_open_dir("data")).handle as u8;

    // Fill all slots
    let mut handles: Vec<u32> = (0..MAX_FILE_HANDLES_PER_VM)
        .map(|_| {
            let r = h.issue(req_open(dir_h, "/g.bin"));
            assert_eq!(r.error, AttachedDirError::Ok);
            r.handle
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
    h.issue(req_close(re.handle));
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
