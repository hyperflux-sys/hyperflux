//! Files. `hyperflux-vmm/tests/fluxos_std.rs` makes them: see `make_files` there.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, UNIX_EPOCH};

// `what_files_cannot_do` checks what a program sees that accepts these.
hyperflux_fluxos::accept_unsupported!(
    fluxos_unsupported_fs_accessed,
    fluxos_unsupported_fs_created,
    fluxos_unsupported_fs_lock,
    fluxos_unsupported_fs_read_link,
    fluxos_unsupported_fs_try_clone,
);

const BIG_SIZE: u64 = (20 << 20) + 123;

fn big_byte(position: u64) -> u8 {
    (position % 251) as u8
}

fn kind_of<T: std::fmt::Debug>(result: std::io::Result<T>) -> ErrorKind {
    result.unwrap_err().kind()
}

pub fn reading() {
    assert_eq!(
        fs::read_to_string("/files/hello").unwrap(),
        "hello\nworld\n"
    );
    assert_eq!(fs::read_to_string("files/hello").unwrap(), "hello\nworld\n");
    assert_eq!(fs::read("/files/empty").unwrap(), b"");
    assert_eq!(fs::read("/other/hello").unwrap(), b"other");

    let lines = BufReader::new(File::open("/files/hello").unwrap()).lines();
    let lines: Vec<String> = lines.map(Result::unwrap).collect();
    assert_eq!(lines, ["hello", "world"]);

    // More than FluxOS reads in one step.
    let big = fs::read("/files/big").unwrap();
    assert_eq!(big.len() as u64, BIG_SIZE);
    assert!((0..).zip(&big).all(|(i, &byte)| byte == big_byte(i)));
}

pub fn seeking() {
    let mut file = File::open("/files/big").unwrap();
    // On the stack, in static memory, and nowhere.
    let mut buffer = [0; 1000];
    static STATIC: std::sync::Mutex<[u8; 10]> = std::sync::Mutex::new([0; 10]);
    let mut fixed = STATIC.lock().unwrap();

    file.seek(SeekFrom::Start(5_000_000)).unwrap();
    file.read_exact(&mut buffer).unwrap();
    assert!((5_000_000..).zip(&buffer).all(|(i, &b)| b == big_byte(i)));
    file.read_exact(&mut *fixed).unwrap();
    assert!((5_001_000..).zip(&*fixed).all(|(i, &b)| b == big_byte(i)));
    assert_eq!(file.stream_position().unwrap(), 5_001_010);
    assert_eq!(file.read(&mut []).unwrap(), 0);

    assert_eq!(file.seek(SeekFrom::End(-3)).unwrap(), BIG_SIZE - 3);
    assert_eq!(file.read(&mut buffer).unwrap(), 3);
    assert_eq!(file.read(&mut buffer).unwrap(), 0);
    assert_eq!(file.seek(SeekFrom::Current(10)).unwrap(), BIG_SIZE + 10);
    assert_eq!(file.read(&mut buffer).unwrap(), 0);
    assert_eq!(
        kind_of(file.seek(SeekFrom::Current(-(BIG_SIZE as i64) - 11))),
        ErrorKind::InvalidInput
    );
}

pub fn metadata() {
    let hello = fs::metadata("/files/hello").unwrap();
    assert!(hello.is_file() && !hello.is_dir() && !hello.is_symlink());
    assert_eq!(hello.len(), 12);
    assert!(hello.permissions().readonly());
    assert_eq!(
        hello.modified().unwrap(),
        UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789)
    );
    let open = File::open("/files/hello").unwrap().metadata().unwrap();
    assert_eq!((open.len(), open.is_file()), (12, true));

    for directory in ["/", "/files", "/files/", "files/deep/er", "/files/to-deep"] {
        assert!(fs::metadata(directory).unwrap().is_dir(), "{directory}");
    }
    assert!(fs::symlink_metadata("/files/to-deep").unwrap().is_symlink());

    assert!(Path::new("/files/deep/er/file").exists());
    assert!(!Path::new("/files/deep/file").exists());
    assert!(!fs::exists("/nothing").unwrap());
}

pub fn symlinks() {
    assert_eq!(fs::read("/files/to-deep/er/file").unwrap(), b"deep");
    assert_eq!(
        fs::canonicalize("files/./to-deep/../to-deep/er").unwrap(),
        Path::new("/files/deep/er")
    );
    assert_eq!(fs::canonicalize(".").unwrap(), Path::new("/"));

    let outside = fs::read("/files/to-other").unwrap_err();
    assert_eq!(outside.kind(), ErrorKind::PermissionDenied);
    assert!(outside.to_string().contains("attached to the VM"));
    assert_eq!(
        kind_of(fs::read("/files/../other/hello")),
        ErrorKind::PermissionDenied
    );
    assert!(fs::read("/files/loop").is_err());
}

pub fn directories() {
    let names = |path: &str| -> BTreeSet<String> {
        let entries = fs::read_dir(path).unwrap().map(Result::unwrap);
        entries
            .map(|entry| entry.file_name().into_string().unwrap())
            .collect()
    };
    assert!(names("/").iter().eq(["files", "other"]));
    assert!(names("/files/deep").iter().eq(["er"]));
    assert!(names("/files/none").is_empty());
    // More than one read of the directory returns.
    let many: BTreeSet<_> = (0..3000)
        .map(|n| format!("a file with number {n}"))
        .collect();
    assert_eq!(names("/files/many"), many);

    for entry in fs::read_dir("/files").unwrap().map(Result::unwrap) {
        let file_type = entry.file_type().unwrap();
        assert_eq!(entry.metadata().unwrap().file_type(), file_type);
        assert_eq!(entry.path(), Path::new("/files").join(entry.file_name()));
        match entry.file_name().to_str().unwrap() {
            "hello" | "empty" | "big" | "naïve [name]" => assert!(file_type.is_file()),
            "deep" | "none" | "many" => assert!(file_type.is_dir()),
            _ => assert!(file_type.is_symlink(), "{entry:?}"),
        }
    }
}

pub fn names() {
    assert_eq!(fs::read("/files/naïve [name]").unwrap(), b"name");
    // SAFETY: a name can have any bytes.
    let name = unsafe { OsStr::from_encoded_bytes_unchecked(b"\xff\xfe") };
    assert_eq!(
        kind_of(fs::read(Path::new("/files").join(name))),
        ErrorKind::NotFound
    );
    assert_eq!(kind_of(fs::read("")), ErrorKind::NotFound);
    assert_eq!(kind_of(fs::read("/files/a\0b")), ErrorKind::InvalidInput);
    let long = "n".repeat(256);
    assert_eq!(
        kind_of(fs::read(format!("/files/{long}"))),
        ErrorKind::InvalidFilename
    );
    let long = "/n".repeat(2000);
    assert_eq!(kind_of(fs::read(long)), ErrorKind::InvalidFilename);
}

pub fn file_errors() {
    assert_eq!(kind_of(fs::read("/files/missing")), ErrorKind::NotFound);
    assert_eq!(kind_of(fs::read("/missing/hello")), ErrorKind::NotFound);
    assert_eq!(kind_of(fs::read("/files/deep")), ErrorKind::IsADirectory);
    assert_eq!(
        kind_of(fs::read("/files/hello/x")),
        ErrorKind::NotADirectory
    );
    assert_eq!(
        kind_of(fs::read_dir("/files/hello")),
        ErrorKind::NotADirectory
    );
    assert_eq!(kind_of(fs::read_dir("/files/missing")), ErrorKind::NotFound);

    // The host closes a file when the guest does.
    for _ in 0..1000 {
        File::open("/files/hello").unwrap();
        fs::read_dir("/files").unwrap().next().unwrap().unwrap();
    }
    let mut open = Vec::new();
    let error = loop {
        match File::open("/files/hello") {
            Ok(file) => open.push(file),
            Err(error) => break error,
        }
    };
    assert_eq!(open.len(), 256);
    // The library has no `ErrorKind` for it.
    assert!(error.to_string().starts_with("too many open files"));
}

pub fn what_files_cannot_do() {
    let read_only = ErrorKind::ReadOnlyFilesystem;
    assert_eq!(kind_of(fs::write("/files/new", "x")), read_only);
    assert_eq!(
        kind_of(File::options().append(true).open("/files/hello")),
        read_only
    );
    assert_eq!(kind_of(fs::remove_file("/files/hello")), read_only);
    assert_eq!(
        kind_of(fs::create_dir_all("/files/new/directory")),
        read_only
    );
    assert_eq!(kind_of(fs::rename("/files/hello", "/files/bye")), read_only);
    assert_eq!(kind_of(fs::copy("/files/hello", "/files/copy")), read_only);

    let file = File::open("/files/hello").unwrap();
    let metadata = file.metadata().unwrap();
    assert_eq!(kind_of(file.set_len(0)), read_only);
    assert_eq!(kind_of(file.try_clone()), ErrorKind::Unsupported);
    assert_eq!(kind_of(file.lock()), ErrorKind::Unsupported);
    assert_eq!(kind_of(metadata.accessed()), ErrorKind::Unsupported);
    assert_eq!(kind_of(metadata.created()), ErrorKind::Unsupported);
    assert_eq!(
        kind_of(fs::read_link("/files/to-deep")),
        ErrorKind::Unsupported
    );
}

/// Threads on all vCPUs use files at the same time.
pub fn files_in_threads() {
    const PIECE: u64 = 64 << 10;
    let big = File::open("/files/big").unwrap();
    let next = AtomicU64::new(0);
    let sum = AtomicU64::new(0);
    thread::scope(|scope| {
        for number in 0..16 {
            let (next, sum) = (&next, &sum);
            scope.spawn(move || {
                let mut file = File::open("/files/big").unwrap();
                let mut buffer = vec![0; PIECE as usize];
                loop {
                    let start = next.fetch_add(PIECE, Ordering::Relaxed);
                    if start >= BIG_SIZE {
                        break;
                    }
                    file.seek(SeekFrom::Start(start)).unwrap();
                    let size = file.read(&mut buffer).unwrap();
                    assert!(
                        (start..)
                            .zip(&buffer[..size])
                            .all(|(i, &b)| b == big_byte(i))
                    );
                    sum.fetch_add(size as u64, Ordering::Relaxed);

                    let name = format!("a file with number {}", (start / PIECE + number) % 3000);
                    let path = format!("/files/many/{name}");
                    assert_eq!(fs::read_to_string(&path).unwrap(), name);
                    assert_eq!(fs::metadata(&path).unwrap().len(), name.len() as u64);
                    thread::yield_now();
                }
            });
        }
    });
    assert_eq!(sum.into_inner(), BIG_SIZE);
    assert_eq!(big.metadata().unwrap().len(), BIG_SIZE);
}

/// Each byte goes to one of the threads.
pub fn file_shared_by_threads() {
    const SIZE: u64 = 4_000_000;
    let mut file = File::open("/files/big").unwrap();
    file.seek(SeekFrom::End(-(SIZE as i64))).unwrap();
    let size = AtomicU64::new(0);
    let sum = AtomicU64::new(0);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                // Not a multiple of the period of the content.
                let mut buffer = [0; 1009];
                loop {
                    let read = (&file).read(&mut buffer).unwrap();
                    if read == 0 {
                        break;
                    }
                    size.fetch_add(read as u64, Ordering::Relaxed);
                    let bytes = buffer[..read].iter().map(|&byte| u64::from(byte));
                    sum.fetch_add(bytes.sum(), Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(size.into_inner(), SIZE);
    let bytes = (BIG_SIZE - SIZE..BIG_SIZE).map(|i| u64::from(big_byte(i)));
    assert_eq!(sum.into_inner(), bytes.sum());
}

/// The interface that programs without `std` use.
pub fn attached_directories() {
    use hyperflux_fluxos::{AttachedDirError, AttachedDirExt, open_attached_dir};

    assert_eq!(
        open_attached_dir("missing").unwrap_err(),
        AttachedDirError::LabelNotFound
    );
    let files = open_attached_dir("files").unwrap();
    let mut big = files.open("/big").unwrap();
    assert_eq!(big.size(), BIG_SIZE);
    let mut buffer = vec![0; BIG_SIZE as usize + 1];
    assert_eq!(big.read(&mut buffer).unwrap() as u64, BIG_SIZE);
    assert!((0..BIG_SIZE).zip(&buffer).all(|(i, &b)| b == big_byte(i)));
    assert!(matches!(
        files.open("/deep"),
        Err(AttachedDirError::IsDirectory)
    ));
}
