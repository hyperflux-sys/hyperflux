//! Files are read-only: every change fails with `ErrorKind::ReadOnlyFilesystem`, as
//! on any system for a filesystem that is mounted like this.

use crate::ffi::{OsString, c_void};
use crate::fmt;
use crate::fs::TryLockError;
use crate::io::{self, BorrowedCursor, IoSlice, IoSliceMut, SeekFrom};
use crate::path::{Path, PathBuf};
use crate::sync::Arc;
use crate::sync::atomic::{Atomic, AtomicU64, Ordering};
pub use crate::sys::fs::common::{Dir, copy, exists, remove_dir_all};
use crate::sys::pal::{abi, cvt, unsupported_operation};
use crate::sys::time::SystemTime;

fn read_only<T>() -> io::Result<T> {
    Err(io::Error::from_raw_os_error(abi::ERROR_READ_ONLY))
}

fn path_bytes(path: &Path) -> &[u8] {
    path.as_os_str().as_encoded_bytes()
}

// Files

/// An open file.
#[derive(Debug)]
struct Handle(*mut c_void);

// SAFETY: FluxOS lets all threads use it at once.
unsafe impl Send for Handle {}
// SAFETY: as above.
unsafe impl Sync for Handle {}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: nobody uses it any more.
        unsafe { abi::fluxos_file_close(self.0) }
    }
}

#[derive(Debug)]
pub struct File {
    handle: Handle,
    position: Atomic<u64>,
}

impl File {
    pub fn open(path: &Path, options: &OpenOptions) -> io::Result<File> {
        if options.write || options.append {
            return read_only();
        }
        if !options.read || options.truncate || options.create || options.create_new {
            return Err(io::Error::from_raw_os_error(abi::ERROR_INVALID_INPUT));
        }
        let path = path_bytes(path);
        let mut handle = crate::ptr::null_mut();
        // SAFETY: the pointer and the length are those of a slice.
        cvt(unsafe { abi::fluxos_file_open(path.as_ptr(), path.len(), &mut handle) })?;
        Ok(File {
            handle: Handle(handle),
            position: AtomicU64::new(0),
        })
    }

    pub fn file_attr(&self) -> io::Result<FileAttr> {
        // SAFETY: the function fills the structure when it succeeds.
        FileAttr::get(|metadata| unsafe { abi::fluxos_file_metadata(self.handle.0, metadata) })
    }

    /// Reads at the current position and moves it. Threads that share the file never get
    /// the same bytes twice.
    ///
    /// # Safety
    ///
    /// `buffer` must be valid for writes of `len` bytes.
    unsafe fn read_raw(&self, buffer: *mut u8, len: usize) -> io::Result<usize> {
        let mut position = self.position.load(Ordering::Relaxed);
        loop {
            // SAFETY: the caller guarantees it.
            let read = cvt(unsafe { abi::fluxos_file_read(self.handle.0, buffer, len, position) })?;
            match self.move_position(position, position + u64::from(read)) {
                Ok(_) => return Ok(read as usize),
                Err(now) => position = now,
            }
        }
    }

    pub fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        // SAFETY: the pointer and the length are those of a slice.
        unsafe { self.read_raw(buffer.as_mut_ptr(), buffer.len()) }
    }

    pub fn read_buf(&self, mut cursor: BorrowedCursor<'_, u8>) -> io::Result<()> {
        // SAFETY: the capacity can be written, and FluxOS has written what it returns.
        unsafe {
            let read = self.read_raw(cursor.as_mut().as_mut_ptr().cast(), cursor.capacity())?;
            cursor.advance(read);
        }
        Ok(())
    }

    pub fn read_vectored(&self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        io::default_read_vectored(|buffer| self.read(buffer), buffers)
    }

    pub fn is_read_vectored(&self) -> bool {
        false
    }

    pub fn write(&self, _buffer: &[u8]) -> io::Result<usize> {
        read_only()
    }

    pub fn write_vectored(&self, _buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        read_only()
    }

    pub fn is_write_vectored(&self) -> bool {
        false
    }

    pub fn flush(&self) -> io::Result<()> {
        Ok(())
    }

    pub fn fsync(&self) -> io::Result<()> {
        Ok(())
    }

    pub fn datasync(&self) -> io::Result<()> {
        Ok(())
    }

    pub fn seek(&self, position: SeekFrom) -> io::Result<u64> {
        let end = match position {
            SeekFrom::End(_) => self.file_attr()?.size(),
            _ => 0,
        };
        let mut old = self.position.load(Ordering::Relaxed);
        loop {
            let (base, offset) = match position {
                SeekFrom::Start(position) => (position, 0),
                SeekFrom::Current(offset) => (old, offset),
                SeekFrom::End(offset) => (end, offset),
            };
            let new = base
                .checked_add_signed(offset)
                .ok_or_else(|| io::Error::from_raw_os_error(abi::ERROR_INVALID_INPUT))?;
            match self.move_position(old, new) {
                Ok(_) => return Ok(new),
                Err(now) => old = now,
            }
        }
    }

    /// Fails with the current position if another thread has moved it from `old`.
    fn move_position(&self, old: u64, new: u64) -> Result<u64, u64> {
        self.position
            .compare_exchange(old, new, Ordering::Relaxed, Ordering::Relaxed)
    }

    pub fn size(&self) -> Option<io::Result<u64>> {
        None
    }

    pub fn tell(&self) -> io::Result<u64> {
        Ok(self.position.load(Ordering::Relaxed))
    }

    pub fn truncate(&self, _size: u64) -> io::Result<()> {
        read_only()
    }

    pub fn set_permissions(&self, _permissions: FilePermissions) -> io::Result<()> {
        read_only()
    }

    pub fn set_times(&self, _times: FileTimes) -> io::Result<()> {
        read_only()
    }

    pub fn lock(&self) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_fs_lock))
    }

    pub fn lock_shared(&self) -> io::Result<()> {
        self.lock()
    }

    pub fn try_lock(&self) -> Result<(), TryLockError> {
        self.lock().map_err(TryLockError::Error)
    }

    pub fn try_lock_shared(&self) -> Result<(), TryLockError> {
        self.try_lock()
    }

    pub fn unlock(&self) -> io::Result<()> {
        self.lock()
    }

    pub fn duplicate(&self) -> io::Result<File> {
        Err(unsupported_operation!(fluxos_unsupported_fs_try_clone))
    }
}

#[derive(Clone, Debug)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    append: bool,
    truncate: bool,
    create: bool,
    create_new: bool,
}

impl OpenOptions {
    pub fn new() -> OpenOptions {
        OpenOptions {
            read: false,
            write: false,
            append: false,
            truncate: false,
            create: false,
            create_new: false,
        }
    }

    pub fn read(&mut self, read: bool) {
        self.read = read;
    }

    pub fn write(&mut self, write: bool) {
        self.write = write;
    }

    pub fn append(&mut self, append: bool) {
        self.append = append;
    }

    pub fn truncate(&mut self, truncate: bool) {
        self.truncate = truncate;
    }

    pub fn create(&mut self, create: bool) {
        self.create = create;
    }

    pub fn create_new(&mut self, create_new: bool) {
        self.create_new = create_new;
    }
}

// Metadata

#[derive(Clone)]
pub struct FileAttr(abi::Metadata);

impl FileAttr {
    fn get(fill: impl FnOnce(*mut abi::Metadata) -> i32) -> io::Result<FileAttr> {
        let mut metadata = abi::Metadata {
            size: 0,
            modified: 0,
            kind: 0,
        };
        cvt(fill(&mut metadata))?;
        Ok(FileAttr(metadata))
    }

    pub fn size(&self) -> u64 {
        self.0.size
    }

    pub fn perm(&self) -> FilePermissions {
        FilePermissions { readonly: true }
    }

    pub fn file_type(&self) -> FileType {
        FileType(self.0.kind)
    }

    pub fn modified(&self) -> io::Result<SystemTime> {
        Ok(SystemTime::from_nanos(self.0.modified))
    }

    pub fn accessed(&self) -> io::Result<SystemTime> {
        Err(unsupported_operation!(fluxos_unsupported_fs_accessed))
    }

    pub fn created(&self) -> io::Result<SystemTime> {
        Err(unsupported_operation!(fluxos_unsupported_fs_created))
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct FilePermissions {
    readonly: bool,
}

impl FilePermissions {
    pub fn readonly(&self) -> bool {
        self.readonly
    }

    pub fn set_readonly(&mut self, readonly: bool) {
        self.readonly = readonly;
    }
}

#[derive(Copy, Clone, Debug, Default)]
pub struct FileTimes {}

impl FileTimes {
    pub fn set_accessed(&mut self, _time: SystemTime) {}
    pub fn set_modified(&mut self, _time: SystemTime) {}
}

/// One of `abi::KIND_*`.
#[derive(Copy, Clone, PartialEq, Eq, Hash, Debug)]
pub struct FileType(u8);

impl FileType {
    pub fn is_dir(&self) -> bool {
        self.0 == abi::KIND_DIRECTORY
    }

    pub fn is_file(&self) -> bool {
        self.0 == abi::KIND_FILE
    }

    pub fn is_symlink(&self) -> bool {
        self.0 == abi::KIND_SYMLINK
    }
}

fn path_metadata(path: &Path, follow_symlink: bool) -> io::Result<FileAttr> {
    let path = path_bytes(path);
    // SAFETY: the pointer and the length are those of a slice, and the function fills
    // the structure when it succeeds.
    FileAttr::get(|metadata| unsafe {
        abi::fluxos_path_metadata(path.as_ptr(), path.len(), follow_symlink, metadata)
    })
}

pub fn stat(path: &Path) -> io::Result<FileAttr> {
    path_metadata(path, true)
}

pub fn lstat(path: &Path) -> io::Result<FileAttr> {
    path_metadata(path, false)
}

pub fn canonicalize(path: &Path) -> io::Result<PathBuf> {
    let path = path_bytes(path);
    let mut result = vec![0; abi::MAX_PATH_LEN];
    // SAFETY: the pointers and the lengths are those of slices.
    let len = cvt(unsafe {
        abi::fluxos_path_canonicalize(path.as_ptr(), path.len(), result.as_mut_ptr(), result.len())
    })?;
    result.truncate(len as usize);
    result.shrink_to_fit();
    // SAFETY: an `OsString` can have any bytes on this platform.
    Ok(PathBuf::from(unsafe {
        OsString::from_encoded_bytes_unchecked(result)
    }))
}

pub fn readlink(_path: &Path) -> io::Result<PathBuf> {
    Err(unsupported_operation!(fluxos_unsupported_fs_read_link))
}

// Directories

pub struct ReadDir {
    root: Arc<PathBuf>,
    /// Has the entries after those in `buffer`, or is `NO_DIRECTORY`.
    rest: u32,
    buffer: Vec<u8>,
    /// Where the next entry starts in `buffer`.
    next: usize,
}

const READ_DIR_BUFFER_SIZE: usize = 16 * 1024;

pub fn readdir(path: &Path) -> io::Result<ReadDir> {
    let mut directory = ReadDir {
        root: Arc::new(path.to_path_buf()),
        rest: abi::NO_DIRECTORY,
        buffer: Vec::with_capacity(READ_DIR_BUFFER_SIZE),
        next: 0,
    };
    let path = path_bytes(path);
    // SAFETY: the pointer and the length are those of a slice.
    directory.fill_buffer(|rest, buffer, len| unsafe {
        abi::fluxos_dir_open(path.as_ptr(), path.len(), buffer, len, rest)
    })?;
    Ok(directory)
}

impl ReadDir {
    /// `fill` gets `rest` and the buffer, and returns how many bytes it has written.
    fn fill_buffer(
        &mut self,
        fill: impl FnOnce(&mut u32, *mut u8, usize) -> i32,
    ) -> io::Result<()> {
        self.next = 0;
        self.buffer.clear();
        let len = cvt(fill(
            &mut self.rest,
            self.buffer.as_mut_ptr(),
            self.buffer.capacity(),
        ))?;
        // SAFETY: FluxOS has written what it returns.
        unsafe { self.buffer.set_len(len as usize) };
        Ok(())
    }

    fn close(&mut self) {
        if self.rest != abi::NO_DIRECTORY {
            abi::fluxos_dir_close(self.rest);
            self.rest = abi::NO_DIRECTORY;
        }
    }
}

impl Drop for ReadDir {
    fn drop(&mut self) {
        self.close();
    }
}

impl Iterator for ReadDir {
    type Item = io::Result<DirEntry>;

    fn next(&mut self) -> Option<io::Result<DirEntry>> {
        while self.next == self.buffer.len() {
            if self.rest == abi::NO_DIRECTORY {
                return None;
            }
            // SAFETY: the buffer can be written.
            let filled = self.fill_buffer(|rest, buffer, len| unsafe {
                abi::fluxos_dir_read(rest, buffer, len)
            });
            if let Err(error) = filled {
                // Otherwise a loop that skips errors would run forever.
                self.close();
                return Some(Err(error));
            }
        }

        let entry = &self.buffer[self.next..];
        let len = usize::from(u16::from_le_bytes([entry[1], entry[2]]));
        let (kind, name) = (entry[0], entry[3..3 + len].to_vec());
        self.next += 3 + len;
        Some(Ok(DirEntry {
            root: self.root.clone(),
            // SAFETY: an `OsString` can have any bytes on this platform.
            name: unsafe { OsString::from_encoded_bytes_unchecked(name) },
            file_type: FileType(kind),
        }))
    }
}

impl fmt::Debug for ReadDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // As on Unix, only the path.
        fmt::Debug::fmt(&*self.root, f)
    }
}

pub struct DirEntry {
    root: Arc<PathBuf>,
    name: OsString,
    file_type: FileType,
}

impl DirEntry {
    pub fn path(&self) -> PathBuf {
        self.root.join(&self.name)
    }

    pub fn file_name(&self) -> OsString {
        self.name.clone()
    }

    pub fn metadata(&self) -> io::Result<FileAttr> {
        lstat(&self.path())
    }

    pub fn file_type(&self) -> io::Result<FileType> {
        Ok(self.file_type)
    }
}

// Changes

#[derive(Debug)]
pub struct DirBuilder {}

impl DirBuilder {
    pub fn new() -> DirBuilder {
        DirBuilder {}
    }

    pub fn mkdir(&self, _path: &Path) -> io::Result<()> {
        read_only()
    }
}

pub fn unlink(_path: &Path) -> io::Result<()> {
    read_only()
}

pub fn rmdir(_path: &Path) -> io::Result<()> {
    read_only()
}

pub fn rename(_old: &Path, _new: &Path) -> io::Result<()> {
    read_only()
}

pub fn symlink(_original: &Path, _link: &Path) -> io::Result<()> {
    read_only()
}

pub fn link(_original: &Path, _link: &Path) -> io::Result<()> {
    read_only()
}

pub fn set_perm(_path: &Path, _permissions: FilePermissions) -> io::Result<()> {
    read_only()
}

pub fn set_perm_nofollow(_path: &Path, _permissions: FilePermissions) -> io::Result<()> {
    read_only()
}

pub fn set_times(_path: &Path, _times: FileTimes) -> io::Result<()> {
    read_only()
}

pub fn set_times_nofollow(_path: &Path, _times: FileTimes) -> io::Result<()> {
    read_only()
}
