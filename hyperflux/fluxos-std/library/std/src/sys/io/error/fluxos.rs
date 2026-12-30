use crate::fmt;
use crate::io::ErrorKind;
use crate::sys::pal::abi;

pub fn errno() -> i32 {
    // Every function returns its error; none is kept for later.
    0
}

pub fn is_interrupted(_code: i32) -> bool {
    false
}

pub fn decode_error_kind(code: i32) -> ErrorKind {
    match code {
        abi::ERROR_OUT_OF_MEMORY => ErrorKind::OutOfMemory,
        abi::ERROR_NOT_FOUND => ErrorKind::NotFound,
        abi::ERROR_PERMISSION_DENIED => ErrorKind::PermissionDenied,
        abi::ERROR_NOT_A_DIRECTORY => ErrorKind::NotADirectory,
        abi::ERROR_IS_A_DIRECTORY => ErrorKind::IsADirectory,
        abi::ERROR_INVALID_INPUT => ErrorKind::InvalidInput,
        abi::ERROR_READ_ONLY => ErrorKind::ReadOnlyFilesystem,
        abi::ERROR_NAME_TOO_LONG => ErrorKind::InvalidFilename,
        abi::ERROR_TOO_MANY_SYMLINKS => ErrorKind::FilesystemLoop,
        abi::ERROR_OUTSIDE_DIRECTORY => ErrorKind::PermissionDenied,
        _ => ErrorKind::Uncategorized,
    }
}

pub fn format_error(code: i32, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match code {
        abi::ERROR_IO => f.write_str("input/output error"),
        abi::ERROR_TOO_MANY_OPEN_FILES => f.write_str("too many open files"),
        abi::ERROR_OUTSIDE_DIRECTORY => {
            f.write_str("the path leads out of the directory that is attached to the VM")
        }
        _ => fmt::Display::fmt(&decode_error_kind(code), f),
    }
}
