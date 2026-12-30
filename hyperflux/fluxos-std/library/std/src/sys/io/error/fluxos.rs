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
        _ => ErrorKind::Uncategorized,
    }
}

pub fn format_error(code: i32, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&decode_error_kind(code), f)
}
