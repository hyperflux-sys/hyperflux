//! Conversions between bytes and `OsStr`. On FluxOS an `OsStr` can hold any
//! bytes, as on Unix.

#[path = "../unix/ffi/os_str.rs"]
mod os_str;

#[stable(feature = "rust1", since = "1.0.0")]
pub use self::os_str::{OsStrExt, OsStringExt};
