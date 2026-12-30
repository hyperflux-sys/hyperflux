pub use super::common::Env;
use crate::ffi::{OsStr, OsString};
use crate::os::fluxos::ffi::{OsStrExt, OsStringExt};
use crate::sys::pal::{abi, unsupported_operation};
use crate::{io, ptr};

fn variables() -> impl Iterator<Item = (&'static [u8], &'static [u8])> {
    (0..).map_while(|index| {
        let mut value = abi::StaticBytes {
            data: ptr::null(),
            len: 0,
        };
        // SAFETY: `value` can be written.
        let name = unsafe { abi::fluxos_environment(index, &mut value) }.get()?;
        Some((name, value.get().unwrap_or_default()))
    })
}

pub fn env() -> Env {
    let owned = |bytes: &[u8]| OsString::from_vec(bytes.to_vec());
    Env::new(
        variables()
            .map(|(name, value)| (owned(name), owned(value)))
            .collect(),
    )
}

pub fn getenv(name: &OsStr) -> Option<OsString> {
    let (_, value) = variables().find(|(candidate, _)| *candidate == name.as_bytes())?;
    Some(OsString::from_vec(value.to_vec()))
}

pub unsafe fn setenv(_: &OsStr, _: &OsStr) -> io::Result<()> {
    Err(unsupported_operation!(fluxos_unsupported_env_set_var))
}

pub unsafe fn unsetenv(_: &OsStr) -> io::Result<()> {
    Err(unsupported_operation!(fluxos_unsupported_env_remove_var))
}
