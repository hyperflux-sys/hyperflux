pub use super::common::Args;
use crate::ffi::OsString;
use crate::os::fluxos::ffi::OsStringExt;
use crate::sys::pal::abi;

pub fn args() -> Args {
    // A VM is configured with the arguments only. Programs expect a name first.
    let name = OsString::from("program");
    let arguments = (0..)
        .map_while(|index| abi::fluxos_argument(index).get())
        .map(|bytes| OsString::from_vec(bytes.to_vec()));
    Args::new(crate::iter::once(name).chain(arguments).collect())
}
