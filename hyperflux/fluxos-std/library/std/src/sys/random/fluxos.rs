use crate::sys::pal::abi;

pub fn fill_bytes(bytes: &mut [u8]) {
    // SAFETY: the slice can be written.
    unsafe { abi::fluxos_random(bytes.as_mut_ptr(), bytes.len()) }
}
