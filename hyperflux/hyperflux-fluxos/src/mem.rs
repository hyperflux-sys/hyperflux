//! `memcpy`, `memmove` and `memset`, which the compiler calls for anything that it
//! does not copy inline, and C code too.
//!
//! Rust's own versions use `rep movsq` and `rep stosq` for every length. These take about
//! 100 cycles to start, and most copies are short. Here such instructions are only for
//! long ones, and they are those for bytes: `rep movsq` is several times slower if the
//! two addresses are not the same distance from a multiple of 8. The linker takes these
//! functions because Rust defines its own as weak.
//!
//! They use no vector registers, which guests without the Rust standard library do not
//! have. They are in assembly because the compiler may turn a loop that copies into a
//! call of `memcpy`.

use core::arch::naked_asm;
use core::ffi::{c_int, c_void};

/// The shortest length in bytes for `rep movsb` and `rep stosb`.
const LONG: usize = 768;

#[cfg_attr(not(test), unsafe(no_mangle))]
#[unsafe(naked)]
unsafe extern "C" fn memcpy(
    target: *mut c_void,
    source: *const c_void,
    size: usize,
) -> *mut c_void {
    naked_asm!("jmp {}", sym memmove)
}

#[cfg_attr(not(test), unsafe(no_mangle))]
#[unsafe(naked)]
unsafe extern "C" fn memmove(
    target: *mut c_void,
    source: *const c_void,
    size: usize,
) -> *mut c_void {
    naked_asm!(
        "mov rax, rdi",
        "cmp rdx, 32",
        "ja 30f",
        // Up to 32 bytes, also the rest of a longer copy. Reads everything before it
        // writes, because the two ranges may overlap. The two halves may overlap too.
        "20:",
        "cmp edx, 16",
        "jae 21f",
        "cmp edx, 8",
        "jae 22f",
        "cmp edx, 4",
        "jae 23f",
        "test edx, edx",
        "je 24f",
        "mov r10d, edx",
        "shr r10d, 1",
        "movzx ecx, byte ptr [rsi]",
        "movzx r8d, byte ptr [rsi + r10]",
        "movzx r9d, byte ptr [rsi + rdx - 1]",
        "mov byte ptr [rdi], cl",
        "mov byte ptr [rdi + r10], r8b",
        "mov byte ptr [rdi + rdx - 1], r9b",
        "24:",
        "ret",
        "23:",
        "mov ecx, dword ptr [rsi]",
        "mov r8d, dword ptr [rsi + rdx - 4]",
        "mov dword ptr [rdi], ecx",
        "mov dword ptr [rdi + rdx - 4], r8d",
        "ret",
        "22:",
        "mov rcx, qword ptr [rsi]",
        "mov r8, qword ptr [rsi + rdx - 8]",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + rdx - 8], r8",
        "ret",
        "21:",
        "mov rcx, qword ptr [rsi]",
        "mov r8, qword ptr [rsi + 8]",
        "mov r9, qword ptr [rsi + rdx - 16]",
        "mov r10, qword ptr [rsi + rdx - 8]",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + 8], r8",
        "mov qword ptr [rdi + rdx - 16], r9",
        "mov qword ptr [rdi + rdx - 8], r10",
        "ret",
        // More than 32 bytes. If the target begins inside the source, start at the end.
        "30:",
        "mov rcx, rdi",
        "sub rcx, rsi",
        "cmp rcx, rdx",
        "jb 50f",
        "cmp rdx, {LONG}",
        "jae 40f",
        ".p2align 4",
        "31:",
        "mov rcx, qword ptr [rsi]",
        "mov r8, qword ptr [rsi + 8]",
        "mov r9, qword ptr [rsi + 16]",
        "mov r10, qword ptr [rsi + 24]",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + 8], r8",
        "mov qword ptr [rdi + 16], r9",
        "mov qword ptr [rdi + 24], r10",
        "add rsi, 32",
        "add rdi, 32",
        "sub rdx, 32",
        "cmp rdx, 32",
        "ja 31b",
        "jmp 20b",
        // `rep movsb` is slow if the source is less than 64 bytes above the target.
        "40:",
        "neg rcx",
        "cmp rcx, 64",
        "jb 31b",
        "mov rcx, rdx",
        "rep movsb",
        "ret",
        ".p2align 4",
        "50:",
        "mov rcx, qword ptr [rsi + rdx - 8]",
        "mov r8, qword ptr [rsi + rdx - 16]",
        "mov r9, qword ptr [rsi + rdx - 24]",
        "mov r10, qword ptr [rsi + rdx - 32]",
        "mov qword ptr [rdi + rdx - 8], rcx",
        "mov qword ptr [rdi + rdx - 16], r8",
        "mov qword ptr [rdi + rdx - 24], r9",
        "mov qword ptr [rdi + rdx - 32], r10",
        "sub rdx, 32",
        "cmp rdx, 32",
        "ja 50b",
        "jmp 20b",
        LONG = const LONG,
    )
}

#[cfg_attr(not(test), unsafe(no_mangle))]
#[unsafe(naked)]
unsafe extern "C" fn memset(target: *mut c_void, value: c_int, size: usize) -> *mut c_void {
    naked_asm!(
        "mov rax, rdi",
        // The value in all eight bytes of rcx.
        "movzx ecx, sil",
        "movabs r8, 0x0101010101010101",
        "imul rcx, r8",
        "cmp rdx, 32",
        "ja 30f",
        "cmp edx, 16",
        "jae 21f",
        "cmp edx, 8",
        "jae 22f",
        "cmp edx, 4",
        "jae 23f",
        "test edx, edx",
        "je 24f",
        "mov byte ptr [rdi], cl",
        "mov byte ptr [rdi + rdx - 1], cl",
        "shr edx, 1",
        "mov byte ptr [rdi + rdx], cl",
        "24:",
        "ret",
        "23:",
        "mov dword ptr [rdi], ecx",
        "mov dword ptr [rdi + rdx - 4], ecx",
        "ret",
        "22:",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + rdx - 8], rcx",
        "ret",
        "21:",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + 8], rcx",
        "mov qword ptr [rdi + rdx - 16], rcx",
        "mov qword ptr [rdi + rdx - 8], rcx",
        "ret",
        "30:",
        "cmp rdx, {LONG}",
        "jae 40f",
        // The last 32 bytes come after the loop and may overlap with what it wrote.
        "lea rsi, [rdi + rdx - 32]",
        ".p2align 4",
        "31:",
        "mov qword ptr [rdi], rcx",
        "mov qword ptr [rdi + 8], rcx",
        "mov qword ptr [rdi + 16], rcx",
        "mov qword ptr [rdi + 24], rcx",
        "add rdi, 32",
        "cmp rdi, rsi",
        "jb 31b",
        "mov qword ptr [rsi], rcx",
        "mov qword ptr [rsi + 8], rcx",
        "mov qword ptr [rsi + 16], rcx",
        "mov qword ptr [rsi + 24], rcx",
        "ret",
        "40:",
        "mov r8, rax",
        "mov eax, ecx",
        "mov rcx, rdx",
        "rep stosb",
        "mov rax, r8",
        "ret",
        LONG = const LONG,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec::Vec;

    const SIZES: core::ops::RangeInclusive<usize> = 0..=LONG + 80;
    /// Room before, between and after the ranges.
    const MARGIN: usize = 100;

    /// Different bytes at all distances that the functions could mix up.
    fn pattern(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 251) as u8).collect()
    }

    /// Copies inside one block, and compares all of it with what the standard library
    /// makes of it.
    fn check_copy(
        copy: unsafe extern "C" fn(*mut c_void, *const c_void, usize) -> *mut c_void,
        target: usize,
        source: usize,
        size: usize,
    ) {
        let mut block = pattern(target.max(source) + size + MARGIN);
        let mut expected = block.clone();
        expected.copy_within(source..source + size, target);
        let start = block.as_mut_ptr();
        let result = unsafe { copy(start.add(target).cast(), start.add(source).cast(), size) };
        assert_eq!(result, unsafe { start.add(target) }.cast());
        assert!(
            block == expected,
            "{size} bytes from {source} to {target} are wrong"
        );
    }

    #[test]
    fn memcpy_copies_every_size_and_alignment() {
        for size in SIZES {
            for (target, source) in [(0, 0), (1, 0), (0, 3), (7, 5), (4, 4)] {
                let target = MARGIN + target;
                check_copy(memcpy, target, target + size + source, size);
                check_copy(memcpy, target + size + source, target, size);
            }
        }
    }

    #[test]
    fn memmove_copies_overlapping_ranges() {
        for size in SIZES {
            for distance in [0, 1, 3, 7, 8, 9, 15, 16, 31, 32, 33, 63, 64, 65, 200] {
                check_copy(memmove, MARGIN, MARGIN + distance, size);
                check_copy(memmove, MARGIN + distance, MARGIN, size);
            }
        }
    }

    #[test]
    fn memset_fills_every_size_and_alignment() {
        for size in SIZES {
            for start in MARGIN..MARGIN + 8 {
                let mut block = pattern(start + size + MARGIN);
                let mut expected = block.clone();
                expected[start..start + size].fill(0xa5);
                let target = unsafe { block.as_mut_ptr().add(start) }.cast();
                // Only the lowest byte of the value counts.
                assert_eq!(unsafe { memset(target, 0x7a5, size) }, target);
                assert!(block == expected, "{size} bytes at {start} are wrong");
            }
        }
    }
}
