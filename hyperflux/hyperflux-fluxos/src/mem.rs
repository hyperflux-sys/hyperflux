//! `memcpy`, `memmove` and `memset`, which the compiler calls for anything that it
//! does not copy inline, and C code too.
//!
//! Rust's own versions use `rep movsq` and `rep stosq` for every length. These take about
//! 100 cycles to start, and most copies are short. Here such instructions are only for
//! long ones, and they are those for bytes: `rep movsq` is several times slower if the
//! two addresses are not the same distance from a multiple of 8. The linker takes these
//! functions because Rust defines its own as weak.
//!
//! Everything else goes through vector registers. A CPU finishes one or two stores in a
//! cycle, whatever their size, so wider registers copy faster. Every guest has the SSE
//! registers, of 16 bytes: a forced preemption saves them, also where the compiler does
//! not use them. The AVX registers, of 32 bytes, are only there with the feature `avx2`.
//!
//! The functions are in assembly because the compiler may turn a loop that copies into a
//! call of `memcpy`.

use core::arch::naked_asm;
use core::ffi::{c_int, c_void};

/// The shortest lengths in bytes for `rep movsb` and `rep stosb`. Wider registers stay
/// faster for longer.
const LONG_FOR_SSE: usize = 1536;
#[cfg(any(test, feature = "avx2"))]
const LONG_FOR_AVX: usize = 4096;

// Unit tests keep the functions of the host and call the versions below by their names.
#[cfg(not(test))]
#[unsafe(no_mangle)]
#[unsafe(naked)]
unsafe extern "C" fn memcpy(
    target: *mut c_void,
    source: *const c_void,
    size: usize,
) -> *mut c_void {
    naked_asm!("jmp {}", sym memmove)
}

#[cfg(all(feature = "avx2", not(test)))]
#[unsafe(no_mangle)]
#[unsafe(naked)]
unsafe extern "C" fn memmove(
    target: *mut c_void,
    source: *const c_void,
    size: usize,
) -> *mut c_void {
    naked_asm!(
        "cmp byte ptr [rip + {is_on}], 0",
        "jne {avx}",
        "jmp {sse}",
        is_on = sym crate::avx::IS_ON,
        avx = sym memmove_avx,
        sse = sym memmove_sse,
    )
}

#[cfg(all(feature = "avx2", not(test)))]
#[unsafe(no_mangle)]
#[unsafe(naked)]
unsafe extern "C" fn memset(target: *mut c_void, value: c_int, size: usize) -> *mut c_void {
    naked_asm!(
        "cmp byte ptr [rip + {is_on}], 0",
        "jne {avx}",
        "jmp {sse}",
        is_on = sym crate::avx::IS_ON,
        avx = sym memset_avx,
        sse = sym memset_sse,
    )
}

/// The instructions for SSE registers.
macro_rules! sse {
    (load $register:literal, $address:literal) => {
        concat!("movups xmm", $register, ", [", $address, "]")
    };
    (store $address:literal, $register:literal) => {
        concat!("movups [", $address, "], xmm", $register)
    };
    (store_aligned $address:literal, $register:literal) => {
        concat!("movaps [", $address, "], xmm", $register)
    };
    // Repeats the lower 16 bytes in the rest of the register.
    (widen $register:literal) => {
        ""
    };
    // Before the function returns.
    (done) => {
        ""
    };
}

/// The same for AVX registers. The CPU may have AVX but not AVX2.
#[cfg(any(test, feature = "avx2"))]
macro_rules! avx {
    (load $register:literal, $address:literal) => {
        concat!("vmovups ymm", $register, ", [", $address, "]")
    };
    (store $address:literal, $register:literal) => {
        concat!("vmovups [", $address, "], ymm", $register)
    };
    (store_aligned $address:literal, $register:literal) => {
        concat!("vmovaps [", $address, "], ymm", $register)
    };
    (widen $register:literal) => {
        concat!(
            "vinsertf128 ymm",
            $register,
            ", ymm",
            $register,
            ", xmm",
            $register,
            ", 1"
        )
    };
    // SSE instructions are slow while the upper halves are in use.
    (done) => {
        "vzeroupper"
    };
}

/// Both functions for registers of `$size` bytes, with the instructions of `$with`.
macro_rules! copy_and_fill {
    (
        $with:ident, $size:literal, $long:ident,
        $(#[$attribute:meta])* $memmove:ident, $memset:ident
    ) => {
        $(#[$attribute])*
        #[unsafe(naked)]
        unsafe extern "C" fn $memmove(
            target: *mut c_void,
            source: *const c_void,
            size: usize,
        ) -> *mut c_void {
            naked_asm!(
                "mov rax, rdi",
                // Most copies are short, so those come first.
                "cmp rdx, 16",
                "jae 24f",
                "cmp edx, 8",
                "jae 23f",
                "cmp edx, 4",
                "jae 22f",
                "test edx, edx",
                "je 21f",
                "mov r10d, edx",
                "shr r10d, 1",
                "movzx ecx, byte ptr [rsi]",
                "movzx r8d, byte ptr [rsi + r10]",
                "movzx r9d, byte ptr [rsi + rdx - 1]",
                "mov byte ptr [rdi], cl",
                "mov byte ptr [rdi + r10], r8b",
                "mov byte ptr [rdi + rdx - 1], r9b",
                "21:",
                "ret",
                "22:",
                "mov ecx, dword ptr [rsi]",
                "mov r8d, dword ptr [rsi + rdx - 4]",
                "mov dword ptr [rdi], ecx",
                "mov dword ptr [rdi + rdx - 4], r8d",
                "ret",
                "23:",
                "mov rcx, qword ptr [rsi]",
                "mov r8, qword ptr [rsi + rdx - 8]",
                "mov qword ptr [rdi], rcx",
                "mov qword ptr [rdi + rdx - 8], r8",
                "ret",
                "24:",
                ".if {V} > 16",
                "cmp rdx, {V}",
                "jae 25f",
                "movups xmm0, [rsi]",
                "movups xmm1, [rsi + rdx - 16]",
                "movups [rdi], xmm0",
                "movups [rdi + rdx - 16], xmm1",
                "ret",
                "25:",
                ".endif",
                // Up to eight registers: read everything before the first write, because the
                // two ranges may overlap. Those from the start and from the end may too.
                $with!(load 0, "rsi"),
                $with!(load 1, "rsi + rdx - {V}"),
                "cmp rdx, 2*{V}",
                "ja 30f",
                $with!(store "rdi", 0),
                $with!(store "rdi + rdx - {V}", 1),
                $with!(done),
                "ret",
                "30:",
                $with!(load 2, "rsi + {V}"),
                $with!(load 3, "rsi + rdx - 2*{V}"),
                "cmp rdx, 4*{V}",
                "ja 31f",
                $with!(store "rdi", 0),
                $with!(store "rdi + {V}", 2),
                $with!(store "rdi + rdx - {V}", 1),
                $with!(store "rdi + rdx - 2*{V}", 3),
                $with!(done),
                "ret",
                "31:",
                $with!(load 4, "rsi + 2*{V}"),
                $with!(load 5, "rsi + 3*{V}"),
                $with!(load 6, "rsi + rdx - 3*{V}"),
                $with!(load 7, "rsi + rdx - 4*{V}"),
                "cmp rdx, 8*{V}",
                "ja 40f",
                $with!(store "rdi", 0),
                $with!(store "rdi + {V}", 2),
                $with!(store "rdi + 2*{V}", 4),
                $with!(store "rdi + 3*{V}", 5),
                $with!(store "rdi + rdx - {V}", 1),
                $with!(store "rdi + rdx - 2*{V}", 3),
                $with!(store "rdi + rdx - 3*{V}", 6),
                $with!(store "rdi + rdx - 4*{V}", 7),
                $with!(done),
                "ret",
                // Longer. If the target begins inside the source, start at the end.
                "40:",
                "mov rcx, rdi",
                "sub rcx, rsi",
                "cmp rcx, rdx",
                "jb 60f",
                "cmp rdx, {LONG}",
                "jae 70f",
                // Four registers at a time, to aligned addresses. The first register and the
                // last four, read above, are written at the end. rsi becomes the distance
                // from the target to the source.
                "50:",
                "mov rcx, rdi",
                "or rcx, {V} - 1",
                "inc rcx",
                "sub rsi, rdi",
                "lea rdx, [rdi + rdx - 4*{V}]",
                ".p2align 6",
                "51:",
                $with!(load 2, "rsi + rcx"),
                $with!(load 4, "rsi + rcx + {V}"),
                $with!(load 5, "rsi + rcx + 2*{V}"),
                $with!(load 8, "rsi + rcx + 3*{V}"),
                $with!(store_aligned "rcx", 2),
                $with!(store_aligned "rcx + {V}", 4),
                $with!(store_aligned "rcx + 2*{V}", 5),
                $with!(store_aligned "rcx + 3*{V}", 8),
                "add rcx, 4*{V}",
                "cmp rcx, rdx",
                "jb 51b",
                $with!(store "rdx", 7),
                $with!(store "rdx + {V}", 6),
                $with!(store "rdx + 2*{V}", 3),
                $with!(store "rdx + 3*{V}", 1),
                $with!(store "rax", 0),
                $with!(done),
                "ret",
                // The same from the end to the start. Here the last register and the first
                // four are written at the end.
                "60:",
                "lea rcx, [rdi + rdx - 1]",
                "and rcx, -{V}",
                "lea r8, [rdi + 4*{V}]",
                "sub rsi, rdi",
                ".p2align 6",
                "61:",
                $with!(load 3, "rsi + rcx - {V}"),
                $with!(load 6, "rsi + rcx - 2*{V}"),
                $with!(load 7, "rsi + rcx - 3*{V}"),
                $with!(load 8, "rsi + rcx - 4*{V}"),
                $with!(store_aligned "rcx - {V}", 3),
                $with!(store_aligned "rcx - 2*{V}", 6),
                $with!(store_aligned "rcx - 3*{V}", 7),
                $with!(store_aligned "rcx - 4*{V}", 8),
                "sub rcx, 4*{V}",
                "cmp rcx, r8",
                "ja 61b",
                $with!(store "rdi", 0),
                $with!(store "rdi + {V}", 2),
                $with!(store "rdi + 2*{V}", 4),
                $with!(store "rdi + 3*{V}", 5),
                $with!(store "rdi + rdx - {V}", 1),
                $with!(done),
                "ret",
                // `rep movsb` is slow if the source is less than 64 bytes above the target.
                "70:",
                "neg rcx",
                "cmp rcx, 64",
                "jb 50b",
                $with!(done),
                "mov rcx, rdx",
                "rep movsb",
                "ret",
                V = const $size,
                LONG = const $long,
            )
        }

        $(#[$attribute])*
        #[unsafe(naked)]
        unsafe extern "C" fn $memset(
            target: *mut c_void,
            value: c_int,
            size: usize,
        ) -> *mut c_void {
            naked_asm!(
                "mov rax, rdi",
                // The value in all bytes of rcx and of register 0.
                "movzx ecx, sil",
                "movabs r8, 0x0101010101010101",
                "imul rcx, r8",
                "cmp rdx, 16",
                "jae 24f",
                "cmp edx, 8",
                "jae 23f",
                "cmp edx, 4",
                "jae 22f",
                "test edx, edx",
                "je 21f",
                "mov byte ptr [rdi], cl",
                "mov byte ptr [rdi + rdx - 1], cl",
                "shr edx, 1",
                "mov byte ptr [rdi + rdx], cl",
                "21:",
                "ret",
                "22:",
                "mov dword ptr [rdi], ecx",
                "mov dword ptr [rdi + rdx - 4], ecx",
                "ret",
                "23:",
                "mov qword ptr [rdi], rcx",
                "mov qword ptr [rdi + rdx - 8], rcx",
                "ret",
                "24:",
                "movq xmm0, rcx",
                "punpcklqdq xmm0, xmm0",
                ".if {V} > 16",
                "cmp rdx, {V}",
                "jae 25f",
                "movups [rdi], xmm0",
                "movups [rdi + rdx - 16], xmm0",
                "ret",
                "25:",
                ".endif",
                // `rep stosb` is slow right after writes to the same place.
                "cmp rdx, {LONG}",
                "jae 40f",
                $with!(widen 0),
                $with!(store "rdi", 0),
                $with!(store "rdi + rdx - {V}", 0),
                "cmp rdx, 2*{V}",
                "jbe 32f",
                $with!(store "rdi + {V}", 0),
                $with!(store "rdi + rdx - 2*{V}", 0),
                "cmp rdx, 4*{V}",
                "jbe 32f",
                // Four registers at a time, to aligned addresses. The last four may overlap
                // with them.
                "or rdi, {V} - 1",
                "inc rdi",
                "lea rdx, [rax + rdx - 4*{V}]",
                "cmp rdi, rdx",
                "jae 31f",
                ".p2align 6",
                "30:",
                $with!(store_aligned "rdi", 0),
                $with!(store_aligned "rdi + {V}", 0),
                $with!(store_aligned "rdi + 2*{V}", 0),
                $with!(store_aligned "rdi + 3*{V}", 0),
                "add rdi, 4*{V}",
                "cmp rdi, rdx",
                "jb 30b",
                "31:",
                $with!(store "rdx", 0),
                $with!(store "rdx + {V}", 0),
                $with!(store "rdx + 2*{V}", 0),
                $with!(store "rdx + 3*{V}", 0),
                "32:",
                $with!(done),
                "ret",
                "40:",
                "mov r8, rax",
                "mov eax, ecx",
                "mov rcx, rdx",
                "rep stosb",
                "mov rax, r8",
                "ret",
                V = const $size,
                LONG = const $long,
            )
        }
    };
}

#[cfg(not(any(test, feature = "avx2")))]
copy_and_fill!(
    sse,
    16,
    LONG_FOR_SSE,
    #[unsafe(no_mangle)]
    memmove,
    memset
);
#[cfg(any(test, feature = "avx2"))]
copy_and_fill!(sse, 16, LONG_FOR_SSE, memmove_sse, memset_sse);
#[cfg(any(test, feature = "avx2"))]
copy_and_fill!(avx, 32, LONG_FOR_AVX, memmove_avx, memset_avx);

#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use alloc::vec::Vec;

    type Copy = unsafe extern "C" fn(*mut c_void, *const c_void, usize) -> *mut c_void;
    type Fill = unsafe extern "C" fn(*mut c_void, c_int, usize) -> *mut c_void;

    /// The functions that this CPU can run.
    fn versions() -> Vec<(Copy, Fill)> {
        let mut versions: Vec<(Copy, Fill)> = alloc::vec![(memmove_sse, memset_sse)];
        if std::is_x86_feature_detected!("avx") {
            versions.push((memmove_avx, memset_avx));
        }
        versions
    }

    /// Every length that takes only a few rounds of a loop, and those around the limits
    /// for long ones.
    fn sizes() -> impl Iterator<Item = usize> {
        let around = |limit: usize| limit - 2..limit + 80;
        (0..=600)
            .chain(around(LONG_FOR_SSE))
            .chain(around(LONG_FOR_AVX))
    }

    /// Room before, between and after the ranges.
    const MARGIN: usize = 100;

    /// Different bytes at all distances that the functions could mix up.
    fn pattern(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 251) as u8).collect()
    }

    /// Copies inside one block, and compares all of it with what the standard library
    /// makes of it.
    fn check_copy(copy: Copy, target: usize, source: usize, size: usize) {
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
    fn copies_every_size_and_alignment() {
        for (copy, _) in versions() {
            for size in sizes() {
                for (target, source) in [(0, 0), (1, 0), (0, 3), (7, 5), (4, 4), (31, 16)] {
                    let target = MARGIN + target;
                    check_copy(copy, target, target + size + source, size);
                    check_copy(copy, target + size + source, target, size);
                }
            }
        }
    }

    #[test]
    fn copies_overlapping_ranges() {
        for (copy, _) in versions() {
            for size in sizes() {
                for distance in [0, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 200] {
                    check_copy(copy, MARGIN, MARGIN + distance, size);
                    check_copy(copy, MARGIN + distance, MARGIN, size);
                }
            }
        }
    }

    #[test]
    fn fills_every_size_and_alignment() {
        for (_, fill) in versions() {
            for size in sizes() {
                for start in [0, 1, 7, 8, 15, 16, 31] {
                    let start = MARGIN + start;
                    let mut block = pattern(start + size + MARGIN);
                    let mut expected = block.clone();
                    expected[start..start + size].fill(0xa5);
                    let target = unsafe { block.as_mut_ptr().add(start) }.cast();
                    // Only the lowest byte of the value counts.
                    assert_eq!(unsafe { fill(target, 0x7a5, size) }, target);
                    assert!(block == expected, "{size} bytes at {start} are wrong");
                }
            }
        }
    }
}
