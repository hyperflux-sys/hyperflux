//! The functions of the C library that packages with C code need in FluxOS.
//!
//! `include/` declares them, and C code for FluxOS sees no other headers. So code that
//! needs more does not compile, or does not link. Add what a program needs, and only
//! that. The compiler does not compare the declarations with the definitions here:
//! change them together.
//!
//! Rust's own libraries define `memcpy`, `memmove`, `memset`, `memcmp` and `strlen`.
#![cfg(target_os = "fluxos")]

use std::alloc::{self, Layout};
use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
use std::ptr;

/// In front of each block, for its size. It keeps the block aligned for any C type.
const HEADER: usize = 16;

/// The layout of a block with its header.
fn layout(size: usize) -> Option<Layout> {
    Layout::from_size_align(size.checked_add(HEADER)?, HEADER).ok()
}

/// Completes a block of which `start` is null if there was no memory.
///
/// # Safety
/// If `start` is not null, it must have room for the header.
unsafe fn with_header(start: *mut u8, size: usize) -> *mut c_void {
    if start.is_null() {
        // The caller may handle it, but usually calls `abort`.
        eprintln!("C code asked for {size} bytes, and there is not enough memory");
        return ptr::null_mut();
    }
    // SAFETY: the caller promises the room, and blocks are aligned to 16 bytes.
    unsafe {
        start.cast::<usize>().write(size);
        start.add(HEADER).cast()
    }
}

#[unsafe(no_mangle)]
extern "C" fn malloc(size: usize) -> *mut c_void {
    // SAFETY: the header makes every size larger than zero.
    let start = layout(size).map_or(ptr::null_mut(), |layout| unsafe { alloc::alloc(layout) });
    // SAFETY: the layout has room for the header.
    unsafe { with_header(start, size) }
}

#[unsafe(no_mangle)]
extern "C" fn calloc(count: usize, size: usize) -> *mut c_void {
    let size = count.saturating_mul(size);
    let start = layout(size).map_or(ptr::null_mut(), |layout| {
        // SAFETY: the header makes every size larger than zero.
        unsafe { alloc::alloc_zeroed(layout) }
    });
    // SAFETY: the layout has room for the header.
    unsafe { with_header(start, size) }
}

/// # Safety
/// `block` must be null or a block of this allocator.
#[unsafe(no_mangle)]
unsafe extern "C" fn realloc(block: *mut c_void, size: usize) -> *mut c_void {
    if block.is_null() {
        return malloc(size);
    }
    // SAFETY: a block has a header with its size, which had a layout before.
    unsafe {
        let start = block.cast::<u8>().sub(HEADER);
        let old = layout(start.cast::<usize>().read()).unwrap();
        let start = layout(size).map_or(ptr::null_mut(), |new| {
            alloc::realloc(start, old, new.size())
        });
        with_header(start, size)
    }
}

/// # Safety
/// `block` must be null or a block of this allocator, which nothing uses any more.
#[unsafe(no_mangle)]
unsafe extern "C" fn free(block: *mut c_void) {
    if block.is_null() {
        return;
    }
    // SAFETY: a block has a header with its size, which had a layout before.
    unsafe {
        let start = block.cast::<u8>().sub(HEADER);
        let layout = layout(start.cast::<usize>().read()).unwrap();
        alloc::dealloc(start, layout);
    }
}

#[unsafe(no_mangle)]
extern "C" fn abort() -> ! {
    panic!("C code called abort");
}

/// Of the macro `assert`.
///
/// # Safety
/// Both texts must end with a zero byte.
#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_assertion_failed(
    condition: *const c_char,
    file: *const c_char,
    line: c_int,
) -> ! {
    // SAFETY: the caller promises it.
    let (condition, file) = unsafe { (CStr::from_ptr(condition), CStr::from_ptr(file)) };
    panic!("C assertion failed: {condition:?} in {file:?}, line {line}");
}

/// # Safety
/// Both texts must end with a zero byte or be at least `size` bytes long.
#[unsafe(no_mangle)]
unsafe extern "C" fn strncmp(a: *const c_char, b: *const c_char, size: usize) -> c_int {
    for index in 0..size {
        // SAFETY: neither text ended before this byte.
        let (a, b) = unsafe { (*a.add(index).cast::<u8>(), *b.add(index).cast::<u8>()) };
        if a != b || a == 0 {
            return c_int::from(a) - c_int::from(b);
        }
    }
    0
}

#[unsafe(no_mangle)]
extern "C" fn isprint(c: c_int) -> c_int {
    (0x20..0x7f).contains(&c).into()
}

fn is(c: c_uint, class: impl FnOnce(char) -> bool) -> c_int {
    char::from_u32(c).is_some_and(class).into()
}

#[unsafe(no_mangle)]
extern "C" fn iswalnum(c: c_uint) -> c_int {
    is(c, char::is_alphanumeric)
}

#[unsafe(no_mangle)]
extern "C" fn iswalpha(c: c_uint) -> c_int {
    is(c, char::is_alphabetic)
}

#[unsafe(no_mangle)]
extern "C" fn iswdigit(c: c_uint) -> c_int {
    is(c, |c| c.is_ascii_digit())
}

#[unsafe(no_mangle)]
extern "C" fn iswspace(c: c_uint) -> c_int {
    is(c, char::is_whitespace)
}

/// Functions that many packages contain, but only for logs and for debugging. As with
/// the operations of the standard library that FluxOS does not have, a program that
/// can reach one does not link, until it accepts the name with `accept_unsupported!`.
/// Then the function does nothing, and returns an error.
macro_rules! unsupported {
    ($($function:ident($($argument:ty),*) -> $result:ty = $error:expr;)*) => {$(
        #[unsafe(no_mangle)]
        extern "C" fn $function($(_: $argument),*) -> $result {
            unsafe extern "C" {
                safe fn fluxos_unsupported_c_stdio();
            }
            fluxos_unsupported_c_stdio();
            $error
        }
    )*};
}

type File = *mut c_void;
type Text = *const c_char;

// Arguments for the `...` of C are not listed, and nothing looks at them.
unsupported! {
    dup(c_int) -> c_int = -1;
    fdopen(c_int, Text) -> File = ptr::null_mut();
    fclose(File) -> c_int = -1;
    fputc(c_int, File) -> c_int = -1;
    fputs(Text, File) -> c_int = -1;
    fprintf(File, Text) -> c_int = -1;
}

/// The same for formatting, with an empty text as the result.
///
/// # Safety
/// `buffer` must have room for `size` bytes.
#[unsafe(no_mangle)]
unsafe extern "C" fn vsnprintf(buffer: *mut c_char, size: usize, _: Text, _: *mut c_void) -> c_int {
    unsafe extern "C" {
        safe fn fluxos_unsupported_c_format();
    }
    fluxos_unsupported_c_format();
    if size > 0 {
        // SAFETY: the caller promises the room.
        unsafe { buffer.write(0) };
    }
    0
}

/// # Safety
/// `buffer` must have room for `size` bytes.
#[unsafe(no_mangle)]
unsafe extern "C" fn snprintf(buffer: *mut c_char, size: usize, format: Text) -> c_int {
    // SAFETY: the caller promises the room.
    unsafe { vsnprintf(buffer, size, format, ptr::null_mut()) }
}

/// Not a stream, because no function can use one.
#[unsafe(no_mangle)]
#[allow(non_upper_case_globals)]
static stderr: usize = 0;
