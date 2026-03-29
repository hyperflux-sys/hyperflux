use core::mem::offset_of;

use crate::thread::{AsyncThreadContext, ThreadContext};

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch(_from: *mut ThreadContext, _to: *const ThreadContext) {
    core::arch::naked_asm!(
        "mov [rdi + 0], rsp",
        "mov [rdi + 8], rbx",
        "mov [rdi + 16], rbp",
        "mov [rdi + 24], r12",
        "mov [rdi + 32], r13",
        "mov [rdi + 40], r14",
        "mov [rdi + 48], r15",
        "lea rax, [rip + 2f]",
        "mov [rdi + 56], rax",
        "mov rsp, [rsi + 0]",
        "mov rbx, [rsi + 8]",
        "mov rbp, [rsi + 16]",
        "mov r12, [rsi + 24]",
        "mov r13, [rsi + 32]",
        "mov r14, [rsi + 40]",
        "mov r15, [rsi + 48]",
        "jmp [rsi + 56]",
        "2:",
        "ret",
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_initial(_to: *const ThreadContext) -> ! {
    core::arch::naked_asm!(
        "mov rsp, [rdi + 0]",
        "mov rbx, [rdi + 8]",
        "mov rbp, [rdi + 16]",
        "mov r12, [rdi + 24]",
        "mov r13, [rdi + 32]",
        "mov r14, [rdi + 40]",
        "mov r15, [rdi + 48]",
        "jmp [rdi + 56]",
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_nosave(_to: *const ThreadContext) -> ! {
    core::arch::naked_asm!(
        "mov rsp, [rdi + 0]",
        "mov rbx, [rdi + 8]",
        "mov rbp, [rdi + 16]",
        "mov r12, [rdi + 24]",
        "mov r13, [rdi + 32]",
        "mov r14, [rdi + 40]",
        "mov r15, [rdi + 48]",
        "jmp [rdi + 56]",
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_to_async(
    _from: *mut ThreadContext,
    _to: *const AsyncThreadContext,
) {
    core::arch::naked_asm!(
        "mov [rdi + 0], rsp",
        "mov [rdi + 8], rbx",
        "mov [rdi + 16], rbp",
        "mov [rdi + 24], r12",
        "mov [rdi + 32], r13",
        "mov [rdi + 40], r14",
        "mov [rdi + 48], r15",
        "lea rax, [rip + 2f]",
        "mov [rdi + 56], rax",
        "mov rdi, rsi",
        "jmp {restore}",
        "2:",
        "ret",
        restore = sym restore_async_context,
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn restore_async_context(_ctx: *const AsyncThreadContext) -> ! {
    core::arch::naked_asm!(
        "fxrstor64 [rdi + {fxsave}]",
        "mov rsp, [rdi + {stack_ptr}]",
        "pop r15",
        "pop r14",
        "pop r13",
        "pop r12",
        "pop r11",
        "pop r10",
        "pop r9",
        "pop r8",
        "pop rbp",
        "pop rdi",
        "pop rsi",
        "pop rdx",
        "pop rcx",
        "pop rbx",
        "pop rax",
        "iretq",
        stack_ptr = const offset_of!(AsyncThreadContext, stack_ptr),
        fxsave = const offset_of!(AsyncThreadContext, fxsave),
    )
}
