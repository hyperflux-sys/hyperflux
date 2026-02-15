use crate::thread::ThreadContext;

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch(_from: *mut ThreadContext, _to: *const ThreadContext) {
    core::arch::naked_asm!(
        // Save current context to 'from' (rdi)
        "mov [rdi + 0], rsp",
        "mov [rdi + 8], rbx",
        "mov [rdi + 16], rbp",
        "mov [rdi + 24], r12",
        "mov [rdi + 32], r13",
        "mov [rdi + 40], r14",
        "mov [rdi + 48], r15",
        // Save return address as rip
        "lea rax, [rip + 2f]",
        "mov [rdi + 56], rax",
        // Restore context from 'to' (rsi)
        "mov rsp, [rsi + 0]",
        "mov rbx, [rsi + 8]",
        "mov rbp, [rsi + 16]",
        "mov r12, [rsi + 24]",
        "mov r13, [rsi + 32]",
        "mov r14, [rsi + 40]",
        "mov r15, [rsi + 48]",
        // Jump to saved rip
        "jmp [rsi + 56]",
        "2:",
        "ret",
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_initial(_to: *const ThreadContext) {
    core::arch::naked_asm!(
        // Restore context from 'to' (rdi for first arg)
        "mov rsp, [rdi + 0]",
        "mov rbx, [rdi + 8]",
        "mov rbp, [rdi + 16]",
        "mov r12, [rdi + 24]",
        "mov r13, [rdi + 32]",
        "mov r14, [rdi + 40]",
        "mov r15, [rdi + 48]",
        // Jump to entry point
        "jmp [rdi + 56]",
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_nosave(_to: *const ThreadContext) {
    core::arch::naked_asm!(
        // Restore context from 'to' (rdi for first arg)
        "mov rsp, [rdi + 0]",
        "mov rbx, [rdi + 8]",
        "mov rbp, [rdi + 16]",
        "mov r12, [rdi + 24]",
        "mov r13, [rdi + 32]",
        "mov r14, [rdi + 40]",
        "mov r15, [rdi + 48]",
        // Jump to saved rip
        "jmp [rdi + 56]",
    )
}
