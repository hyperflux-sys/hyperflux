use core::mem::offset_of;

use crate::thread::{AsyncThreadContext, ThreadContext};

const THREAD_CONTEXT_RSP_OFFSET: usize = offset_of!(ThreadContext, rsp);
const THREAD_CONTEXT_RBX_OFFSET: usize = offset_of!(ThreadContext, rbx);
const THREAD_CONTEXT_RBP_OFFSET: usize = offset_of!(ThreadContext, rbp);
const THREAD_CONTEXT_R12_OFFSET: usize = offset_of!(ThreadContext, r12);
const THREAD_CONTEXT_R13_OFFSET: usize = offset_of!(ThreadContext, r13);
const THREAD_CONTEXT_R14_OFFSET: usize = offset_of!(ThreadContext, r14);
const THREAD_CONTEXT_R15_OFFSET: usize = offset_of!(ThreadContext, r15);
const THREAD_CONTEXT_RIP_OFFSET: usize = offset_of!(ThreadContext, rip);

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch(_from: *mut ThreadContext, _to: *const ThreadContext) {
    core::arch::naked_asm!(
        "mov [rdi + {rsp_offset}], rsp",
        "mov [rdi + {rbx_offset}], rbx",
        "mov [rdi + {rbp_offset}], rbp",
        "mov [rdi + {r12_offset}], r12",
        "mov [rdi + {r13_offset}], r13",
        "mov [rdi + {r14_offset}], r14",
        "mov [rdi + {r15_offset}], r15",
        "lea rax, [rip + 2f]",
        "mov [rdi + {rip_offset}], rax",
        "mov rsp, [rsi + {rsp_offset}]",
        "mov rbx, [rsi + {rbx_offset}]",
        "mov rbp, [rsi + {rbp_offset}]",
        "mov r12, [rsi + {r12_offset}]",
        "mov r13, [rsi + {r13_offset}]",
        "mov r14, [rsi + {r14_offset}]",
        "mov r15, [rsi + {r15_offset}]",
        "sti",
        "jmp [rsi + {rip_offset}]",
        "2:",
        "ret",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
    )
}

/// Saves the current context and jumps to `to` without reenabling local IRQs.
/// Used for uThread-to-scheduler handoff, where the scheduler must repair
/// stack ownership before forced-preempt delivery can observe the vCPU again.
#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_noirq(
    _from: *mut ThreadContext,
    _to: *const ThreadContext,
) {
    core::arch::naked_asm!(
        "mov [rdi + {rsp_offset}], rsp",
        "mov [rdi + {rbx_offset}], rbx",
        "mov [rdi + {rbp_offset}], rbp",
        "mov [rdi + {r12_offset}], r12",
        "mov [rdi + {r13_offset}], r13",
        "mov [rdi + {r14_offset}], r14",
        "mov [rdi + {r15_offset}], r15",
        "lea rax, [rip + 2f]",
        "mov [rdi + {rip_offset}], rax",
        "mov rsp, [rsi + {rsp_offset}]",
        "mov rbx, [rsi + {rbx_offset}]",
        "mov rbp, [rsi + {rbp_offset}]",
        "mov r12, [rsi + {r12_offset}]",
        "mov r13, [rsi + {r13_offset}]",
        "mov r14, [rsi + {r14_offset}]",
        "mov r15, [rsi + {r15_offset}]",
        "jmp [rsi + {rip_offset}]",
        "2:",
        "ret",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
    )
}

#[unsafe(naked)]
#[allow(dead_code)]
pub unsafe extern "C" fn context_switch_initial(_to: *const ThreadContext) -> ! {
    core::arch::naked_asm!(
        "mov rsp, [rdi + {rsp_offset}]",
        "mov rbx, [rdi + {rbx_offset}]",
        "mov rbp, [rdi + {rbp_offset}]",
        "mov r12, [rdi + {r12_offset}]",
        "mov r13, [rdi + {r13_offset}]",
        "mov r14, [rdi + {r14_offset}]",
        "mov r15, [rdi + {r15_offset}]",
        "sti",
        "jmp [rdi + {rip_offset}]",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
    )
}

#[unsafe(naked)]
#[allow(dead_code)]
pub unsafe extern "C" fn context_switch_nosave(_to: *const ThreadContext) -> ! {
    core::arch::naked_asm!(
        "mov rsp, [rdi + {rsp_offset}]",
        "mov rbx, [rdi + {rbx_offset}]",
        "mov rbp, [rdi + {rbp_offset}]",
        "mov r12, [rdi + {r12_offset}]",
        "mov r13, [rdi + {r13_offset}]",
        "mov r14, [rdi + {r14_offset}]",
        "mov r15, [rdi + {r15_offset}]",
        "sti",
        "jmp [rdi + {rip_offset}]",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
    )
}

/// One-way jump to `to` without reenabling local IRQs.
/// Used when the current uThread context must not be resumed, such as forced
/// preempt completion and thread exit.
#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_nosave_noirq(_to: *const ThreadContext) -> ! {
    core::arch::naked_asm!(
        "mov rsp, [rdi + {rsp_offset}]",
        "mov rbx, [rdi + {rbx_offset}]",
        "mov rbp, [rdi + {rbp_offset}]",
        "mov r12, [rdi + {r12_offset}]",
        "mov r13, [rdi + {r13_offset}]",
        "mov r14, [rdi + {r14_offset}]",
        "mov r15, [rdi + {r15_offset}]",
        "jmp [rdi + {rip_offset}]",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
    )
}

#[unsafe(naked)]
pub unsafe extern "C" fn context_switch_to_async(
    _from: *mut ThreadContext,
    _to: *const AsyncThreadContext,
) {
    core::arch::naked_asm!(
        "cli",
        "mov [rdi + {rsp_offset}], rsp",
        "mov [rdi + {rbx_offset}], rbx",
        "mov [rdi + {rbp_offset}], rbp",
        "mov [rdi + {r12_offset}], r12",
        "mov [rdi + {r13_offset}], r13",
        "mov [rdi + {r14_offset}], r14",
        "mov [rdi + {r15_offset}], r15",
        "lea rax, [rip + 2f]",
        "mov [rdi + {rip_offset}], rax",
        "mov rdi, rsi",
        "jmp {restore}",
        "2:",
        "ret",
        rsp_offset = const THREAD_CONTEXT_RSP_OFFSET,
        rbx_offset = const THREAD_CONTEXT_RBX_OFFSET,
        rbp_offset = const THREAD_CONTEXT_RBP_OFFSET,
        r12_offset = const THREAD_CONTEXT_R12_OFFSET,
        r13_offset = const THREAD_CONTEXT_R13_OFFSET,
        r14_offset = const THREAD_CONTEXT_R14_OFFSET,
        r15_offset = const THREAD_CONTEXT_R15_OFFSET,
        rip_offset = const THREAD_CONTEXT_RIP_OFFSET,
        restore = sym restore_async_context,
    )
}

/// Loads the registers that `save_vectors!` saved. `rax` and `rdx` are free here.
#[cfg(not(feature = "avx2"))]
macro_rules! restore_vectors {
    () => {
        "fxrstor64 [rdi + {vectors}]"
    };
}
#[cfg(feature = "avx2")]
macro_rules! restore_vectors {
    () => {
        "mov eax, {saved}
         xor edx, edx
         xrstor64 [rdi + {vectors}]"
    };
}

#[unsafe(naked)]
pub unsafe extern "C" fn restore_async_context(_ctx: *const AsyncThreadContext) -> ! {
    core::arch::naked_asm!(
        "cli",
        restore_vectors!(),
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
        vectors = const offset_of!(AsyncThreadContext, vectors),
        #[cfg(feature = "avx2")]
        saved = const crate::avx::SAVED_REGISTERS,
    )
}
