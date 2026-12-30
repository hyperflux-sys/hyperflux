use core::arch::asm;
use core::mem::{offset_of, size_of};
use core::sync::atomic::{AtomicU8, Ordering};

use hyperflux_common::{FORCED_PREEMPT_VECTOR, PAGE_SIZE};

use crate::percpu::{CURRENT_THREAD_OFFSET, PREEMPT_COUNT_OFFSET, PREEMPT_OWNER_THREAD, PerVcpu};
use crate::sched::complete_forced_preempt;
use crate::thread::{AsyncThreadContext, Thread};

const KERNEL_CODE_SELECTOR: u16 = 0x8;
/// The CPU does not know an instruction, or FluxOS has not turned it on.
const INVALID_OPCODE_VECTOR: usize = 6;
const INTERRUPT_GATE_TYPE: u8 = 0x8F;

const PREEMPT_PENDING_OFFSET: usize = offset_of!(PerVcpu, preempt_pending);
const PREEMPT_HANDLER_ACTIVE_OFFSET: usize = offset_of!(PerVcpu, preempt_handler_active);
const PREEMPT_OWNER_STATE_OFFSET: usize = offset_of!(PerVcpu, preempt_owner_state);
const THREAD_ASYNC_STACK_PTR_OFFSET: usize =
    offset_of!(Thread, async_context) + offset_of!(AsyncThreadContext, stack_ptr);
const THREAD_ASYNC_VECTORS_OFFSET: usize =
    offset_of!(Thread, async_context) + offset_of!(AsyncThreadContext, vectors);
const THREAD_STACK_BASE_OFFSET: usize = offset_of!(Thread, stack_base);
const THREAD_STACK_SIZE_OFFSET: usize = offset_of!(Thread, stack_size);
const PREEMPT_STACK_TOP_OFFSET: usize = offset_of!(PerVcpu, preempt_stack_top);
const ASYNC_INTERRUPT_FRAME_BYTES: usize = (15 + 3) * 8;

#[repr(C, packed)]
#[derive(Clone, Copy)]
struct IdtEntry {
    offset_low: u16,
    selector: u16,
    ist: u8,
    type_attr: u8,
    offset_mid: u16,
    offset_high: u32,
    zero: u32,
}

impl IdtEntry {
    const fn missing() -> Self {
        Self {
            offset_low: 0,
            selector: 0,
            ist: 0,
            type_attr: 0,
            offset_mid: 0,
            offset_high: 0,
            zero: 0,
        }
    }

    fn new(handler: usize) -> Self {
        Self {
            offset_low: handler as u16,
            selector: KERNEL_CODE_SELECTOR,
            ist: 0,
            type_attr: INTERRUPT_GATE_TYPE,
            offset_mid: (handler >> 16) as u16,
            offset_high: (handler >> 32) as u32,
            zero: 0,
        }
    }
}

#[repr(C, packed)]
struct IdtPointer {
    limit: u16,
    base: u64,
}

const IDT_UNINITIALIZED: u8 = 0;
const IDT_INITIALIZING: u8 = 1;
const IDT_READY: u8 = 2;

static IDT_INIT: AtomicU8 = AtomicU8::new(IDT_UNINITIALIZED);
static mut IDT: [IdtEntry; 256] = [IdtEntry::missing(); 256];

#[inline]
pub fn local_irq_disable() {
    #[cfg(not(test))]
    unsafe {
        asm!("cli", options(nostack));
    }
}

/// Disables local IRQs and returns whether they were enabled.
#[inline]
pub fn local_irq_save() -> bool {
    #[cfg(not(test))]
    {
        let rflags: u64;
        unsafe {
            asm!("pushfq", "pop {}", "cli", out(reg) rflags);
        }
        rflags & (1 << 9) != 0
    }
    #[cfg(test)]
    false
}

#[inline]
pub fn local_irq_enable() {
    #[cfg(not(test))]
    unsafe {
        asm!("sti", options(nostack));
    }
}

pub fn init_interrupts() {
    // Under the `cooperative-only` feature the forced-preempt IDT vector is
    // installed with an inert naked-asm stub that does nothing but `iretq`
    // (`docs/reference/cooperative-only-ablation.md` §3.3). The vector stays in
    // the IDT so the ABI is stable and a stray IPI will not crash FluxOS, but
    // the handler never dispatches into the scheduler. Fluxion does not inject
    // the IPI in this build either.
    #[cfg(not(feature = "cooperative-only"))]
    let handler_addr = forced_preempt_handler_entry as *const () as usize;
    #[cfg(feature = "cooperative-only")]
    let handler_addr = forced_preempt_handler_inert as *const () as usize;

    match IDT_INIT.compare_exchange(
        IDT_UNINITIALIZED,
        IDT_INITIALIZING,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => unsafe {
            IDT[FORCED_PREEMPT_VECTOR as usize] = IdtEntry::new(handler_addr);
            IDT[INVALID_OPCODE_VECTOR] = IdtEntry::new(invalid_opcode_entry as *const () as usize);
            IDT_INIT.store(IDT_READY, Ordering::Release);
        },
        Err(IDT_READY) => {}
        Err(IDT_INITIALIZING) => {
            while IDT_INIT.load(Ordering::Acquire) != IDT_READY {
                core::hint::spin_loop();
            }
        }
        Err(_) => unreachable!("invalid IDT init state"),
    }

    let idtr = IdtPointer {
        limit: (size_of::<[IdtEntry; 256]>() - 1) as u16,
        base: core::ptr::addr_of!(IDT) as u64,
    };
    unsafe {
        asm!("lidt [{}]", in(reg) &idtr, options(readonly, nostack, preserves_flags));
    }
}

/// Inert forced-preempt handler used only under the `cooperative-only`
/// ablation build. Returns immediately via `iretq`
/// without touching the scheduler. Kept as a separate naked symbol so the
/// default-build handler below is byte-identical across build modes.
/// See `docs/reference/cooperative-only-ablation.md` §3.3.
#[cfg(feature = "cooperative-only")]
#[unsafe(naked)]
unsafe extern "C" fn forced_preempt_handler_inert() -> ! {
    core::arch::naked_asm!("iretq")
}

/// The stack pointer points to the address of the instruction. The CPU aligned the
/// stack before it pushed five words.
#[unsafe(naked)]
unsafe extern "C" fn invalid_opcode_entry() -> ! {
    core::arch::naked_asm!(
        "cli",
        "cld",
        "mov rdi, [rsp]",
        "and rsp, -16",
        "call {report}",
        "ud2",
        report = sym report_invalid_opcode,
    )
}

/// Without this, the VM would end without a message.
extern "C" fn report_invalid_opcode(instruction: *const u8) -> ! {
    // SAFETY: the CPU has just fetched the instruction from there.
    let code = (0..15).map(|index| unsafe { instruction.add(index).read_volatile() });
    let explanation = crate::avx::explain_invalid_instruction(code);
    crate::crash(format_args!(
        "the program used {explanation} (at {instruction:p})"
    ))
}

/// Saves the vector registers of the thread in `rax`. The interrupted code's `rcx` and
/// `rdx` are on the stack.
#[cfg(not(feature = "avx2"))]
macro_rules! save_vectors {
    () => {
        "fxsave64 [rax + {vectors}]"
    };
}
// Not `xsaveopt64`: it leaves out what it thinks is still in memory since this vCPU
// loaded it. Threads move between vCPUs, and their memory is used again.
#[cfg(feature = "avx2")]
macro_rules! save_vectors {
    () => {
        "mov rcx, rax
         mov eax, {saved}
         xor edx, edx
         xsave64 [rcx + {vectors}]
         mov rax, rcx"
    };
}

#[unsafe(naked)]
unsafe extern "C" fn forced_preempt_handler_entry() -> ! {
    core::arch::naked_asm!(
        "cli",
        "push rax",
        "push rbx",
        "push rcx",
        "push rdx",
        "push rsi",
        "push rdi",
        "push rbp",
        "push r8",
        "push r9",
        "push r10",
        "push r11",
        "push r12",
        "push r13",
        "push r14",
        "push r15",
        "cld",
        "mov rax, gs:[{current_thread}]",
        "test rax, rax",
        "jz 3f",
        "cmp byte ptr gs:[{owner_state}], {owner_thread}",
        "jne 3f",
        "cmp byte ptr gs:[{handler_active}], 0",
        "jne 4f",
        "cmp dword ptr gs:[{preempt_count}], 0",
        "jne 4f",
        "mov rdx, gs:[{preempt_stack_top}]",
        "test rdx, rdx",
        "jz 3f",
        "mov rbx, [rax + {stack_base}]",
        "test rbx, rbx",
        "jz 3f",
        "mov rcx, [rax + {stack_size}]",
        "add rcx, rbx",
        "add rbx, {guard_size}",
        "cmp rsp, rbx",
        "jb 3f",
        "lea rdx, [rsp + {async_frame_bytes}]",
        "cmp rdx, rcx",
        "ja 3f",
        "mov byte ptr gs:[{handler_active}], 1",
        "mov byte ptr gs:[{preempt_pending}], 0",
        save_vectors!(),
        "mov [rax + {stack_ptr}], rsp",
        "mov rdi, rax",
        "mov rdx, gs:[{preempt_stack_top}]",
        "mov rsp, rdx",
        "and rsp, -16",
        "call {dispatch}",
        "ud2",
        "4:",
        "mov byte ptr gs:[{preempt_pending}], 1",
        "jmp 5f",
        "3:",
        "mov byte ptr gs:[{preempt_pending}], 0",
        "5:",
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
        current_thread = const CURRENT_THREAD_OFFSET,
        preempt_count = const PREEMPT_COUNT_OFFSET,
        preempt_pending = const PREEMPT_PENDING_OFFSET,
        handler_active = const PREEMPT_HANDLER_ACTIVE_OFFSET,
        owner_state = const PREEMPT_OWNER_STATE_OFFSET,
        owner_thread = const PREEMPT_OWNER_THREAD,
        stack_ptr = const THREAD_ASYNC_STACK_PTR_OFFSET,
        vectors = const THREAD_ASYNC_VECTORS_OFFSET,
        #[cfg(feature = "avx2")]
        saved = const crate::avx::SAVED_REGISTERS,
        stack_base = const THREAD_STACK_BASE_OFFSET,
        stack_size = const THREAD_STACK_SIZE_OFFSET,
        preempt_stack_top = const PREEMPT_STACK_TOP_OFFSET,
        guard_size = const PAGE_SIZE,
        async_frame_bytes = const ASYNC_INTERRUPT_FRAME_BYTES,
        dispatch = sym complete_forced_preempt,
    )
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ForcedPreemptEntryAction {
    Save,
    Defer,
    Drop,
}

#[cfg(test)]
fn forced_preempt_entry_action(
    current_present: bool,
    owner_state: u8,
    handler_active: bool,
    preempt_count: u32,
    stack_base_present: bool,
    interrupted_frame_on_current_stack: bool,
) -> ForcedPreemptEntryAction {
    if !current_present || owner_state != PREEMPT_OWNER_THREAD {
        return ForcedPreemptEntryAction::Drop;
    }
    if handler_active || preempt_count != 0 {
        return ForcedPreemptEntryAction::Defer;
    }
    if !stack_base_present || !interrupted_frame_on_current_stack {
        return ForcedPreemptEntryAction::Drop;
    }
    ForcedPreemptEntryAction::Save
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::percpu::{
        PREEMPT_OWNER_SCHEDULER, PREEMPT_OWNER_SWITCHING_TO_SCHEDULER,
        PREEMPT_OWNER_SWITCHING_TO_THREAD,
    };

    #[test]
    fn forced_preempt_saves_only_for_running_thread_stack() {
        assert_eq!(
            forced_preempt_entry_action(true, PREEMPT_OWNER_THREAD, false, 0, true, true),
            ForcedPreemptEntryAction::Save
        );
    }

    #[test]
    fn forced_preempt_drops_scheduler_and_handoff_windows() {
        for owner in [
            PREEMPT_OWNER_SCHEDULER,
            PREEMPT_OWNER_SWITCHING_TO_SCHEDULER,
            PREEMPT_OWNER_SWITCHING_TO_THREAD,
        ] {
            assert_eq!(
                forced_preempt_entry_action(true, owner, false, 0, true, true),
                ForcedPreemptEntryAction::Drop
            );
        }
        assert_eq!(
            forced_preempt_entry_action(false, PREEMPT_OWNER_THREAD, false, 0, true, true),
            ForcedPreemptEntryAction::Drop
        );
    }

    #[test]
    fn forced_preempt_defers_only_for_coherent_preempt_disabled_thread() {
        assert_eq!(
            forced_preempt_entry_action(true, PREEMPT_OWNER_THREAD, false, 1, true, true),
            ForcedPreemptEntryAction::Defer
        );
        assert_eq!(
            forced_preempt_entry_action(true, PREEMPT_OWNER_THREAD, true, 0, true, true),
            ForcedPreemptEntryAction::Defer
        );
    }

    #[test]
    fn forced_preempt_drops_non_thread_stack_instead_of_poisoning_next_thread() {
        assert_eq!(
            forced_preempt_entry_action(true, PREEMPT_OWNER_THREAD, false, 0, true, false),
            ForcedPreemptEntryAction::Drop
        );
        assert_eq!(
            forced_preempt_entry_action(true, PREEMPT_OWNER_THREAD, false, 0, false, true),
            ForcedPreemptEntryAction::Drop
        );
    }
}
