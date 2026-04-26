use core::arch::asm;
use core::mem::{offset_of, size_of};
use core::sync::atomic::{AtomicU8, Ordering};

use hyperflux_common::{FORCED_PREEMPT_VECTOR, PAGE_SIZE};

use crate::percpu::PerVcpu;
use crate::sched::{Scheduler, complete_forced_preempt};
use crate::thread::{AsyncThreadContext, Thread};

const KERNEL_CODE_SELECTOR: u16 = 0x8;
const INTERRUPT_GATE_TYPE: u8 = 0x8F;

const CURRENT_THREAD_OFFSET: usize =
    offset_of!(PerVcpu, scheduler) + offset_of!(Scheduler, current);
const PREEMPT_COUNT_OFFSET: usize = offset_of!(PerVcpu, preempt_count);
const PREEMPT_PENDING_OFFSET: usize = offset_of!(PerVcpu, preempt_pending);
const PREEMPT_HANDLER_ACTIVE_OFFSET: usize = offset_of!(PerVcpu, preempt_handler_active);
const THREAD_ASYNC_STACK_PTR_OFFSET: usize =
    offset_of!(Thread, async_context) + offset_of!(AsyncThreadContext, stack_ptr);
const THREAD_ASYNC_FXSAVE_OFFSET: usize =
    offset_of!(Thread, async_context) + offset_of!(AsyncThreadContext, fxsave);
const THREAD_STACK_BASE_OFFSET: usize = offset_of!(Thread, stack_base);
const THREAD_STACK_SIZE_OFFSET: usize = offset_of!(Thread, stack_size);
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
    unsafe {
        asm!("cli", options(nomem, nostack, preserves_flags));
    }
}

#[inline]
pub fn local_irq_enable() {
    unsafe {
        asm!("sti", options(nomem, nostack, preserves_flags));
    }
}

pub fn init_interrupts() {
    // Cooperative-only ablation: under the
    // `cooperative-only` feature the forced-preempt IDT vector is installed
    // with an inert naked-asm stub that does nothing but `iretq`. This is
    // the *functional disable* variant from
    // `docs/reference/cooperative-only-ablation.md` §3.3 — the vector stays in
    // the IDT so the ABI is stable and a stray IPI will not crash FluxOS,
    // but the handler never dispatches into the scheduler. In practice the
    // IPI is also never injected (see surface #1 in Fluxion), so the inert
    // handler is belt-and-braces.
    #[cfg(not(feature = "cooperative-only"))]
    let handler_addr = forced_preempt_handler_entry as usize;
    #[cfg(feature = "cooperative-only")]
    let handler_addr = forced_preempt_handler_inert as usize;

    match IDT_INIT.compare_exchange(
        IDT_UNINITIALIZED,
        IDT_INITIALIZING,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => unsafe {
            IDT[FORCED_PREEMPT_VECTOR as usize] = IdtEntry::new(handler_addr);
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
        "jz 2f",
        "cmp byte ptr gs:[{handler_active}], 0",
        "jne 2f",
        "cmp dword ptr gs:[{preempt_count}], 0",
        "jne 2f",
        "mov rbx, [rax + {stack_base}]",
        "test rbx, rbx",
        "jz 2f",
        "mov rcx, [rax + {stack_size}]",
        "add rcx, rbx",
        "add rbx, {guard_size}",
        "cmp rsp, rbx",
        "jb 2f",
        "lea rdx, [rsp + {async_frame_bytes}]",
        "cmp rdx, rcx",
        "ja 2f",
        "mov byte ptr gs:[{handler_active}], 1",
        "mov byte ptr gs:[{preempt_pending}], 0",
        "fxsave64 [rax + {fxsave}]",
        "mov [rax + {stack_ptr}], rsp",
        "mov rdi, rax",
        "call {dispatch}",
        "ud2",
        "2:",
        "mov byte ptr gs:[{preempt_pending}], 1",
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
        stack_ptr = const THREAD_ASYNC_STACK_PTR_OFFSET,
        fxsave = const THREAD_ASYNC_FXSAVE_OFFSET,
        stack_base = const THREAD_STACK_BASE_OFFSET,
        stack_size = const THREAD_STACK_SIZE_OFFSET,
        guard_size = const PAGE_SIZE,
        async_frame_bytes = const ASYNC_INTERRUPT_FRAME_BYTES,
        dispatch = sym complete_forced_preempt,
    )
}
