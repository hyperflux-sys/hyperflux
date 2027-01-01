//! AVX registers, for programs that enable the feature `avx2`.
//!
//! The CPU rejects AVX instructions until the operating system says that it saves
//! their registers. With the feature, FluxOS does so on every vCPU, and a forced
//! preemption saves them. Other switches between threads happen in function calls,
//! which may change all of these registers.

#[cfg(target_feature = "avx512f")]
compile_error!("FluxOS does not save AVX-512 registers. Compile without `avx512f`.");

#[cfg(all(target_feature = "avx", not(feature = "avx2")))]
compile_error!(
    "The program is compiled with AVX instructions, but FluxOS does not save their \
     registers unless its feature `avx2` is enabled: \
     hyperflux-fluxos = { ..., features = [\"avx2\"] }"
);

/// What a forced preemption saves: x87, SSE and AVX registers, as bits of `XCR0`.
#[cfg(feature = "avx2")]
pub(crate) const SAVED_REGISTERS: u32 = 0b111;

/// Whether the CPU has AVX, for code that asks on every call. It must not be in `.bss`,
/// which FluxOS clears after the first vCPU has set this.
#[cfg(feature = "avx2")]
#[unsafe(link_section = ".data.fluxos_read_mostly")]
pub(crate) static IS_ON: core::sync::atomic::AtomicBool =
    core::sync::atomic::AtomicBool::new(false);

/// Turns AVX on for this vCPU. On a CPU without it, only SSE registers are saved, and
/// programs that ask the CPU before they use AVX still work.
#[cfg(feature = "avx2")]
pub(crate) fn enable() {
    use core::arch::asm;

    const HAS_XSAVE: u32 = 1 << 26;
    const HAS_AVX: u32 = 1 << 28;
    const CR4_OSXSAVE: u64 = 1 << 18;
    const WITHOUT_AVX: u32 = 0b011;

    let features = core::arch::x86_64::__cpuid(1).ecx;
    assert!(
        features & HAS_XSAVE != 0,
        "the feature `avx2` needs a CPU with XSAVE"
    );
    let registers = if features & HAS_AVX != 0 {
        SAVED_REGISTERS
    } else {
        WITHOUT_AVX
    };
    // SAFETY: the CPU has all of `registers`, and nothing uses AVX yet.
    unsafe {
        asm!(
            "mov {cr4}, cr4",
            "or {cr4}, {osxsave}",
            "mov cr4, {cr4}",
            "xsetbv",
            cr4 = out(reg) _,
            osxsave = const CR4_OSXSAVE,
            in("ecx") 0,
            in("eax") registers,
            in("edx") 0,
            options(nostack),
        );
    }
    IS_ON.store(
        registers == SAVED_REGISTERS,
        core::sync::atomic::Ordering::Relaxed,
    );
}

#[cfg(feature = "avx2")]
fn is_on() -> bool {
    let registers: u32;
    // SAFETY: `enable` has made the instruction available.
    unsafe {
        core::arch::asm!("xgetbv", in("ecx") 0, out("eax") registers, out("edx") _,
            options(nomem, nostack, preserves_flags));
    }
    registers == SAVED_REGISTERS
}

/// Clears the upper halves of the AVX registers. SSE instructions are slow while an
/// interrupted thread's values are in them.
#[cfg(feature = "avx2")]
pub(crate) fn clear_upper_halves() {
    if is_on() {
        // SAFETY: AVX is on. The lower halves keep their values.
        unsafe { core::arch::asm!("vzeroupper", options(nomem, nostack, preserves_flags)) };
    }
}

/// Why the CPU rejected the instruction that starts with `code`.
pub(crate) fn explain_invalid_instruction(code: impl IntoIterator<Item = u8>) -> &'static str {
    // Prefixes for a segment or the size of an address.
    let is_prefix = |byte: &u8| matches!(byte, 0x26 | 0x2e | 0x36 | 0x3e | 0x64 | 0x65 | 0x67);
    match code.into_iter().find(|byte| !is_prefix(byte)) {
        Some(0xc4 | 0xc5) if cfg!(feature = "avx2") => {
            "an AVX instruction that this CPU does not have"
        }
        Some(0xc4 | 0xc5) => {
            "an AVX instruction, but FluxOS was built without support for it. Enable the \
             feature `avx2` of hyperflux-fluxos"
        }
        Some(0x62) => "an AVX-512 instruction, which FluxOS does not support",
        _ => "an invalid instruction",
    }
}

#[cfg(test)]
mod tests {
    use super::explain_invalid_instruction as explain;

    #[test]
    fn invalid_instructions_are_explained() {
        // vpaddd ymm0, ymm0, ymm1, and vpbroadcastd ymm0, fs:[eax]
        for avx in [
            &[0xc5, 0xfd, 0xfe, 0xc1][..],
            &[0x64, 0x67, 0xc4, 0xe2, 0x7d, 0x58, 0x00],
        ] {
            assert!(explain(avx.iter().copied()).starts_with("an AVX instruction"));
        }
        // vpaddd zmm0, zmm0, zmm1
        assert!(explain([0x62, 0xf1, 0x7d, 0x48, 0xfe, 0xc1]).contains("AVX-512"));
        // ud2
        assert_eq!(explain([0x0f, 0x0b]), "an invalid instruction");
    }
}
