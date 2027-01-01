/*
 * The linker script for every FluxOS guest. build.rs copies it to OUT_DIR
 * with the @…@ offsets filled in and adds OUT_DIR to the linker search path,
 * so guests link with `-Tfluxos.ld` and need no copy of their own.
 *
 * The offsets are 0 unless FLUXOS_LAYOUT_TEXT_PAD, FLUXOS_LAYOUT_DATA_PAD or
 * FLUXOS_LAYOUT_BSS_PAD is set when the guest is built. They move code, data
 * and BSS by that many bytes, to test whether performance depends on where
 * the linker happens to place things. See AGENTS.md.
 *
 * The parts between @STD_BEGIN@ and @STD_END@ are only for guests that use the
 * Rust standard library.
 */
OUTPUT_FORMAT("elf64-x86-64")
ENTRY(_start)

SECTIONS
{
    /* Must match GUEST_CODE_START in hyperflux-common/src/layout.rs (0x200000) */
    . = 0x200000;

    .text : {
        *(.text._start)
        . += @FLUXOS_LAYOUT_TEXT_PAD@;
        *(.text .text.*)
    }

    .rodata : {
        *(.rodata .rodata.*)
    }

    /* @STD_BEGIN@
     * The initial values of thread-local variables: .tdata, then as many zeros
     * as .tbss is long, which takes no space here. FluxOS copies them for every
     * thread; see src/tls.rs.
     */
    . = ALIGN(128);
    .tdata : {
        __fluxos_tls_start = .;
        *(.tdata .tdata.*)
        __fluxos_tls_data_end = .;
    }
    .tbss : {
        *(.tbss .tbss.*)
        __fluxos_tls_end = .;
    }
    __fluxos_tls_align = MAX(ALIGNOF(.tdata), ALIGNOF(.tbss));
    ASSERT(__fluxos_tls_align <= 128, "a thread-local variable is aligned to more than 128 bytes")
    /* They are on the stack of each thread. */
    ASSERT(__fluxos_tls_end - __fluxos_tls_start <= 64K, "the thread-local variables need more than 64 KB")

    /*
     * The functions that are registered to run before main, in the order in which
     * they run: first those with a priority. Then those to run after main, which run
     * from the last to the first. See src/std_support.rs.
     */
    .init_array : {
        . = ALIGN(8);
        __fluxos_init_array_start = .;
        KEEP(*(SORT_BY_INIT_PRIORITY(.init_array.*)))
        KEEP(*(.init_array))
        __fluxos_init_array_end = .;
    }
    .fini_array : {
        . = ALIGN(8);
        __fluxos_fini_array_start = .;
        KEEP(*(SORT_BY_INIT_PRIORITY(.fini_array.*)))
        KEEP(*(.fini_array))
        __fluxos_fini_array_end = .;
    }
    /* A few compilers use these instead, and expect the opposite order. */
    .ctors : { KEEP(*(.ctors .ctors.*)) }
    ASSERT(SIZEOF(.ctors) == 0, "FluxOS runs functions before main only from .init_array, not from .ctors")
    .dtors : { KEEP(*(.dtors .dtors.*)) }
    ASSERT(SIZEOF(.dtors) == 0, "FluxOS runs functions after main only from .fini_array, not from .dtors")
    /* @STD_END@ */

    /*
     * FluxOS statics that are set once and then read on hot paths, marked
     * #[unsafe(link_section = ".data.fluxos_read_mostly")]. They fill whole
     * 128-byte blocks of their own, so a frequently written static, FluxOS's
     * or the application's, never shares their cache lines.
     */
    .data : {
        . = ALIGN(128);
        __fluxos_read_mostly_start = .;
        *(.data.fluxos_read_mostly)
        . = ALIGN(128);
        __fluxos_read_mostly_end = .;
        . += @FLUXOS_LAYOUT_DATA_PAD@;
        *(.data .data.*)
    }

    /*
     * Boot clears everything from __bss_start to __bss_end. Set the start inside
     * the section: the linker puts writable sections that this script does not
     * list right before .bss, and they must keep their contents.
     */
    .bss : {
        __bss_start = .;
        . += @FLUXOS_LAYOUT_BSS_PAD@;
        *(.bss .bss.*)
        *(COMMON)
        /* @STD_BEGIN@ */
        /* At least max_block_size() in src/tls.rs. */
        . = ALIGN(128);
        . += __fluxos_tls_end - __fluxos_tls_start + 3 * 128;
        __fluxos_boot_tls_end = .;
        /* @STD_END@ */
    }
    __bss_end = .;

    /DISCARD/ : {
        *(.eh_frame)
        *(.note*)
        *(.comment*)
    }
}
