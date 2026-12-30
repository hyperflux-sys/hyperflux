/*
 * The linker script for every FluxOS guest. build.rs copies it to OUT_DIR
 * with the @…@ offsets filled in and adds OUT_DIR to the linker search path,
 * so guests link with `-Tfluxos.ld` and need no copy of their own.
 *
 * The offsets are 0 unless FLUXOS_LAYOUT_TEXT_PAD, FLUXOS_LAYOUT_DATA_PAD or
 * FLUXOS_LAYOUT_BSS_PAD is set when the guest is built. They move code, data
 * and BSS by that many bytes, to test whether performance depends on where
 * the linker happens to place things. See AGENTS.md.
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
    }
    __bss_end = .;

    /DISCARD/ : {
        *(.eh_frame)
        *(.note*)
        *(.comment*)
    }
}
