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

    .data : {
        . += @FLUXOS_LAYOUT_DATA_PAD@;
        *(.data .data.*)
    }

    __bss_start = .;
    .bss : {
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
