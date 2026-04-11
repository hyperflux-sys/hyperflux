OUTPUT_FORMAT("elf64-x86-64")
ENTRY(_start)

SECTIONS
{
    /* Must match GUEST_CODE_START in hyperflux-common/src/layout.rs (0x200000) */
    . = 0x200000;
    
    .text : {
        *(.text._start)
        *(.text .text.*)
    }
    
    .rodata : {
        *(.rodata .rodata.*)
    }
    
    .data : {
        *(.data .data.*)
    }
    
    __bss_start = .;
    .bss : {
        *(.bss .bss.*)
    }
    __bss_end = .;
    
    /DISCARD/ : {
        *(.eh_frame)
        *(.note*)
        *(.comment*)
    }
}
