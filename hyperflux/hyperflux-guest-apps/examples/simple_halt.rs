#![no_std]
#![no_main]

use core::arch::asm;
use core::panic::PanicInfo;

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    // Signal VM shutdown via SHUTDOWN_PORT (0x520)
    unsafe {
        core::arch::asm!(
            "out dx, al",
            in("dx") 0x520u16,
            in("al") 0u8,
            options(nomem, nostack),
        );
    }
    loop {
        unsafe { asm!("hlt") }
    }
}
