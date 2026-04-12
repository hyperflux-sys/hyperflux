#[inline(always)]
pub fn spin_loop() {
    core::hint::spin_loop();
}
