//! Uses AVX registers in the way that its argument names.

use hyperflux_fluxos as _;

use std::arch::asm;
use std::hint::black_box;
use std::thread;

fn main() {
    let detected = is_x86_feature_detected!("avx2");
    println!("AVX2 detected: {detected}");
    match std::env::args().nth(1).as_deref() {
        Some("detect") => {}
        // SAFETY: none. The test wants to see what FluxOS does if this is wrong.
        Some("use") => println!("sum: {}", unsafe { add(black_box(20), black_box(22)) }),
        Some("preempted") => {
            assert!(detected);
            let threads: Vec<_> = (0..4)
                .map(|number| thread::spawn(move || keep_registers(number)))
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
        }
        other => panic!("unknown argument: {other:?}"),
    }
}

/// In assembly, because the compiler would not need AVX for this.
#[target_feature(enable = "avx2")]
fn add(a: i32, b: i32) -> i32 {
    let mut sums = [0; 8];
    // SAFETY: there is room for 8 numbers.
    unsafe {
        asm!(
            "vmovd xmm0, {a:e}",
            "vmovd xmm1, {b:e}",
            "vpbroadcastd ymm0, xmm0",
            "vpbroadcastd ymm1, xmm1",
            "vpaddd ymm0, ymm0, ymm1",
            "vmovdqu [{sums}], ymm0",
            a = in(reg) a,
            b = in(reg) b,
            sums = in(reg) sums.as_mut_ptr(),
            out("ymm0") _,
            out("ymm1") _,
            options(nostack),
        );
    }
    sums[7]
}

/// Checks forever that all registers keep both halves. Never gives up the vCPU.
fn keep_registers(number: u8) {
    let expected: [u8; 512] = std::array::from_fn(|index| number ^ (index as u8) ^ 0x55);
    for round in 0_u64.. {
        let mut found = [0_u8; 512];
        // SAFETY: AVX2 is there, and both blocks have room for 16 registers.
        unsafe { hold(&expected, &mut found, 500_000) };
        assert!(found == expected, "lost registers: {found:x?}");
        if round.is_multiple_of(50) {
            println!("thread {number} finished part {}", round / 50);
        }
    }
}

/// Loads all 16 registers, waits, and stores them.
#[target_feature(enable = "avx2")]
unsafe fn hold(from: &[u8; 512], to: &mut [u8; 512], rounds: u64) {
    unsafe {
        asm!(
            "vmovdqu ymm0, [{from} + 0]",
            "vmovdqu ymm1, [{from} + 32]",
            "vmovdqu ymm2, [{from} + 64]",
            "vmovdqu ymm3, [{from} + 96]",
            "vmovdqu ymm4, [{from} + 128]",
            "vmovdqu ymm5, [{from} + 160]",
            "vmovdqu ymm6, [{from} + 192]",
            "vmovdqu ymm7, [{from} + 224]",
            "vmovdqu ymm8, [{from} + 256]",
            "vmovdqu ymm9, [{from} + 288]",
            "vmovdqu ymm10, [{from} + 320]",
            "vmovdqu ymm11, [{from} + 352]",
            "vmovdqu ymm12, [{from} + 384]",
            "vmovdqu ymm13, [{from} + 416]",
            "vmovdqu ymm14, [{from} + 448]",
            "vmovdqu ymm15, [{from} + 480]",
            "2:",
            "dec {rounds}",
            "jnz 2b",
            "vmovdqu [{to} + 0], ymm0",
            "vmovdqu [{to} + 32], ymm1",
            "vmovdqu [{to} + 64], ymm2",
            "vmovdqu [{to} + 96], ymm3",
            "vmovdqu [{to} + 128], ymm4",
            "vmovdqu [{to} + 160], ymm5",
            "vmovdqu [{to} + 192], ymm6",
            "vmovdqu [{to} + 224], ymm7",
            "vmovdqu [{to} + 256], ymm8",
            "vmovdqu [{to} + 288], ymm9",
            "vmovdqu [{to} + 320], ymm10",
            "vmovdqu [{to} + 352], ymm11",
            "vmovdqu [{to} + 384], ymm12",
            "vmovdqu [{to} + 416], ymm13",
            "vmovdqu [{to} + 448], ymm14",
            "vmovdqu [{to} + 480], ymm15",
            from = in(reg) from,
            to = in(reg) to,
            rounds = inout(reg) rounds => _,
            out("ymm0") _, out("ymm1") _, out("ymm2") _, out("ymm3") _,
            out("ymm4") _, out("ymm5") _, out("ymm6") _, out("ymm7") _,
            out("ymm8") _, out("ymm9") _, out("ymm10") _, out("ymm11") _,
            out("ymm12") _, out("ymm13") _, out("ymm14") _, out("ymm15") _,
            options(nostack),
        );
    }
}
