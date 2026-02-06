pub const PAGE_SIZE: usize = 4096;
pub const PAGE_SHIFT: usize = 12;

pub const PML4_ADDR: u64 = 0x1000;
pub const PDPT_ADDR: u64 = 0x2000;
pub const PD_ADDR: u64 = 0x3000;
pub const PT_ADDR: u64 = 0x4000;

pub const GUEST_PHYS_START: u64 = 0x0;
pub const GUEST_CODE_START: u64 = 0x10000;

pub const STACK_SIZE: u64 = 0x4000;
pub const STACK_TOP: u64 = 0x100000;
pub const STACK_BASE: u64 = STACK_TOP - STACK_SIZE;

pub const MAX_GPA: u64 = 0x0000_000f_ffff_ffff;
pub const MAX_VCPUS: usize = 256;
