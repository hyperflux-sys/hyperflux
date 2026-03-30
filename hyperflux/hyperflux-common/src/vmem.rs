pub const PAGE_PRESENT: u64 = 1;
pub const PAGE_RW: u64 = 1 << 1;
pub const PAGE_USER: u64 = 1 << 2;
/// Page Size bit — when set in a PD entry, maps a 2MB huge page directly
/// (no PT level needed). Used for identity-mapped regions above 0x400000.
pub const PAGE_PS: u64 = 1 << 7;
pub const PAGE_NX: u64 = 1 << 63;

pub const PTE_ADDR_MASK: u64 = 0x000F_FFFF_FFFF_F000;

pub const PAGE_TABLE_ENTRIES: usize = 512;

#[derive(Debug, Clone, Copy)]
pub struct PageTableEntry(pub u64);

impl PageTableEntry {
    pub const fn new() -> Self {
        Self(0)
    }

    pub const fn with_addr(self, addr: u64) -> Self {
        Self((self.0 & !PTE_ADDR_MASK) | (addr & PTE_ADDR_MASK))
    }

    pub const fn with_present(self) -> Self {
        Self(self.0 | PAGE_PRESENT)
    }

    pub const fn with_writable(self) -> Self {
        Self(self.0 | PAGE_RW)
    }

    pub const fn with_user(self) -> Self {
        Self(self.0 | PAGE_USER)
    }

    pub const fn with_nx(self) -> Self {
        Self(self.0 | PAGE_NX)
    }

    pub const fn is_present(&self) -> bool {
        (self.0 & PAGE_PRESENT) != 0
    }

    pub const fn addr(&self) -> u64 {
        self.0 & PTE_ADDR_MASK
    }

    pub const fn raw(&self) -> u64 {
        self.0
    }
}

impl Default for PageTableEntry {
    fn default() -> Self {
        Self::new()
    }
}
