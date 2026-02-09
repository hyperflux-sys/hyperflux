use goblin::elf::header::{EI_CLASS, ELFCLASS64, EM_X86_64};
use goblin::elf::program_header::PT_LOAD;
use goblin::elf::reloc::{R_X86_64_NONE, R_X86_64_RELATIVE};
use goblin::elf::{Elf, Reloc};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadedElf {
    pub entry_point: u64,
    pub load_base: usize,
    pub load_size: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("invalid ELF magic bytes")]
    InvalidElfMagic,

    #[error("failed to parse ELF: {0}")]
    Parse(#[from] goblin::error::Error),

    #[error("unsupported ELF class: {0}")]
    UnsupportedElfClass(u8),

    #[error("unsupported ELF machine: {0}")]
    UnsupportedMachine(u16),

    #[error("ELF must contain at least one PT_LOAD segment")]
    MissingLoadSegment,

    #[error("segment has p_filesz ({filesz}) larger than p_memsz ({memsz})")]
    InvalidSegmentSize { filesz: u64, memsz: u64 },

    #[error("source range {start}..{end} exceeds ELF bytes size {size}")]
    SourceOutOfBounds {
        start: usize,
        end: usize,
        size: usize,
    },

    #[error("target range {start}..{end} exceeds guest memory size {size}")]
    TargetOutOfBounds {
        start: usize,
        end: usize,
        size: usize,
    },

    #[error("entry point {entry:#x} is below base virtual address {base_va:#x}")]
    InvalidEntryPoint { entry: u64, base_va: u64 },

    #[error("segment virtual address {segment_va:#x} is below base virtual address {base_va:#x}")]
    InvalidSegmentAddress { segment_va: u64, base_va: u64 },

    #[error("R_X86_64_RELATIVE relocation at offset {offset:#x} is missing addend")]
    MissingRelocationAddend { offset: u64 },

    #[error("unsupported x86_64 relocation type {0}")]
    UnsupportedRelocation(u32),

    #[error("address value for {field} cannot be represented on this platform")]
    AddressTooLarge { field: &'static str },

    #[error("address overflow while computing {field}")]
    AddressOverflow { field: &'static str },
}

pub struct ElfLoader;

impl ElfLoader {
    pub fn load(bytes: &[u8], memory: &mut [u8], base: usize) -> Result<LoadedElf, LoadError> {
        load(bytes, memory, base)
    }
}

pub fn load(bytes: &[u8], memory: &mut [u8], base: usize) -> Result<LoadedElf, LoadError> {
    if !is_elf_magic(bytes) {
        return Err(LoadError::InvalidElfMagic);
    }

    let elf = Elf::parse(bytes)?;

    let class = elf.header.e_ident[EI_CLASS];
    if class != ELFCLASS64 {
        return Err(LoadError::UnsupportedElfClass(class));
    }

    if elf.header.e_machine != EM_X86_64 {
        return Err(LoadError::UnsupportedMachine(elf.header.e_machine));
    }

    let base_va = elf
        .program_headers
        .iter()
        .filter(|phdr| phdr.p_type == PT_LOAD)
        .map(|phdr| phdr.p_vaddr)
        .min()
        .ok_or(LoadError::MissingLoadSegment)?;

    let mut max_end_va = base_va;

    for phdr in elf.program_headers.iter().filter(|phdr| phdr.p_type == PT_LOAD) {
        if phdr.p_filesz > phdr.p_memsz {
            return Err(LoadError::InvalidSegmentSize {
                filesz: phdr.p_filesz,
                memsz: phdr.p_memsz,
            });
        }

        let segment_offset_u64 = phdr
            .p_vaddr
            .checked_sub(base_va)
            .ok_or(LoadError::InvalidSegmentAddress {
                segment_va: phdr.p_vaddr,
                base_va,
            })?;
        let segment_offset = to_usize(segment_offset_u64, "segment virtual address offset")?;

        let source_start = to_usize(phdr.p_offset, "PT_LOAD p_offset")?;
        let source_len = to_usize(phdr.p_filesz, "PT_LOAD p_filesz")?;
        let source_end = checked_add(source_start, source_len, "PT_LOAD source end")?;
        if source_end > bytes.len() {
            return Err(LoadError::SourceOutOfBounds {
                start: source_start,
                end: source_end,
                size: bytes.len(),
            });
        }

        let target_start = checked_add(base, segment_offset, "segment target start")?;
        let target_file_end = checked_add(target_start, source_len, "segment file end")?;
        let target_mem_end = checked_add(
            target_start,
            to_usize(phdr.p_memsz, "PT_LOAD p_memsz")?,
            "segment mem end",
        )?;

        if target_mem_end > memory.len() {
            return Err(LoadError::TargetOutOfBounds {
                start: target_start,
                end: target_mem_end,
                size: memory.len(),
            });
        }

        memory[target_start..target_file_end].copy_from_slice(&bytes[source_start..source_end]);
        memory[target_file_end..target_mem_end].fill(0);

        let segment_end_va = phdr
            .p_vaddr
            .checked_add(phdr.p_memsz)
            .ok_or(LoadError::AddressOverflow {
                field: "PT_LOAD virtual end",
            })?;
        max_end_va = max_end_va.max(segment_end_va);
    }

    for reloc in elf.dynrels.iter().chain(elf.dynrelas.iter()) {
        apply_relocation(&reloc, memory, base)?;
    }

    let entry_offset_u64 =
        elf.entry
            .checked_sub(base_va)
            .ok_or(LoadError::InvalidEntryPoint {
                entry: elf.entry,
                base_va,
            })?;
    let entry_offset = to_usize(entry_offset_u64, "entry point offset")?;
    let entry_point = checked_add(base, entry_offset, "entry point")?;

    let load_size = to_usize(
        max_end_va
            .checked_sub(base_va)
            .ok_or(LoadError::AddressOverflow { field: "load size" })?,
        "load size",
    )?;

    Ok(LoadedElf {
        entry_point: to_u64(entry_point, "entry point")?,
        load_base: base,
        load_size,
    })
}

fn apply_relocation(reloc: &Reloc, memory: &mut [u8], base: usize) -> Result<(), LoadError> {
    let reloc_offset = to_usize(reloc.r_offset, "relocation offset")?;
    let write_start = checked_add(base, reloc_offset, "relocation write start")?;
    let write_end = checked_add(write_start, 8, "relocation write end")?;

    if write_end > memory.len() {
        return Err(LoadError::TargetOutOfBounds {
            start: write_start,
            end: write_end,
            size: memory.len(),
        });
    }

    match reloc.r_type {
        R_X86_64_RELATIVE => {
            let addend =
                reloc
                    .r_addend
                    .ok_or(LoadError::MissingRelocationAddend {
                        offset: reloc.r_offset,
                    })?;
            let value = add_base_addend(base, addend)?;
            memory[write_start..write_end].copy_from_slice(&value.to_le_bytes());
            Ok(())
        }
        R_X86_64_NONE => Ok(()),
        _ => Err(LoadError::UnsupportedRelocation(reloc.r_type)),
    }
}

fn add_base_addend(base: usize, addend: i64) -> Result<u64, LoadError> {
    let base_u64 = to_u64(base, "base")?;
    let value = i128::from(base_u64) + i128::from(addend);
    if !(0..=i128::from(u64::MAX)).contains(&value) {
        return Err(LoadError::AddressOverflow {
            field: "base + relocation addend",
        });
    }
    Ok(value as u64)
}

fn to_usize(value: u64, field: &'static str) -> Result<usize, LoadError> {
    usize::try_from(value).map_err(|_| LoadError::AddressTooLarge { field })
}

fn to_u64(value: usize, field: &'static str) -> Result<u64, LoadError> {
    u64::try_from(value).map_err(|_| LoadError::AddressTooLarge { field })
}

fn checked_add(lhs: usize, rhs: usize, field: &'static str) -> Result<usize, LoadError> {
    lhs.checked_add(rhs)
        .ok_or(LoadError::AddressOverflow { field })
}

fn is_elf_magic(bytes: &[u8]) -> bool {
    bytes.starts_with(&[0x7f, b'E', b'L', b'F'])
}

#[cfg(test)]
mod tests {
    use super::{LoadError, load};

    #[test]
    fn rejects_invalid_elf_magic() {
        let bytes = [0_u8; 64];
        let mut memory = [0_u8; 256];
        let err = load(&bytes, &mut memory, 0).expect_err("expected invalid ELF magic");
        assert!(matches!(err, LoadError::InvalidElfMagic));
    }
}
