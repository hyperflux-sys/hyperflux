//! FluxOS keeps its write-once, hot-path statics in a region of their own.
//!
//! `fluxos.ld` collects the statics marked `.data.fluxos_read_mostly` into
//! whole 128-byte blocks. A frequently written static then never shares their
//! cache lines, wherever the linker places the rest of the guest.

mod common;

use goblin::elf::Elf;

/// The block size the region is aligned to: two cache lines, because Intel's
/// L2 prefetcher fetches lines in pairs.
const BLOCK: u64 = 128;

/// Read-mostly FluxOS statics that the Packet guest below links in.
const READ_MOSTLY: &[&str] = &["SCHEDULERS", "NET_MODE", "PACKET_RUNTIME_PTR"];

#[test]
fn read_mostly_statics_have_their_own_cache_lines() {
    let binary = common::load_guest_app_binary("packet_listener")
        .expect("the hyperflux-vmm build script builds the packet_listener guest");
    let elf = Elf::parse(&binary).unwrap();
    let symbols: Vec<(&str, u64, u64)> = elf
        .syms
        .iter()
        .filter_map(|s| Some((elf.strtab.get_at(s.st_name)?, s.st_value, s.st_size)))
        .collect();
    let address = |name: &str| {
        symbols
            .iter()
            .find(|(n, _, _)| *n == name)
            .map(|(_, addr, _)| *addr)
            .unwrap_or_else(|| panic!("{name} is not defined; is the guest linked with fluxos.ld?"))
    };
    let start = address("__fluxos_read_mostly_start");
    let end = address("__fluxos_read_mostly_end");
    assert_eq!(start % BLOCK, 0, "region starts at {start:#x}");
    assert_eq!(end % BLOCK, 0, "region ends at {end:#x}");

    for name in READ_MOSTLY {
        // A Rust path segment is mangled as its length followed by the name.
        let segment = format!("{}{name}", name.len());
        let found: Vec<_> = symbols
            .iter()
            .filter(|(n, _, _)| n.contains(&segment))
            .collect();
        assert!(!found.is_empty(), "{name} is not in packet_listener");
        for (symbol, addr, size) in found {
            assert!(
                start <= *addr && addr + size <= end,
                "{symbol} at {addr:#x} is outside {start:#x}..{end:#x}"
            );
        }
    }
}
