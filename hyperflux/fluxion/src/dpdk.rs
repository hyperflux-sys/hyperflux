use std::ffi::CString;

use hyperflux_common::net::{
    NET_DEFAULT_MTU, NET_ETH_HEADER_LEN, NET_PACKET_MAX_BUF_SIZE, NET_PACKET_MAX_MTU,
    packet_buf_size_for_mtu,
};
use hyperflux_vmm::net_backend::GuestPacketFrame;

/// Maximum frame copy capacity for the host-side copy DPDK path.
///
/// This is intentionally the Packet ABI's maximum slot size, not the active
/// backend MTU. A backend instance still enforces its configured MTU through
/// `max_frame_len`; the larger FFI buffer lets the same poll-driver code serve
/// normal-MTU and jumbo-MTU backends.
pub const DPDK_FRAME_CAPACITY: usize = NET_PACKET_MAX_BUF_SIZE;
pub const DPDK_BURST: usize = 32;
pub const DPDK_NORMAL_MTU: u16 = NET_DEFAULT_MTU;
pub const DPDK_MAX_MTU: u16 = NET_PACKET_MAX_MTU;
pub const DPDK_AF_PACKET_DESC: u16 = 1024;
pub const DPDK_PCI_DESC: u16 = 2048;

const DPDK_FRAME_FLAG_TRUNCATED: u16 = 1;
const DPDK_DRIVER_NAME_LEN: usize = 64;

#[repr(C)]
#[derive(Clone, Copy)]
struct DpdkFrame {
    // Wire length. If TRUNCATED is set, only the first DPDK_FRAME_CAPACITY
    // bytes were copied into data and the frame must not be delivered.
    len: u16,
    flags: u16,
    data: [u8; DPDK_FRAME_CAPACITY],
}

impl Default for DpdkFrame {
    fn default() -> Self {
        Self {
            len: 0,
            flags: 0,
            data: [0; DPDK_FRAME_CAPACITY],
        }
    }
}

unsafe extern "C" {
    fn hf_dpdk_init(
        argc: i32,
        argv: *mut *mut i8,
        port_id: u16,
        rx_desc: u16,
        tx_desc: u16,
        mtu: u16,
    ) -> i32;
    fn hf_dpdk_rx_burst(frames: *mut DpdkFrame, max_frames: u16) -> u16;
    fn hf_dpdk_tx_burst_refs(frames: *const DpdkFrameRef, n_frames: u16) -> u16;
    fn hf_dpdk_get_port_info(info: *mut DpdkPortInfo) -> i32;
    fn hf_dpdk_get_eth_stats(stats: *mut DpdkEthStats) -> i32;
    fn hf_dpdk_shutdown();
}

#[repr(C)]
#[derive(Clone, Copy)]
struct DpdkFrameRef {
    data: *const u8,
    len: u16,
    flags: u16,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct DpdkPortInfo {
    port_id: u16,
    mtu: u16,
    rx_desc: u16,
    tx_desc: u16,
    rx_queues: u16,
    tx_queues: u16,
    mac: [u8; 6],
    driver_name: [i8; DPDK_DRIVER_NAME_LEN],
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DpdkEthStats {
    pub rx_packets: u64,
    pub tx_packets: u64,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub rx_missed: u64,
    pub rx_errors: u64,
    pub tx_errors: u64,
    pub rx_nombuf: u64,
}

impl Default for DpdkPortInfo {
    fn default() -> Self {
        Self {
            port_id: 0,
            mtu: 0,
            rx_desc: 0,
            tx_desc: 0,
            rx_queues: 0,
            tx_queues: 0,
            mac: [0; 6],
            driver_name: [0; DPDK_DRIVER_NAME_LEN],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DpdkBackendKind {
    AfPacket,
    Pci,
}

impl DpdkBackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AfPacket => "af_packet",
            Self::Pci => "pci",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DpdkBackendInfo {
    pub kind: DpdkBackendKind,
    pub pci_addr: Option<String>,
    pub port_id: u16,
    pub mtu: u16,
    pub max_mtu: u16,
    pub frame_capacity: u32,
    pub rx_desc: u16,
    pub tx_desc: u16,
    pub rx_queues: u16,
    pub tx_queues: u16,
    pub mac: [u8; 6],
    pub driver_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DpdkPciConfig {
    pub pci_addr: String,
    pub port_id: u16,
    pub rx_desc: u16,
    pub tx_desc: u16,
    pub mtu: u16,
    pub eal_args: Vec<String>,
}

impl DpdkPciConfig {
    pub fn new(pci_addr: impl Into<String>) -> Self {
        Self {
            pci_addr: pci_addr.into(),
            port_id: 0,
            rx_desc: DPDK_PCI_DESC,
            tx_desc: DPDK_PCI_DESC,
            mtu: DPDK_NORMAL_MTU,
            eal_args: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DpdkStats {
    pub rx_frames: u64,
    pub rx_delivered_frames: u64,
    pub rx_bytes: u64,
    pub rx_delivered_bytes: u64,
    pub rx_truncated_frames: u64,
    pub rx_truncated_bytes: u64,
    pub rx_bursts: u64,
    pub rx_empty_bursts: u64,
    pub rx_full_bursts: u64,
    pub rx_max_burst: u64,
    pub tx_attempted_frames: u64,
    pub tx_attempted_bytes: u64,
    pub tx_frames: u64,
    pub tx_bytes: u64,
    pub tx_bursts: u64,
    pub tx_partial_bursts: u64,
    pub tx_full_bursts: u64,
    pub tx_unsent_frames: u64,
    pub tx_oversized_drops: u64,
    pub tx_oversized_drop_bytes: u64,
    pub tx_max_burst: u64,
}

pub struct DpdkBackend {
    info: DpdkBackendInfo,
    stats: DpdkStats,
    max_frame_len: usize,
    rx_frames: Vec<DpdkFrame>,
    tx_refs: Vec<DpdkFrameRef>,
}

impl DpdkBackend {
    pub fn init_af_packet(iface: &str) -> Result<Self, String> {
        Self::init_af_packet_with_desc(iface, DPDK_AF_PACKET_DESC, DPDK_AF_PACKET_DESC)
    }

    pub fn init_af_packet_with_desc(
        iface: &str,
        rx_desc: u16,
        tx_desc: u16,
    ) -> Result<Self, String> {
        Self::init_af_packet_with_desc_and_mtu(iface, rx_desc, tx_desc, DPDK_NORMAL_MTU)
    }

    pub fn init_af_packet_with_desc_and_mtu(
        iface: &str,
        rx_desc: u16,
        tx_desc: u16,
        mtu: u16,
    ) -> Result<Self, String> {
        validate_mtu(mtu)?;
        let framesz = packet_buf_size_for_mtu(mtu);
        let vdev = format!("--vdev=eth_af_packet0,iface={iface},framesz={framesz},qpairs=1");
        let file_prefix = format!("--file-prefix=hyperflux-{}", std::process::id());
        let args = vec![
            "fluxion-dpdk".to_string(),
            "--no-pci".to_string(),
            "--no-huge".to_string(),
            file_prefix,
            vdev,
        ];
        Self::init_with_args(
            DpdkBackendKind::AfPacket,
            None,
            args,
            0,
            rx_desc,
            tx_desc,
            mtu,
        )
    }

    pub fn init_pci(config: DpdkPciConfig) -> Result<Self, String> {
        if config.pci_addr.trim().is_empty() {
            return Err("DPDK PCI backend requires a non-empty PCI address".to_string());
        }
        let args = pci_eal_args(&config.pci_addr, &config.eal_args);
        Self::init_with_args(
            DpdkBackendKind::Pci,
            Some(config.pci_addr),
            args,
            config.port_id,
            config.rx_desc,
            config.tx_desc,
            config.mtu,
        )
    }

    fn init_with_args(
        kind: DpdkBackendKind,
        pci_addr: Option<String>,
        args: Vec<String>,
        port_id: u16,
        rx_desc: u16,
        tx_desc: u16,
        mtu: u16,
    ) -> Result<Self, String> {
        validate_mtu(mtu)?;
        let c_args = cstrings(args)?;
        let mut argv: Vec<*mut i8> = c_args.iter().map(|arg| arg.as_ptr() as *mut i8).collect();
        let ret = unsafe {
            hf_dpdk_init(
                argv.len() as i32,
                argv.as_mut_ptr(),
                port_id,
                rx_desc,
                tx_desc,
                mtu,
            )
        };
        if ret < 0 {
            return Err(format!(
                "DPDK {} backend init failed with code {ret}",
                kind.as_str()
            ));
        }
        let port_info = read_port_info().map_err(|error| {
            unsafe { hf_dpdk_shutdown() };
            error
        })?;
        let max_frame_len = max_frame_len_for_mtu(port_info.mtu);
        Ok(Self {
            info: DpdkBackendInfo {
                kind,
                pci_addr,
                port_id: port_info.port_id,
                mtu: port_info.mtu,
                max_mtu: port_info.mtu,
                frame_capacity: max_frame_len as u32,
                rx_desc: port_info.rx_desc,
                tx_desc: port_info.tx_desc,
                rx_queues: port_info.rx_queues,
                tx_queues: port_info.tx_queues,
                mac: port_info.mac,
                driver_name: driver_name(&port_info.driver_name),
            },
            stats: DpdkStats::default(),
            max_frame_len,
            rx_frames: vec![DpdkFrame::default(); DPDK_BURST],
            tx_refs: Vec::with_capacity(DPDK_BURST),
        })
    }

    pub fn rx_burst(&mut self) -> Vec<Vec<u8>> {
        let mut copied = Vec::new();
        self.rx_burst_with(|frames| {
            copied.extend(frames.iter().map(|frame| frame.to_vec()));
        });
        copied
    }

    pub fn rx_burst_with(&mut self, on_frames: impl FnOnce(&[&[u8]])) -> usize {
        let n =
            unsafe { hf_dpdk_rx_burst(self.rx_frames.as_mut_ptr(), self.rx_frames.len() as u16) }
                as usize;
        self.account_rx_frames(n, on_frames)
    }

    fn account_rx_frames(&mut self, n: usize, on_frames: impl FnOnce(&[&[u8]])) -> usize {
        self.stats.rx_frames = self.stats.rx_frames.saturating_add(n as u64);
        self.stats.rx_bursts = self.stats.rx_bursts.saturating_add(1);
        self.stats.rx_max_burst = self.stats.rx_max_burst.max(n as u64);
        if n == 0 {
            self.stats.rx_empty_bursts = self.stats.rx_empty_bursts.saturating_add(1);
        }
        if n == DPDK_BURST {
            self.stats.rx_full_bursts = self.stats.rx_full_bursts.saturating_add(1);
        }
        let rx_bytes = self
            .rx_frames
            .iter()
            .take(n)
            .map(|frame| frame.len as u64)
            .sum::<u64>();
        self.stats.rx_bytes = self.stats.rx_bytes.saturating_add(rx_bytes);
        let mut slices: [&[u8]; DPDK_BURST] = [&[]; DPDK_BURST];
        let mut delivered = 0;
        let mut delivered_bytes = 0u64;
        for frame in self.rx_frames.iter().take(n) {
            let wire_len = frame.len as usize;
            if (frame.flags & DPDK_FRAME_FLAG_TRUNCATED) != 0 || wire_len > self.max_frame_len {
                self.stats.rx_truncated_frames = self.stats.rx_truncated_frames.saturating_add(1);
                self.stats.rx_truncated_bytes = self
                    .stats
                    .rx_truncated_bytes
                    .saturating_add(frame.len as u64);
                continue;
            }
            slices[delivered] = &frame.data[..wire_len];
            delivered += 1;
            delivered_bytes = delivered_bytes.saturating_add(frame.len as u64);
        }
        self.stats.rx_delivered_frames = self
            .stats
            .rx_delivered_frames
            .saturating_add(delivered as u64);
        self.stats.rx_delivered_bytes = self
            .stats
            .rx_delivered_bytes
            .saturating_add(delivered_bytes);
        on_frames(&slices[..delivered]);
        delivered
    }

    /// Transmits a prefix of `frames` and returns how many prefix entries were
    /// consumed. A consumed entry may be a successful send or an intentional
    /// oversized-frame drop; this preserves PacketService's prefix contract.
    pub fn tx_burst(&mut self, frames: &[GuestPacketFrame]) -> usize {
        self.tx_refs.clear();
        let limit = frames.len().min(DPDK_BURST);
        let mut oversized_at = None;
        for (idx, src) in frames.iter().take(limit).enumerate() {
            if src.data.len() > self.max_frame_len {
                oversized_at = Some(idx);
                break;
            }
            self.tx_refs.push(DpdkFrameRef {
                data: src.data.as_ptr(),
                len: src.data.len() as u16,
                flags: src.flags,
            });
        }
        let attempted = self.tx_refs.len();
        let sent =
            unsafe { hf_dpdk_tx_burst_refs(self.tx_refs.as_ptr(), attempted as u16) } as usize;
        let mut consumed = sent;
        if let Some(idx) = oversized_at {
            if sent == idx {
                let dropped = &frames[idx];
                self.stats.tx_oversized_drops = self.stats.tx_oversized_drops.saturating_add(1);
                self.stats.tx_oversized_drop_bytes = self
                    .stats
                    .tx_oversized_drop_bytes
                    .saturating_add(dropped.data.len() as u64);
                consumed = idx + 1;
            }
        }
        let attempted_bytes = frames
            .iter()
            .take(attempted)
            .map(|frame| frame.data.len() as u64)
            .sum::<u64>();
        let tx_bytes = frames
            .iter()
            .take(sent)
            .map(|frame| frame.data.len() as u64)
            .sum::<u64>();
        if attempted > 0 {
            self.stats.tx_bursts = self.stats.tx_bursts.saturating_add(1);
            self.stats.tx_max_burst = self.stats.tx_max_burst.max(attempted as u64);
            if attempted == DPDK_BURST {
                self.stats.tx_full_bursts = self.stats.tx_full_bursts.saturating_add(1);
            }
            if sent < attempted {
                self.stats.tx_partial_bursts = self.stats.tx_partial_bursts.saturating_add(1);
            }
        }
        self.stats.tx_attempted_frames = self
            .stats
            .tx_attempted_frames
            .saturating_add(attempted as u64);
        self.stats.tx_attempted_bytes = self
            .stats
            .tx_attempted_bytes
            .saturating_add(attempted_bytes);
        self.stats.tx_frames = self.stats.tx_frames.saturating_add(sent as u64);
        self.stats.tx_bytes = self.stats.tx_bytes.saturating_add(tx_bytes);
        self.stats.tx_unsent_frames = self
            .stats
            .tx_unsent_frames
            .saturating_add(attempted.saturating_sub(sent) as u64);
        consumed
    }

    pub fn stats(&self) -> DpdkStats {
        self.stats
    }

    pub fn eth_stats(&self) -> Option<DpdkEthStats> {
        let mut stats = DpdkEthStats::default();
        let ret = unsafe { hf_dpdk_get_eth_stats(&mut stats as *mut DpdkEthStats) };
        if ret < 0 { None } else { Some(stats) }
    }

    pub fn info(&self) -> &DpdkBackendInfo {
        &self.info
    }

    pub fn max_mtu(&self) -> u16 {
        self.info.max_mtu
    }
}

impl Drop for DpdkBackend {
    fn drop(&mut self) {
        unsafe { hf_dpdk_shutdown() };
    }
}

fn validate_mtu(mtu: u16) -> Result<(), String> {
    if !(576..=DPDK_MAX_MTU).contains(&mtu) {
        return Err(format!(
            "copy-based DPDK backend MTU {mtu} is outside supported range 576..={DPDK_MAX_MTU}"
        ));
    }
    Ok(())
}

fn max_frame_len_for_mtu(mtu: u16) -> usize {
    mtu as usize + NET_ETH_HEADER_LEN as usize
}

fn cstrings(args: Vec<String>) -> Result<Vec<CString>, String> {
    args.into_iter()
        .map(|arg| CString::new(arg).map_err(|e| format!("DPDK EAL argument contains NUL: {e}")))
        .collect()
}

fn pci_eth_devarg(pci_addr: &str) -> String {
    if pci_addr.contains(',') {
        pci_addr.to_string()
    } else {
        format!("{pci_addr},class=eth")
    }
}

fn pci_eal_args(pci_addr: &str, extra_args: &[String]) -> Vec<String> {
    let file_prefix = format!("--file-prefix=hyperflux-{}", std::process::id());
    let mut args = vec![
        "fluxion-dpdk".to_string(),
        file_prefix,
        "--huge-unlink=always".to_string(),
        "-a".to_string(),
        pci_eth_devarg(pci_addr),
    ];
    args.extend(extra_args.iter().cloned());
    args
}

fn read_port_info() -> Result<DpdkPortInfo, String> {
    let mut info = DpdkPortInfo::default();
    let ret = unsafe { hf_dpdk_get_port_info(&mut info as *mut DpdkPortInfo) };
    if ret < 0 {
        Err(format!("failed to query DPDK port info: {ret}"))
    } else {
        Ok(info)
    }
}

fn driver_name(raw: &[i8; DPDK_DRIVER_NAME_LEN]) -> String {
    let bytes = raw
        .iter()
        .take_while(|&&c| c != 0)
        .map(|&c| c as u8)
        .collect::<Vec<_>>();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_backend() -> DpdkBackend {
        DpdkBackend {
            info: DpdkBackendInfo {
                kind: DpdkBackendKind::Pci,
                pci_addr: Some("0000:18:00.0".to_string()),
                port_id: 0,
                mtu: DPDK_NORMAL_MTU,
                max_mtu: DPDK_NORMAL_MTU,
                frame_capacity: max_frame_len_for_mtu(DPDK_NORMAL_MTU) as u32,
                rx_desc: DPDK_PCI_DESC,
                tx_desc: DPDK_PCI_DESC,
                rx_queues: 1,
                tx_queues: 1,
                mac: [0; 6],
                driver_name: "net_mlx5".to_string(),
            },
            stats: DpdkStats::default(),
            max_frame_len: max_frame_len_for_mtu(DPDK_NORMAL_MTU),
            rx_frames: vec![DpdkFrame::default(); DPDK_BURST],
            tx_refs: Vec::with_capacity(DPDK_BURST),
        }
    }

    #[test]
    fn pci_eth_devarg_adds_eth_class_by_default() {
        assert_eq!(pci_eth_devarg("0000:18:00.0"), "0000:18:00.0,class=eth");
    }

    #[test]
    fn pci_eth_devarg_preserves_explicit_devargs() {
        assert_eq!(
            pci_eth_devarg("0000:18:00.0,class=eth,representor=0"),
            "0000:18:00.0,class=eth,representor=0"
        );
    }

    #[test]
    fn pci_eal_args_unlink_hugepages_by_default() {
        let extra = vec!["--log-level=lib.eal:debug".to_string()];
        let args = pci_eal_args("0000:18:00.0", &extra);

        assert_eq!(args[0], "fluxion-dpdk");
        assert!(args[1].starts_with("--file-prefix=hyperflux-"));
        assert_eq!(args[2], "--huge-unlink=always");
        assert_eq!(
            &args[3..],
            &["-a", "0000:18:00.0,class=eth", "--log-level=lib.eal:debug"]
        );
    }

    #[test]
    fn tx_burst_consumes_oversized_prefix_as_drop() {
        let mut backend = dummy_backend();
        let oversized_len = backend.max_frame_len + 1;
        let frames = [
            GuestPacketFrame {
                data: vec![0xab; oversized_len],
                flags: 0,
                queue_id: 0,
            },
            GuestPacketFrame {
                data: vec![0xcd; 64],
                flags: 0,
                queue_id: 0,
            },
        ];

        let consumed = backend.tx_burst(&frames);

        assert_eq!(consumed, 1);
        let stats = backend.stats();
        assert_eq!(stats.tx_frames, 0);
        assert_eq!(stats.tx_oversized_drops, 1);
        assert_eq!(stats.tx_oversized_drop_bytes, oversized_len as u64);
    }

    #[test]
    fn rx_accounting_reports_truncated_wire_length_without_delivery() {
        let mut backend = dummy_backend();
        backend.rx_frames[0].len = 64;
        backend.rx_frames[0].data[..4].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        backend.rx_frames[1].len = (DPDK_FRAME_CAPACITY + 256) as u16;
        backend.rx_frames[1].flags = DPDK_FRAME_FLAG_TRUNCATED;

        let delivered = backend.account_rx_frames(2, |frames| {
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].len(), 64);
            assert_eq!(&frames[0][..4], &[0xde, 0xad, 0xbe, 0xef]);
        });

        assert_eq!(delivered, 1);
        let stats = backend.stats();
        assert_eq!(stats.rx_frames, 2);
        assert_eq!(stats.rx_bytes, (64 + DPDK_FRAME_CAPACITY + 256) as u64);
        assert_eq!(stats.rx_delivered_frames, 1);
        assert_eq!(stats.rx_delivered_bytes, 64);
        assert_eq!(stats.rx_truncated_frames, 1);
        assert_eq!(stats.rx_truncated_bytes, (DPDK_FRAME_CAPACITY + 256) as u64);
    }

    #[test]
    fn mtu_validation_accepts_jumbo_within_packet_abi_limit() {
        validate_mtu(DPDK_NORMAL_MTU).expect("normal MTU");
        validate_mtu(9000).expect("jumbo MTU");
        validate_mtu(DPDK_MAX_MTU).expect("max Packet MTU");
        assert!(validate_mtu(DPDK_MAX_MTU + 1).is_err());
    }

    #[test]
    fn max_frame_len_tracks_configured_mtu_not_slot_padding() {
        assert_eq!(
            max_frame_len_for_mtu(DPDK_NORMAL_MTU),
            DPDK_NORMAL_MTU as usize + NET_ETH_HEADER_LEN as usize
        );
        assert_eq!(max_frame_len_for_mtu(9000), 9014);
        assert!(DPDK_FRAME_CAPACITY >= packet_buf_size_for_mtu(9000) as usize);
    }
}
