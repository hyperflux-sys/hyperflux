use std::ffi::CString;

use hyperflux_vmm::net_backend::GuestPacketFrame;

pub const DPDK_FRAME_CAPACITY: usize = 2048;
pub const DPDK_BURST: usize = 32;

#[repr(C)]
#[derive(Clone, Copy)]
struct DpdkFrame {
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
    fn hf_dpdk_init(argc: i32, argv: *mut *mut i8, port_id: u16, rx_desc: u16, tx_desc: u16)
    -> i32;
    fn hf_dpdk_rx_burst(frames: *mut DpdkFrame, max_frames: u16) -> u16;
    fn hf_dpdk_tx_burst(frames: *const DpdkFrame, n_frames: u16) -> u16;
    fn hf_dpdk_shutdown();
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DpdkStats {
    pub rx_frames: u64,
    pub tx_frames: u64,
}

pub struct DpdkBackend {
    stats: DpdkStats,
}

impl DpdkBackend {
    pub fn init_af_packet(iface: &str) -> Result<Self, String> {
        let vdev = format!("--vdev=eth_af_packet0,iface={iface},framesz=2048,qpairs=1");
        let args = [
            CString::new("fluxion-dpdk").unwrap(),
            CString::new("--no-pci").unwrap(),
            CString::new("--no-huge").unwrap(),
            CString::new(vdev).map_err(|e| e.to_string())?,
        ];
        let mut argv: Vec<*mut i8> = args.iter().map(|arg| arg.as_ptr() as *mut i8).collect();
        let ret = unsafe { hf_dpdk_init(argv.len() as i32, argv.as_mut_ptr(), 0, 1024, 1024) };
        if ret < 0 {
            return Err(format!("DPDK init failed with code {ret}"));
        }
        Ok(Self {
            stats: DpdkStats::default(),
        })
    }

    pub fn rx_burst(&mut self) -> Vec<Vec<u8>> {
        let mut frames = vec![DpdkFrame::default(); DPDK_BURST];
        let n = unsafe { hf_dpdk_rx_burst(frames.as_mut_ptr(), frames.len() as u16) } as usize;
        self.stats.rx_frames = self.stats.rx_frames.saturating_add(n as u64);
        frames
            .into_iter()
            .take(n)
            .map(|frame| frame.data[..frame.len as usize].to_vec())
            .collect()
    }

    pub fn tx_burst(&mut self, frames: &[GuestPacketFrame]) -> usize {
        let mut dpdk_frames = vec![DpdkFrame::default(); frames.len().min(DPDK_BURST)];
        for (dst, src) in dpdk_frames.iter_mut().zip(frames.iter()) {
            let len = src.data.len().min(DPDK_FRAME_CAPACITY);
            dst.len = len as u16;
            dst.flags = src.flags;
            dst.data[..len].copy_from_slice(&src.data[..len]);
        }
        let sent =
            unsafe { hf_dpdk_tx_burst(dpdk_frames.as_ptr(), dpdk_frames.len() as u16) as usize };
        self.stats.tx_frames = self.stats.tx_frames.saturating_add(sent as u64);
        sent
    }

    pub fn stats(&self) -> DpdkStats {
        self.stats
    }
}

impl Drop for DpdkBackend {
    fn drop(&mut self) {
        unsafe { hf_dpdk_shutdown() };
    }
}
