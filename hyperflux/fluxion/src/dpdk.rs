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
    fn hf_dpdk_tx_burst_refs(frames: *const DpdkFrameRef, n_frames: u16) -> u16;
    fn hf_dpdk_shutdown();
}

#[repr(C)]
#[derive(Clone, Copy)]
struct DpdkFrameRef {
    data: *const u8,
    len: u16,
    flags: u16,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DpdkStats {
    pub rx_frames: u64,
    pub rx_bytes: u64,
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
    pub tx_max_burst: u64,
}

pub struct DpdkBackend {
    stats: DpdkStats,
    rx_frames: Vec<DpdkFrame>,
    tx_refs: Vec<DpdkFrameRef>,
}

impl DpdkBackend {
    pub fn init_af_packet(iface: &str) -> Result<Self, String> {
        let vdev = format!("--vdev=eth_af_packet0,iface={iface},framesz=2048,qpairs=1");
        let file_prefix = format!("--file-prefix=hyperflux-{}", std::process::id());
        let args = [
            CString::new("fluxion-dpdk").unwrap(),
            CString::new("--no-pci").unwrap(),
            CString::new("--no-huge").unwrap(),
            CString::new(file_prefix).unwrap(),
            CString::new(vdev).map_err(|e| e.to_string())?,
        ];
        let mut argv: Vec<*mut i8> = args.iter().map(|arg| arg.as_ptr() as *mut i8).collect();
        let ret = unsafe { hf_dpdk_init(argv.len() as i32, argv.as_mut_ptr(), 0, 1024, 1024) };
        if ret < 0 {
            return Err(format!("DPDK init failed with code {ret}"));
        }
        Ok(Self {
            stats: DpdkStats::default(),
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
        for (dst, frame) in slices.iter_mut().zip(self.rx_frames.iter()).take(n) {
            *dst = &frame.data[..frame.len as usize];
        }
        on_frames(&slices[..n]);
        n
    }

    pub fn tx_burst(&mut self, frames: &[GuestPacketFrame]) -> usize {
        let attempted = frames.len().min(DPDK_BURST);
        self.tx_refs.clear();
        for src in frames.iter().take(attempted) {
            let len = src.data.len().min(DPDK_FRAME_CAPACITY);
            self.tx_refs.push(DpdkFrameRef {
                data: src.data.as_ptr(),
                len: len as u16,
                flags: src.flags,
            });
        }
        let sent =
            unsafe { hf_dpdk_tx_burst_refs(self.tx_refs.as_ptr(), attempted as u16) } as usize;
        let attempted_bytes = frames
            .iter()
            .take(attempted)
            .map(|frame| frame.data.len().min(DPDK_FRAME_CAPACITY) as u64)
            .sum::<u64>();
        let tx_bytes = frames
            .iter()
            .take(sent)
            .map(|frame| frame.data.len().min(DPDK_FRAME_CAPACITY) as u64)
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
