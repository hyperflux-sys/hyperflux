//! Shared-memory networking backend plus host reactor support.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{self, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::ptr;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use tracing::{debug, info, warn};

use hyperflux_common::{
    NET_ABI_VERSION, NET_COMMAND_RING_OFFSET, NET_COMPLETION_RING_OFFSET, NET_CTRL_PORT,
    NET_CTRL_RING_LEN, NET_DESC_RING_LEN, NET_DEVICE_CONFIG_OFFSET, NET_DEVICE_PROFILE_OFFSET,
    NET_DEVICE_STATUS_OFFSET, NET_DOORBELL_PORT, NET_PACKET_MAX_LANES, NET_REGION_HEADER_OFFSET,
    NET_RX_QUEUE_OFFSET, NET_TX_QUEUE_OFFSET, NET_WAKE_INTEREST_OFFSET, NetCmdKind, NetCommand,
    NetCompletion, NetCompletionStatus, NetConnEntry, NetConnState, NetDesc, NetDeviceConfig,
    NetDeviceProfile, NetDeviceState, NetDeviceStatus, NetError as GuestNetError, NetMode,
    NetPacketDesc, NetPacketLane, NetQueueHeader, NetRegionHeader, NetRegionLayout,
    NetWakeInterest, PKT_FLAG_FIN, PKT_FLAG_RST, net_region_layout_with_packet_buf_size,
    packet_default_lane_count,
};
#[cfg(feature = "guest-pte-diag")]
use hyperflux_common::{PAGE_PRESENT, PAGE_PS, PML4_ADDR, PTE_ADDR_MASK};

use crate::vm::{VmNetConfig, VmNetMode};

/// Event mask used by the host poller for read-only interest.
const POLL_READ_EVENTS: u32 =
    (libc::EPOLLIN | libc::EPOLLERR | libc::EPOLLRDHUP | libc::EPOLLHUP) as u32;

/// Event mask used by the host poller when a connection also has a
/// deferred-write buffer waiting on kernel send-buffer headroom.
const POLL_READ_WRITE_EVENTS: u32 = POLL_READ_EVENTS | libc::EPOLLOUT as u32;

/// Event mask used after the host peer has half-closed its write side.
/// At that point there is no more inbound data to read, but buffered
/// guest-to-host bytes may still need EPOLLOUT progress.
const POLL_WRITE_EVENTS: u32 = (libc::EPOLLOUT | libc::EPOLLERR | libc::EPOLLHUP) as u32;

pub type NetBackendHandle = Arc<Mutex<NetBackend>>;
pub type NetWakeCallback = Arc<dyn Fn() + Send + Sync>;

#[cfg(feature = "guest-pte-diag")]
#[derive(Debug, Clone, Copy)]
pub struct GuestPteSnapshot {
    pub vaddr: u64,
    pub pml4e: Option<u64>,
    pub pdpte: Option<u64>,
    pub pde: Option<u64>,
    pub pte: Option<u64>,
    pub present: bool,
    pub huge_page: bool,
    pub failed_level: Option<&'static str>,
}

#[derive(Debug, Clone, Copy)]
pub struct NetPollRegistration {
    pub fd: RawFd,
    pub events: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct NetPollEvent {
    pub fd: RawFd,
    pub events: u32,
}

trait HostNetPoller: Send {
    fn sync(&mut self, regs: &[NetPollRegistration]) -> std::io::Result<()>;
    fn wait(&mut self, timeout: Duration) -> std::io::Result<Vec<NetPollEvent>>;
}

struct WakePipeWriter {
    fd: RawFd,
}

impl WakePipeWriter {
    fn kick(&self) {
        let byte = 1u8;
        unsafe {
            let _ = libc::write(self.fd, &byte as *const u8 as *const libc::c_void, 1);
        }
    }
}

impl Drop for WakePipeWriter {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.fd);
        }
    }
}

struct EpollPoller {
    epoll_fd: RawFd,
    wake_read_fd: RawFd,
    registered: HashMap<RawFd, u32>,
}

impl EpollPoller {
    fn new() -> std::io::Result<(Self, Arc<WakePipeWriter>)> {
        let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if epoll_fd < 0 {
            return Err(std::io::Error::last_os_error());
        }

        let mut pipe_fds = [0i32; 2];
        if unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
            let error = std::io::Error::last_os_error();
            unsafe {
                libc::close(epoll_fd);
            }
            return Err(error);
        }

        let wake_read_fd = pipe_fds[0];
        let wake_write_fd = pipe_fds[1];
        let mut wake_event = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: wake_read_fd as u64,
        };
        if unsafe { libc::epoll_ctl(epoll_fd, libc::EPOLL_CTL_ADD, wake_read_fd, &mut wake_event) }
            != 0
        {
            let error = std::io::Error::last_os_error();
            unsafe {
                libc::close(wake_read_fd);
                libc::close(wake_write_fd);
                libc::close(epoll_fd);
            }
            return Err(error);
        }

        Ok((
            Self {
                epoll_fd,
                wake_read_fd,
                registered: HashMap::new(),
            },
            Arc::new(WakePipeWriter { fd: wake_write_fd }),
        ))
    }

    fn drain_wakeups(&self) {
        let mut buf = [0u8; 64];
        loop {
            let ret = unsafe {
                libc::read(
                    self.wake_read_fd,
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if ret <= 0 {
                break;
            }
        }
    }
}

impl HostNetPoller for EpollPoller {
    fn sync(&mut self, regs: &[NetPollRegistration]) -> std::io::Result<()> {
        let mut desired = HashMap::with_capacity(regs.len());
        for reg in regs {
            desired.insert(reg.fd, reg.events);
        }

        let existing: Vec<RawFd> = self.registered.keys().copied().collect();
        for fd in existing {
            if !desired.contains_key(&fd) {
                if unsafe {
                    libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_DEL, fd, std::ptr::null_mut())
                } != 0
                {
                    let err = std::io::Error::last_os_error();
                    let raw = err.raw_os_error();
                    // EBADF: the fd has already been closed (e.g., the
                    // owning connection was dropped). The kernel
                    // auto-removes closed fds from epoll; swallow and
                    // forget so the reactor loop keeps making forward
                    // progress. Without this, every subsequent `sync()`
                    // call returns Err and the reactor spins logging
                    // "Bad file descriptor (os error 9)" indefinitely.
                    // ENOENT: already removed from epoll by some other
                    // path; also benign.
                    if raw != Some(libc::ENOENT) && raw != Some(libc::EBADF) {
                        return Err(err);
                    }
                }
                self.registered.remove(&fd);
            }
        }

        for reg in regs {
            let already_registered = self.registered.contains_key(&reg.fd);
            let mut event = libc::epoll_event {
                events: reg.events,
                u64: reg.fd as u64,
            };
            let mut op = if already_registered {
                libc::EPOLL_CTL_MOD
            } else {
                libc::EPOLL_CTL_ADD
            };
            let mut ret = unsafe { libc::epoll_ctl(self.epoll_fd, op, reg.fd, &mut event) };
            if ret != 0 {
                let err = std::io::Error::last_os_error();
                let raw = err.raw_os_error();
                if already_registered && raw == Some(libc::ENOENT) {
                    op = libc::EPOLL_CTL_ADD;
                    ret = unsafe { libc::epoll_ctl(self.epoll_fd, op, reg.fd, &mut event) };
                }
                if ret != 0 {
                    let err = std::io::Error::last_os_error();
                    let raw = err.raw_os_error();
                    if raw != Some(libc::EBADF) && raw != Some(libc::ENOENT) {
                        return Err(err);
                    }
                }
            }
            self.registered.insert(reg.fd, reg.events);
        }

        Ok(())
    }

    fn wait(&mut self, timeout: Duration) -> std::io::Result<Vec<NetPollEvent>> {
        let mut raw_events = vec![libc::epoll_event { events: 0, u64: 0 }; 128];
        let timeout_ms = timeout.as_millis().min(i32::MAX as u128) as i32;
        let n = unsafe {
            libc::epoll_wait(
                self.epoll_fd,
                raw_events.as_mut_ptr(),
                raw_events.len() as i32,
                timeout_ms,
            )
        };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                return Ok(Vec::new());
            }
            return Err(err);
        }

        let mut events = Vec::new();
        for event in raw_events.into_iter().take(n as usize) {
            let fd = event.u64 as RawFd;
            if fd == self.wake_read_fd {
                self.drain_wakeups();
                continue;
            }
            events.push(NetPollEvent {
                fd,
                events: event.events,
            });
        }
        Ok(events)
    }
}

impl Drop for EpollPoller {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.wake_read_fd);
            libc::close(self.epoll_fd);
        }
    }
}

#[derive(Clone)]
pub struct NetReactorHandle {
    tx: mpsc::Sender<NetReactorCommand>,
    wake: Arc<WakePipeWriter>,
}

impl NetReactorHandle {
    pub fn register_vm(
        &self,
        vm_id: u64,
        backend: NetBackendHandle,
        wake_cb: Option<NetWakeCallback>,
    ) {
        backend
            .lock()
            .unwrap()
            .attach_reactor_kick(self.kick_callback());
        let _ = self.tx.send(NetReactorCommand::Register {
            vm_id,
            backend,
            wake_cb,
        });
        self.wake.kick();
    }

    pub fn unregister_vm(&self, vm_id: u64) {
        let _ = self.tx.send(NetReactorCommand::Unregister { vm_id });
        self.wake.kick();
    }

    pub fn shutdown(&self) {
        let _ = self.tx.send(NetReactorCommand::Shutdown);
        self.wake.kick();
    }

    pub fn kick(&self) {
        self.wake.kick();
    }

    pub fn kick_callback(&self) -> Arc<dyn Fn() + Send + Sync> {
        let handle = self.clone();
        Arc::new(move || handle.kick())
    }
}

enum NetReactorCommand {
    Register {
        vm_id: u64,
        backend: NetBackendHandle,
        wake_cb: Option<NetWakeCallback>,
    },
    Unregister {
        vm_id: u64,
    },
    Shutdown,
}

struct RegisteredVm {
    backend: NetBackendHandle,
    wake_cb: Option<NetWakeCallback>,
}

pub fn spawn_net_reactor(
    thread_name: &str,
    core_id: Option<usize>,
) -> std::io::Result<(NetReactorHandle, JoinHandle<()>)> {
    let (poller, wake_writer) = EpollPoller::new()?;
    let (tx, rx) = mpsc::channel();
    let handle = NetReactorHandle {
        tx,
        wake: wake_writer,
    };
    let thread_handle = {
        let rx = rx;
        std::thread::Builder::new()
            .name(thread_name.to_string())
            .spawn(move || run_net_reactor(poller, rx, core_id))
            .map_err(std::io::Error::other)?
    };
    Ok((handle, thread_handle))
}

fn run_net_reactor(
    mut poller: EpollPoller,
    rx: mpsc::Receiver<NetReactorCommand>,
    core_id: Option<usize>,
) {
    if let Some(core_id) = core_id {
        unsafe {
            let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut cpuset);
            libc::CPU_SET(core_id, &mut cpuset);
            if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &cpuset) != 0 {
                warn!(
                    core_id,
                    error = %std::io::Error::last_os_error(),
                    "failed to pin net reactor thread"
                );
            } else {
                info!(core_id, "net reactor thread pinned");
            }
        }
    }

    let mut vms: HashMap<u64, RegisteredVm> = HashMap::new();
    let mut fd_owners: HashMap<RawFd, u64> = HashMap::new();

    loop {
        let mut should_shutdown = false;
        while let Ok(cmd) = rx.try_recv() {
            match cmd {
                NetReactorCommand::Register {
                    vm_id,
                    backend,
                    wake_cb,
                } => {
                    vms.insert(vm_id, RegisteredVm { backend, wake_cb });
                }
                NetReactorCommand::Unregister { vm_id } => {
                    vms.remove(&vm_id);
                }
                NetReactorCommand::Shutdown => {
                    should_shutdown = true;
                }
            }
        }

        if should_shutdown {
            break;
        }

        let mut regs = Vec::new();
        fd_owners.clear();
        for (vm_id, registered) in &vms {
            let mut backend = registered.backend.lock().unwrap();
            backend.flush_reactor_housekeeping();
            for reg in backend.registered_fds() {
                fd_owners.insert(reg.fd, *vm_id);
                regs.push(reg);
            }
        }

        if let Err(error) = poller.sync(&regs) {
            warn!(error = %error, "net reactor failed to sync epoll registrations");
        }

        let events = match poller.wait(Duration::from_millis(10)) {
            Ok(events) => events,
            Err(error) => {
                warn!(error = %error, "net reactor epoll wait failed");
                continue;
            }
        };

        for event in events {
            let Some(vm_id) = fd_owners.get(&event.fd).copied() else {
                continue;
            };
            let Some(registered) = vms.get(&vm_id) else {
                continue;
            };
            let delivered = {
                let mut backend = registered.backend.lock().unwrap();
                backend.handle_ready_fd(event.fd, event.events)
            };
            if delivered && let Some(wake_cb) = &registered.wake_cb {
                wake_cb();
            }
        }
    }
}

/// Per-connection host state, including a deferred-write buffer used when
/// the kernel's send buffer is temporarily full.
///
/// Design note (deferred write buffer):
/// Per-connection sockets are non-blocking (set at `process_connect` and
/// `handle_listener_ready`). A non-blocking `write_all` can return
/// `Err(io::ErrorKind::WouldBlock)` when the kernel socket buffer is full
/// under load — this is a NORMAL transient condition, not a fatal error.
/// Previously `drain_tx` treated any error identically and dropped the
/// connection, causing the peer to see `UnexpectedEof` on `read_exact`.
///
/// Instead, on `WouldBlock` we stash the unwritten bytes in `pending_write`
/// and ask the reactor (via `EPOLLOUT`) to wake us when the kernel has
/// drained its buffer. The `handle_connection_ready` path then flushes
/// the pending bytes and drops `EPOLLOUT` interest once fully drained.
///
/// If a FIN/close TX descriptor arrives while `pending_write` is still
/// populated (e.g., HTTP-style "send reply then FIN"), we set
/// `close_after_flush = true` rather than closing immediately. The close
/// runs only once the buffer has been fully written.
struct HostConnection {
    stream: TcpStream,
    /// Bytes that couldn't be written synchronously — waiting for
    /// `EPOLLOUT` to signal kernel send-buffer headroom.
    pending_write: VecDeque<u8>,
    /// When true, the connection should be closed (shutdown + removed)
    /// as soon as `pending_write` drains. Set by `drain_tx` when a
    /// FIN descriptor arrives while a write is still pending.
    close_after_flush: bool,
    /// Host socket read side has observed EOF from the peer. This is a
    /// TCP half-close, not a full connection close: the guest may still
    /// send a reply before it closes its own side.
    read_closed: bool,
}

impl HostConnection {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            pending_write: VecDeque::new(),
            close_after_flush: false,
            read_closed: false,
        }
    }
}

struct HostListener {
    listener: TcpListener,
    pending_accept_seq: Option<u32>,
    accepted: VecDeque<u32>,
}

struct PendingRx {
    conn_id: u32,
    flags: u16,
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct GuestPacketFrame {
    pub data: Vec<u8>,
    pub flags: u16,
    pub queue_id: u16,
}

#[derive(Debug, Clone, Copy)]
pub struct GuestPacketRef<'a> {
    pub data: &'a [u8],
    pub flags: u16,
    pub queue_id: u16,
}

impl GuestPacketFrame {
    pub fn from_ref(frame: GuestPacketRef<'_>) -> Self {
        Self {
            data: frame.data.to_vec(),
            flags: frame.flags,
            queue_id: frame.queue_id,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxDrainStats {
    pub frames: usize,
    pub bytes: u64,
    pub invalid_desc: u64,
    pub drops: u64,
    pub ring_high_water: u32,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketRxBatchStats {
    pub delivered_frames: usize,
    pub delivered_bytes: u64,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketQueuePressureSnapshot {
    pub lane_count: usize,
    pub rx_occupancy: u32,
    pub tx_occupancy: u32,
    pub rx_busy_lanes: u32,
    pub tx_busy_lanes: u32,
    pub rx_full_lanes: u32,
    pub tx_full_lanes: u32,
    pub rx_busy_lane_mask: u64,
    pub tx_busy_lane_mask: u64,
    pub rx_full_lane_mask: u64,
    pub tx_full_lane_mask: u64,
    pub rx_oldest_busy_since_tsc: Option<u64>,
    pub tx_oldest_busy_since_tsc: Option<u64>,
}

/// Passive per-VM net-region view plus legacy connection state.
pub struct NetBackend {
    mode: VmNetMode,
    device_config: VmNetConfig,
    connections: HashMap<u32, HostConnection>,
    listeners: HashMap<u32, HostListener>,
    pending_completions: VecDeque<NetCompletion>,
    pending_rx: VecDeque<PendingRx>,
    next_conn_id: u32,
    guest_mem_base: *mut u8,
    guest_mem_size: u64,
    net_layout: NetRegionLayout,
    enabled: bool,
    reactor_kick: Option<Arc<dyn Fn() + Send + Sync>>,
    packet_rx_busy_since_tsc: [u64; NET_PACKET_MAX_LANES as usize],
    packet_tx_busy_since_tsc: [u64; NET_PACKET_MAX_LANES as usize],
}

unsafe impl Send for NetBackend {}

impl NetBackend {
    pub fn new(guest_mem_base: *mut u8, guest_mem_size: u64) -> Self {
        Self::new_with_config(guest_mem_base, guest_mem_size, VmNetConfig::default())
    }

    pub fn new_with_config(
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
        device_config: VmNetConfig,
    ) -> Self {
        Self::new_with_config_and_vcpus(guest_mem_base, guest_mem_size, device_config, 1)
    }

    pub fn new_with_config_and_vcpus(
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
        device_config: VmNetConfig,
        configured_vcpus: usize,
    ) -> Self {
        let packet_lane_count = if device_config.mode == VmNetMode::Packet {
            packet_default_lane_count(configured_vcpus.max(1))
        } else {
            1
        };
        let net_layout = net_region_layout_with_packet_buf_size(
            guest_mem_size,
            packet_lane_count as u16,
            device_config.packet_buf_size(),
        );
        let enabled = net_layout.size <= guest_mem_size
            && net_layout.base.saturating_add(net_layout.size) <= guest_mem_size;
        let backend = Self {
            mode: device_config.mode,
            device_config,
            connections: HashMap::new(),
            listeners: HashMap::new(),
            pending_completions: VecDeque::new(),
            pending_rx: VecDeque::new(),
            next_conn_id: 1,
            guest_mem_base,
            guest_mem_size,
            net_layout,
            enabled,
            reactor_kick: None,
            packet_rx_busy_since_tsc: [0; NET_PACKET_MAX_LANES as usize],
            packet_tx_busy_since_tsc: [0; NET_PACKET_MAX_LANES as usize],
        };
        backend.init_shared_region();
        backend
    }

    #[cfg(feature = "guest-pte-diag")]
    fn read_guest_u64(&self, gpa: u64) -> Option<u64> {
        if gpa.checked_add(8)? > self.guest_mem_size {
            return None;
        }
        let ptr = unsafe { self.guest_mem_base.add(gpa as usize) as *const u64 };
        Some(unsafe { ptr::read_volatile(ptr) })
    }

    #[cfg(feature = "guest-pte-diag")]
    pub fn guest_pte_snapshot(&self, vaddr: u64) -> GuestPteSnapshot {
        self.guest_pte_snapshot_from_root(PML4_ADDR, vaddr)
    }

    #[cfg(feature = "guest-pte-diag")]
    pub fn guest_pte_snapshot_from_root(&self, pml4_addr: u64, vaddr: u64) -> GuestPteSnapshot {
        let pml4_idx = (vaddr >> 39) & 0x1ff;
        let pdpt_idx = (vaddr >> 30) & 0x1ff;
        let pd_idx = (vaddr >> 21) & 0x1ff;
        let pt_idx = (vaddr >> 12) & 0x1ff;

        let Some(pml4e) = self.read_guest_u64(pml4_addr + pml4_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: None,
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pml4"),
            };
        };
        if (pml4e & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pml4"),
            };
        }

        let Some(pdpte) = self.read_guest_u64((pml4e & PTE_ADDR_MASK) + pdpt_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pdpt"),
            };
        };
        if (pdpte & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pdpt"),
            };
        }

        let Some(pde) = self.read_guest_u64((pdpte & PTE_ADDR_MASK) + pd_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pd"),
            };
        };
        if (pde & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pd"),
            };
        }
        if (pde & PAGE_PS) != 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: true,
                huge_page: true,
                failed_level: None,
            };
        }

        let Some(pte) = self.read_guest_u64((pde & PTE_ADDR_MASK) + pt_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pt"),
            };
        };
        GuestPteSnapshot {
            vaddr,
            pml4e: Some(pml4e),
            pdpte: Some(pdpte),
            pde: Some(pde),
            pte: Some(pte),
            present: (pte & PAGE_PRESENT) != 0,
            huge_page: false,
            failed_level: ((pte & PAGE_PRESENT) == 0).then_some("pte"),
        }
    }

    pub fn attach_reactor_kick(&mut self, kick: Arc<dyn Fn() + Send + Sync>) {
        self.reactor_kick = Some(kick);
    }

    fn notify_reactor(&self) {
        if let Some(kick) = &self.reactor_kick {
            kick();
        }
    }

    pub fn net_mode(&self) -> VmNetMode {
        self.mode
    }

    pub fn packet_lane_count(&self) -> usize {
        self.net_layout.packet_lane_count.max(1) as usize
    }

    pub fn packet_buf_size(&self) -> usize {
        self.net_layout.packet_buf_size as usize
    }

    pub fn net_region_layout(&self) -> NetRegionLayout {
        self.net_layout
    }

    fn rx_packet_base_idx(&self) -> u32 {
        self.net_layout.tx_packet_slots
    }

    pub fn device_config(&self) -> &VmNetConfig {
        &self.device_config
    }

    pub fn device_status_snapshot(&self) -> Option<NetDeviceStatus> {
        if !self.enabled {
            return None;
        }
        Some(unsafe { ptr::read_volatile(self.device_status_ptr()) })
    }

    pub fn wake_interest_snapshot(&self) -> Option<NetWakeInterest> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        for _ in 0..3 {
            let generation_before =
                unsafe { ptr::read_volatile(&(*self.wake_interest_ptr()).generation) };
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let snapshot = unsafe { ptr::read_volatile(self.wake_interest_ptr()) };
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let generation_after =
                unsafe { ptr::read_volatile(&(*self.wake_interest_ptr()).generation) };
            if generation_before == generation_after && snapshot.abi_version == NET_ABI_VERSION {
                return Some(snapshot);
            }
        }

        None
    }

    pub fn device_profile_snapshot(&self) -> Option<NetDeviceProfile> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let snapshot = unsafe { ptr::read_volatile(self.device_profile_ptr()) };
        (snapshot.abi_version == NET_ABI_VERSION).then_some(snapshot)
    }

    fn init_shared_region(&self) {
        if !self.enabled {
            return;
        }

        let mode: NetMode = self.mode.into();
        let packet_lane_count = self.packet_lane_count();
        unsafe {
            ptr::write_volatile(
                self.region_header(),
                NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
                    mode,
                    packet_lane_count as u16,
                    self.net_layout.packet_buf_size,
                ),
            );
            ptr::write_volatile(self.device_config_ptr(), self.shared_device_config());
            ptr::write_volatile(
                self.device_status_ptr(),
                NetDeviceStatus::new(
                    match self.mode {
                        VmNetMode::Disabled => NetDeviceState::Down,
                        VmNetMode::HostSocket => NetDeviceState::Ready,
                        VmNetMode::Packet => NetDeviceState::LinkUp,
                    },
                    self.device_config.effective_mtu(),
                ),
            );
            ptr::write_volatile(self.wake_interest_ptr(), NetWakeInterest::new());
            ptr::write_volatile(self.device_profile_ptr(), NetDeviceProfile::new());
            ptr::write_volatile(self.command_ring(), NetQueueHeader::new(NET_CTRL_RING_LEN));
            ptr::write_volatile(
                self.completion_ring(),
                NetQueueHeader::new(NET_CTRL_RING_LEN),
            );
            ptr::write_volatile(self.tx_ring(), NetQueueHeader::new(NET_DESC_RING_LEN));
            ptr::write_volatile(self.rx_ring(), NetQueueHeader::new(NET_DESC_RING_LEN));
            for lane in 0..packet_lane_count {
                let meta =
                    NetPacketLane::new_with_lane_count(lane as u16, packet_lane_count as u16);
                ptr::write_volatile(self.packet_lane_ptr(lane), meta);
                ptr::write_volatile(
                    self.packet_lane_tx_ring_unchecked(lane),
                    NetQueueHeader::new(meta.ring_len),
                );
                ptr::write_volatile(
                    self.packet_lane_rx_ring_unchecked(lane),
                    NetQueueHeader::new(meta.ring_len),
                );
            }
        }
    }

    fn shared_device_config(&self) -> NetDeviceConfig {
        match self.mode {
            VmNetMode::Disabled => NetDeviceConfig::disabled(),
            VmNetMode::HostSocket => NetDeviceConfig::host_socket(),
            VmNetMode::Packet => NetDeviceConfig::packet(
                self.device_config.mac,
                self.device_config.ipv4,
                self.device_config.netmask,
                self.device_config.gateway,
                self.device_config.effective_mtu(),
            ),
        }
    }

    #[inline]
    fn guest_ptr<T>(&self, gpa: u64) -> *mut T {
        assert!(
            gpa + core::mem::size_of::<T>() as u64 <= self.guest_mem_size,
            "GPA {:#x} out of bounds (mem_size={:#x})",
            gpa,
            self.guest_mem_size
        );
        unsafe { self.guest_mem_base.add(gpa as usize) as *mut T }
    }

    #[inline]
    fn region_header(&self) -> *mut NetRegionHeader {
        self.guest_ptr(self.net_layout.base + NET_REGION_HEADER_OFFSET)
    }

    #[inline]
    fn device_config_ptr(&self) -> *mut NetDeviceConfig {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_CONFIG_OFFSET)
    }

    #[inline]
    fn device_status_ptr(&self) -> *mut NetDeviceStatus {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_STATUS_OFFSET)
    }

    #[inline]
    fn wake_interest_ptr(&self) -> *mut NetWakeInterest {
        self.guest_ptr(self.net_layout.base + NET_WAKE_INTEREST_OFFSET)
    }

    #[inline]
    fn device_profile_ptr(&self) -> *mut NetDeviceProfile {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_PROFILE_OFFSET)
    }

    #[inline]
    fn command_ring(&self) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + NET_COMMAND_RING_OFFSET)
    }

    #[inline]
    fn completion_ring(&self) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + NET_COMPLETION_RING_OFFSET)
    }

    #[inline]
    fn tx_ring(&self) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + NET_TX_QUEUE_OFFSET)
    }

    #[inline]
    fn rx_ring(&self) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + NET_RX_QUEUE_OFFSET)
    }

    #[inline]
    fn packet_lane_ptr(&self, lane: usize) -> *mut NetPacketLane {
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let base = self.net_layout.base + header.packet_lane_table_offset as u64;
        self.guest_ptr(base + (lane as u64) * header.packet_lane_entry_size as u64)
    }

    #[inline]
    fn packet_lane_tx_ring_unchecked(&self, lane: usize) -> *mut NetQueueHeader {
        let lane = NetPacketLane::new(lane as u16);
        self.guest_ptr(self.net_layout.base + lane.tx_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_rx_ring_unchecked(&self, lane: usize) -> *mut NetQueueHeader {
        let lane = NetPacketLane::new(lane as u16);
        self.guest_ptr(self.net_layout.base + lane.rx_queue_offset as u64)
    }

    fn packet_lane_meta(&self, lane: usize) -> Option<NetPacketLane> {
        if lane >= self.packet_lane_count() {
            return None;
        }
        let meta = unsafe { ptr::read_volatile(self.packet_lane_ptr(lane)) };
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let tx_end = meta.tx_packet_base_idx.saturating_add(meta.tx_packet_slots);
        let rx_end = meta.rx_packet_base_idx.saturating_add(meta.rx_packet_slots);
        if meta.abi_version != NET_ABI_VERSION
            || meta.lane_id as usize != lane
            || meta.ring_len == 0
            || meta.ring_len > hyperflux_common::NET_PACKET_LANE_DESC_RING_LEN
            || !meta.ring_len.is_power_of_two()
            || meta.tx_packet_slots != meta.ring_len
            || meta.rx_packet_slots != meta.ring_len
            || tx_end > header.tx_packet_slots
            || meta.rx_packet_base_idx < header.tx_packet_slots
            || rx_end > header.packet_slot_count
        {
            return None;
        }
        Some(meta)
    }

    #[inline]
    fn packet_lane_tx_ring(&self, meta: NetPacketLane) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + meta.tx_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_rx_ring(&self, meta: NetPacketLane) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + meta.rx_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_tx_packet_desc_slot(
        &self,
        meta: NetPacketLane,
        index: u32,
    ) -> *mut NetPacketDesc {
        self.guest_ptr(
            self.net_layout.base
                + meta.tx_desc_offset as u64
                + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64,
        )
    }

    #[inline]
    fn packet_lane_rx_packet_desc_slot(
        &self,
        meta: NetPacketLane,
        index: u32,
    ) -> *mut NetPacketDesc {
        self.guest_ptr(
            self.net_layout.base
                + meta.rx_desc_offset as u64
                + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64,
        )
    }

    #[inline]
    fn command_slot(&self, index: u32) -> *mut NetCommand {
        let base = self.net_layout.base
            + NET_COMMAND_RING_OFFSET
            + core::mem::size_of::<NetQueueHeader>() as u64;
        self.guest_ptr(base + (index as u64) * core::mem::size_of::<NetCommand>() as u64)
    }

    #[inline]
    fn completion_slot(&self, index: u32) -> *mut NetCompletion {
        let base = self.net_layout.base
            + NET_COMPLETION_RING_OFFSET
            + core::mem::size_of::<NetQueueHeader>() as u64;
        self.guest_ptr(base + (index as u64) * core::mem::size_of::<NetCompletion>() as u64)
    }

    #[inline]
    fn tx_desc_slot(&self, index: u32) -> *mut NetDesc {
        let base = self.net_layout.base
            + NET_TX_QUEUE_OFFSET
            + core::mem::size_of::<NetQueueHeader>() as u64;
        self.guest_ptr(base + (index as u64) * core::mem::size_of::<NetDesc>() as u64)
    }

    #[inline]
    fn rx_desc_slot(&self, index: u32) -> *mut NetDesc {
        let base = self.net_layout.base
            + NET_RX_QUEUE_OFFSET
            + core::mem::size_of::<NetQueueHeader>() as u64;
        self.guest_ptr(base + (index as u64) * core::mem::size_of::<NetDesc>() as u64)
    }

    #[inline]
    fn conn_entry(&self, conn_id: u32) -> *mut NetConnEntry {
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let base = self.net_layout.base + header.conn_table_offset as u64;
        self.guest_ptr(base + conn_id as u64 * core::mem::size_of::<NetConnEntry>() as u64)
    }

    #[inline]
    fn packet_buf(&self, buf_idx: u32) -> *mut u8 {
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let base = self.net_layout.base + header.packet_arena_offset as u64;
        self.guest_ptr::<u8>(base + buf_idx as u64 * header.packet_buf_size as u64)
    }

    fn increment_status_counter(&self, update: impl FnOnce(&mut NetDeviceStatus)) {
        if !self.enabled {
            return;
        }
        unsafe {
            let mut status = ptr::read_volatile(self.device_status_ptr());
            update(&mut status);
            ptr::write_volatile(self.device_status_ptr(), status);
        }
    }

    #[inline]
    fn ring_occupancy(head: u32, tail: u32, size: u32) -> u32 {
        if size == 0 || !size.is_power_of_two() {
            return 0;
        }
        head.wrapping_sub(tail) & (size - 1)
    }

    #[inline]
    fn packet_ring_size_is_valid(size: u32) -> bool {
        size > 0 && size <= NET_DESC_RING_LEN && size.is_power_of_two()
    }

    #[inline]
    fn packet_lane_buf_idx_is_valid(meta: NetPacketLane, buf_idx: u32, tx: bool) -> bool {
        let (base, slots) = if tx {
            (meta.tx_packet_base_idx, meta.tx_packet_slots)
        } else {
            (meta.rx_packet_base_idx, meta.rx_packet_slots)
        };
        buf_idx >= base && buf_idx < base.saturating_add(slots)
    }

    pub fn drain_packet_tx_lane_borrowed(
        &mut self,
        lane: usize,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 {
            return PacketTxDrainStats::default();
        }

        let Some(meta) = self.packet_lane_meta(lane) else {
            let stats = PacketTxDrainStats {
                invalid_desc: 1,
                drops: 1,
                ..Default::default()
            };
            self.increment_status_counter(|status| {
                status.tx_drops = status.tx_drops.saturating_add(1);
                status.tx_invalid_desc = status.tx_invalid_desc.saturating_add(1);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };

        let ring = self.packet_lane_tx_ring(meta);
        let mut stats = PacketTxDrainStats::default();
        let mut frames = Vec::new();
        let mut processed = 0usize;
        let mut new_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        while processed < budget {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = new_tail;
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                stats.drops = stats.drops.saturating_add(1);
                break;
            }
            stats.ring_high_water = stats
                .ring_high_water
                .max(Self::ring_occupancy(head, tail, size));
            if head == tail {
                break;
            }

            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let desc =
                unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
            let len = desc.len as usize;
            if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                || len > self.packet_buf_size()
            {
                stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                stats.drops = stats.drops.saturating_add(1);
                processed += 1;
                new_tail = (tail + 1) & (size - 1);
                continue;
            }

            let data = unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
            frames.push(GuestPacketRef {
                data,
                flags: desc.flags,
                queue_id: desc.queue_id,
            });
            stats.frames += 1;
            stats.bytes = stats.bytes.saturating_add(len as u64);
            processed += 1;
            new_tail = (tail + 1) & (size - 1);
        }

        if !frames.is_empty() {
            on_frames(&frames);
        }

        if processed > 0 {
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, new_tail);
            }
        }

        if stats.frames > 0 || stats.invalid_desc > 0 || stats.ring_high_water > 0 {
            let count = stats.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(stats.bytes);
                status.tx_drops = status.tx_drops.saturating_add(stats.drops);
                status.tx_invalid_desc = status.tx_invalid_desc.saturating_add(stats.invalid_desc);
                status.tx_ring_high_water = status.tx_ring_high_water.max(stats.ring_high_water);
                if stats.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        stats
    }

    pub fn drain_packet_tx_borrowed(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 {
            return PacketTxDrainStats::default();
        }

        let mut aggregate = PacketTxDrainStats::default();
        let mut remaining = budget;
        for lane in 0..self.packet_lane_count() {
            if remaining == 0 {
                break;
            }
            let stats = self.drain_packet_tx_lane_borrowed(lane, remaining, |frames| {
                on_frames(frames);
            });
            remaining = remaining.saturating_sub(stats.frames + stats.invalid_desc as usize);
            aggregate.frames += stats.frames;
            aggregate.bytes = aggregate.bytes.saturating_add(stats.bytes);
            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(stats.invalid_desc);
            aggregate.drops = aggregate.drops.saturating_add(stats.drops);
            aggregate.ring_high_water = aggregate.ring_high_water.max(stats.ring_high_water);
        }
        aggregate
    }

    pub fn packet_tx_occupancy_snapshot(&self) -> Option<u32> {
        self.packet_tx_coalesce_snapshot(0, |_| true)
            .map(|(occupancy, _)| occupancy)
    }

    pub fn packet_queue_pressure_snapshot(
        &mut self,
        now_tsc: u64,
    ) -> Option<PacketQueuePressureSnapshot> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        let lane_count = self.packet_lane_count().min(NET_PACKET_MAX_LANES as usize);
        let mut snapshot = PacketQueuePressureSnapshot {
            lane_count,
            ..PacketQueuePressureSnapshot::default()
        };

        for lane in 0..lane_count {
            let meta = self.packet_lane_meta(lane)?;

            let rx_ring = self.packet_lane_rx_ring(meta);
            let rx_head = unsafe { ptr::read_volatile(&(*rx_ring).head) };
            let rx_tail = unsafe { ptr::read_volatile(&(*rx_ring).tail) };
            let rx_size = unsafe { ptr::read_volatile(&(*rx_ring).size) };
            if !Self::packet_ring_size_is_valid(rx_size) || rx_head >= rx_size || rx_tail >= rx_size
            {
                return None;
            }
            let rx_occupancy = Self::ring_occupancy(rx_head, rx_tail, rx_size);
            snapshot.rx_occupancy = snapshot.rx_occupancy.saturating_add(rx_occupancy);
            if rx_occupancy == 0 {
                self.packet_rx_busy_since_tsc[lane] = 0;
            } else {
                if self.packet_rx_busy_since_tsc[lane] == 0 {
                    self.packet_rx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.rx_busy_lanes = snapshot.rx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.rx_busy_lane_mask |= 1u64 << lane;
                }
                if rx_occupancy >= rx_size.saturating_sub(1) {
                    snapshot.rx_full_lanes = snapshot.rx_full_lanes.saturating_add(1);
                    if lane < 64 {
                        snapshot.rx_full_lane_mask |= 1u64 << lane;
                    }
                }
                let since = self.packet_rx_busy_since_tsc[lane];
                snapshot.rx_oldest_busy_since_tsc = Some(
                    snapshot
                        .rx_oldest_busy_since_tsc
                        .map_or(since, |oldest| oldest.min(since)),
                );
            }

            let tx_ring = self.packet_lane_tx_ring(meta);
            let tx_head = unsafe { ptr::read_volatile(&(*tx_ring).head) };
            let tx_tail = unsafe { ptr::read_volatile(&(*tx_ring).tail) };
            let tx_size = unsafe { ptr::read_volatile(&(*tx_ring).size) };
            if !Self::packet_ring_size_is_valid(tx_size) || tx_head >= tx_size || tx_tail >= tx_size
            {
                return None;
            }
            let tx_occupancy = Self::ring_occupancy(tx_head, tx_tail, tx_size);
            snapshot.tx_occupancy = snapshot.tx_occupancy.saturating_add(tx_occupancy);
            if tx_occupancy == 0 {
                self.packet_tx_busy_since_tsc[lane] = 0;
            } else {
                if self.packet_tx_busy_since_tsc[lane] == 0 {
                    self.packet_tx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.tx_busy_lanes = snapshot.tx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.tx_busy_lane_mask |= 1u64 << lane;
                }
                if tx_occupancy >= tx_size.saturating_sub(1) {
                    snapshot.tx_full_lanes = snapshot.tx_full_lanes.saturating_add(1);
                    if lane < 64 {
                        snapshot.tx_full_lane_mask |= 1u64 << lane;
                    }
                }
                let since = self.packet_tx_busy_since_tsc[lane];
                snapshot.tx_oldest_busy_since_tsc = Some(
                    snapshot
                        .tx_oldest_busy_since_tsc
                        .map_or(since, |oldest| oldest.min(since)),
                );
            }
        }

        for lane in lane_count..NET_PACKET_MAX_LANES as usize {
            self.packet_rx_busy_since_tsc[lane] = 0;
            self.packet_tx_busy_since_tsc[lane] = 0;
        }

        Some(snapshot)
    }

    pub fn packet_tx_coalesce_snapshot<F>(
        &self,
        inspect_limit: usize,
        mut frame_is_deferrable: F,
    ) -> Option<(u32, bool)>
    where
        F: FnMut(&[u8]) -> bool,
    {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        let mut total_occupancy = 0u32;
        let mut remaining_inspect = inspect_limit;
        let mut all_deferrable = true;

        for lane in 0..self.packet_lane_count() {
            let meta = self.packet_lane_meta(lane)?;
            let ring = self.packet_lane_tx_ring(meta);
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                return None;
            }

            let occupancy = Self::ring_occupancy(head, tail, size);
            total_occupancy = total_occupancy.saturating_add(occupancy);
            if occupancy == 0 || remaining_inspect == 0 {
                continue;
            }

            let mut idx = tail;
            let inspect_count = remaining_inspect.min(occupancy as usize) as u32;
            remaining_inspect = remaining_inspect.saturating_sub(inspect_count as usize);
            for _ in 0..inspect_count {
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, idx)) };
                let len = desc.len as usize;
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len == 0
                    || len > self.packet_buf_size()
                {
                    all_deferrable = false;
                    break;
                }
                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                if !frame_is_deferrable(data) {
                    all_deferrable = false;
                    break;
                }
                idx = (idx + 1) & (size - 1);
            }
        }

        Some((total_occupancy, all_deferrable))
    }

    pub fn drain_packet_tx(&mut self, budget: usize) -> Vec<GuestPacketFrame> {
        let mut frames = Vec::new();
        self.drain_packet_tx_borrowed(budget, |borrowed| {
            frames.extend(borrowed.iter().copied().map(GuestPacketFrame::from_ref));
        });
        frames
    }

    pub fn push_packet_rx_batch<'a>(
        &mut self,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane(0, frames)
    }

    pub fn push_packet_rx_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        let mut stats = PacketRxBatchStats::default();
        if !self.enabled || self.mode != VmNetMode::Packet {
            return stats;
        }

        let mut frames = frames.into_iter();
        let Some(meta) = self.packet_lane_meta(lane) else {
            if let Some(frame) = frames.next() {
                stats.dropped_frames = 1;
                stats.dropped_bytes = frame.len() as u64;
            }
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };

        let ring = self.packet_lane_rx_ring(meta);
        let mut rx_ring_high_water = 0u32;
        let mut rx_truncated = 0u64;
        let mut invalid_ring = false;
        let mut head = unsafe { ptr::read_volatile(&(*ring).head) };
        let mut tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
            if let Some(frame) = frames.next() {
                stats.dropped_frames = 1;
                stats.dropped_bytes = frame.len() as u64;
            }
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            invalid_ring = true;
        }
        if invalid_ring {
            return stats;
        }

        for frame in frames {
            if frame.len() > self.packet_buf_size() {
                stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.len() as u64);
                rx_truncated = rx_truncated.saturating_add(1);
                continue;
            }

            let mut next_head = (head + 1) & (size - 1);
            if next_head == tail {
                let refreshed_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
                if refreshed_tail < size {
                    tail = refreshed_tail;
                    next_head = (head + 1) & (size - 1);
                }
            }
            if next_head == tail {
                stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.len() as u64);
                rx_ring_high_water = rx_ring_high_water.max(size.saturating_sub(1));
                break;
            }

            let len = frame.len();
            let buf_idx = meta.rx_packet_base_idx + head;
            unsafe {
                core::ptr::copy_nonoverlapping(frame.as_ptr(), self.packet_buf(buf_idx), len);
                ptr::write_volatile(
                    self.packet_lane_rx_packet_desc_slot(meta, head),
                    NetPacketDesc {
                        buf_idx,
                        len: len as u16,
                        queue_id: lane as u16,
                        ..NetPacketDesc::empty()
                    },
                );
            }

            stats.delivered_frames += 1;
            stats.delivered_bytes = stats.delivered_bytes.saturating_add(len as u64);
            rx_ring_high_water =
                rx_ring_high_water.max(Self::ring_occupancy(next_head, tail, size));
            head = next_head;
        }

        if stats.delivered_frames > 0 {
            unsafe {
                std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                ptr::write_volatile(&mut (*ring).head, head);
            }
        }

        if stats.delivered_frames > 0 || stats.dropped_frames > 0 || rx_ring_high_water > 0 {
            self.increment_status_counter(|status| {
                status.rx_packets = status
                    .rx_packets
                    .saturating_add(stats.delivered_frames as u64);
                status.rx_bytes = status.rx_bytes.saturating_add(stats.delivered_bytes);
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.rx_truncated = status.rx_truncated.saturating_add(rx_truncated);
                status.rx_ring_high_water = status.rx_ring_high_water.max(rx_ring_high_water);
                if invalid_ring || rx_truncated > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        stats
    }

    pub fn packet_rx_lane_available_slots(&self, lane: usize) -> Option<usize> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return Some(0);
        }
        let meta = self.packet_lane_meta(lane)?;
        let ring = self.packet_lane_rx_ring(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
            return None;
        }
        let occupancy = Self::ring_occupancy(head, tail, size);
        Some(size.saturating_sub(1).saturating_sub(occupancy) as usize)
    }

    pub fn packet_rx_lane_has_space(&self, lane: usize) -> Option<bool> {
        self.packet_rx_lane_available_slots(lane)
            .map(|slots| slots > 0)
    }

    pub fn push_packet_rx(&mut self, frame: &[u8]) -> bool {
        self.push_packet_rx_batch(core::iter::once(frame))
            .delivered_frames
            == 1
    }

    fn alloc_conn_id(&mut self) -> Result<u32, GuestNetError> {
        if self.next_conn_id > hyperflux_common::NET_MAX_CONNS {
            return Err(GuestNetError::TooManyConns);
        }
        let id = self.next_conn_id;
        self.next_conn_id += 1;
        Ok(id)
    }

    fn free_conn_id(&mut self, _conn_id: u32) {
        // Intentionally no-op. The net ABI identifies packets only by conn_id,
        // with no generation/epoch. Reusing an id within one VM lifetime can
        // route a late TX descriptor from an old guest TcpStream into a new
        // host-owned connection with the same id.
    }

    fn set_conn_entry(
        &mut self,
        conn_id: u32,
        state: NetConnState,
        local_port: u16,
        peer_ip: u32,
        peer_port: u16,
    ) {
        if conn_id == 0 || conn_id > hyperflux_common::NET_MAX_CONNS {
            return;
        }
        let entry = NetConnEntry {
            conn_id,
            state: state as u8,
            proto: 0,
            queue_shard: 0,
            flags: 0,
            peer_ip,
            peer_port,
            local_port,
            _reserved: [0u8; 16],
        };
        unsafe {
            ptr::write_volatile(self.conn_entry(conn_id), entry);
        }
    }

    fn clear_conn_entry(&mut self, conn_id: u32) {
        if conn_id == 0 || conn_id > hyperflux_common::NET_MAX_CONNS {
            return;
        }
        unsafe {
            ptr::write_volatile(self.conn_entry(conn_id), NetConnEntry::empty());
        }
    }

    fn queue_completion(
        &mut self,
        seq: u32,
        kind: NetCmdKind,
        status: NetCompletionStatus,
        conn_id: u32,
        error: GuestNetError,
    ) {
        self.pending_completions.push_back(NetCompletion {
            seq,
            kind: kind as u8,
            status: status as u8,
            _pad0: [0u8; 2],
            conn_id,
            error_code: error as u32,
            _reserved: [0u8; 16],
        });
    }

    fn flush_pending_completions(&mut self) {
        if !self.enabled {
            return;
        }
        let ring = self.completion_ring();
        while let Some(completion) = self.pending_completions.front().copied() {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            let next_head = (head + 1) & (size - 1);
            if next_head == tail {
                break;
            }
            unsafe {
                ptr::write_volatile(self.completion_slot(head), completion);
                std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                ptr::write_volatile(&mut (*ring).head, next_head);
            }
            self.pending_completions.pop_front();
        }
    }

    fn queue_rx_packet(&mut self, conn_id: u32, flags: u16, data: &[u8]) {
        self.pending_rx.push_back(PendingRx {
            conn_id,
            flags,
            data: data.to_vec(),
        });
    }

    fn flush_pending_rx(&mut self) -> bool {
        if !self.enabled {
            return false;
        }
        let ring = self.rx_ring();
        let mut delivered = false;

        while let Some(packet) = self.pending_rx.front() {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            let next_head = (head + 1) & (size - 1);
            if next_head == tail {
                break;
            }

            let buf_idx = self.rx_packet_base_idx() + head;
            let copy_len = packet.data.len().min(self.packet_buf_size());
            unsafe {
                if copy_len > 0 {
                    ptr::copy_nonoverlapping(
                        packet.data.as_ptr(),
                        self.packet_buf(buf_idx),
                        copy_len,
                    );
                }
                ptr::write_volatile(
                    self.rx_desc_slot(head),
                    NetDesc {
                        seq: 0,
                        conn_id: packet.conn_id,
                        buf_idx,
                        len: copy_len as u16,
                        flags: packet.flags,
                        _reserved: [0u8; 16],
                    },
                );
                std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                ptr::write_volatile(&mut (*ring).head, next_head);
            }
            self.pending_rx.pop_front();
            delivered = true;
        }

        delivered
    }

    fn map_io_error(err: &std::io::Error) -> GuestNetError {
        match err.kind() {
            std::io::ErrorKind::ConnectionRefused => GuestNetError::ConnectionRefused,
            std::io::ErrorKind::AddrInUse => GuestNetError::AddrInUse,
            std::io::ErrorKind::TimedOut => GuestNetError::TimedOut,
            std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::NetworkUnreachable
            | std::io::ErrorKind::HostUnreachable => GuestNetError::NetworkUnreachable,
            _ => GuestNetError::Internal,
        }
    }

    fn pop_command(&mut self) -> Option<NetCommand> {
        let ring = self.command_ring();
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        if head == tail {
            return None;
        }

        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        let cmd = unsafe { ptr::read_volatile(self.command_slot(tail)) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
        Some(cmd)
    }

    fn process_connect(&mut self, cmd: NetCommand) {
        let addr = SocketAddr::from((
            [
                ((cmd.remote_ip >> 24) & 0xFF) as u8,
                ((cmd.remote_ip >> 16) & 0xFF) as u8,
                ((cmd.remote_ip >> 8) & 0xFF) as u8,
                (cmd.remote_ip & 0xFF) as u8,
            ],
            cmd.remote_port,
        ));

        match TcpStream::connect(addr) {
            Ok(stream) => {
                let _ = stream.set_nonblocking(true);
                match self.alloc_conn_id() {
                    Ok(conn_id) => {
                        self.set_conn_entry(
                            conn_id,
                            NetConnState::Connected,
                            stream.local_addr().ok().map(|a| a.port()).unwrap_or(0),
                            cmd.remote_ip,
                            cmd.remote_port,
                        );
                        self.connections
                            .insert(conn_id, HostConnection::new(stream));
                        self.queue_completion(
                            cmd.seq,
                            NetCmdKind::Connect,
                            NetCompletionStatus::Complete,
                            conn_id,
                            GuestNetError::Success,
                        );
                    }
                    Err(error) => {
                        self.queue_completion(
                            cmd.seq,
                            NetCmdKind::Connect,
                            NetCompletionStatus::Error,
                            0,
                            error,
                        );
                    }
                }
            }
            Err(err) => {
                self.queue_completion(
                    cmd.seq,
                    NetCmdKind::Connect,
                    NetCompletionStatus::Error,
                    0,
                    Self::map_io_error(&err),
                );
            }
        }
    }

    fn bind_loopback_listener(port: u16) -> std::io::Result<TcpListener> {
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }

        let yes: libc::c_int = 1;
        let set_reuse = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_REUSEADDR,
                &yes as *const _ as *const libc::c_void,
                core::mem::size_of_val(&yes) as libc::socklen_t,
            )
        };
        if set_reuse < 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                libc::close(fd);
            }
            return Err(err);
        }

        let addr = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: port.to_be(),
            sin_addr: libc::in_addr {
                s_addr: u32::from_ne_bytes([127, 0, 0, 1]),
            },
            sin_zero: [0; 8],
        };
        let bind = unsafe {
            libc::bind(
                fd,
                &addr as *const _ as *const libc::sockaddr,
                core::mem::size_of_val(&addr) as libc::socklen_t,
            )
        };
        if bind < 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                libc::close(fd);
            }
            return Err(err);
        }

        if unsafe { libc::listen(fd, 128) } < 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                libc::close(fd);
            }
            return Err(err);
        }

        Ok(unsafe { TcpListener::from_raw_fd(fd) })
    }

    fn process_bind(&mut self, cmd: NetCommand) {
        match Self::bind_loopback_listener(cmd.local_port) {
            Ok(listener) => {
                let _ = listener.set_nonblocking(true);
                match self.alloc_conn_id() {
                    Ok(conn_id) => {
                        self.set_conn_entry(conn_id, NetConnState::Bound, cmd.local_port, 0, 0);
                        self.listeners.insert(
                            conn_id,
                            HostListener {
                                listener,
                                pending_accept_seq: None,
                                accepted: VecDeque::new(),
                            },
                        );
                        self.queue_completion(
                            cmd.seq,
                            NetCmdKind::Bind,
                            NetCompletionStatus::Complete,
                            conn_id,
                            GuestNetError::Success,
                        );
                    }
                    Err(error) => {
                        self.queue_completion(
                            cmd.seq,
                            NetCmdKind::Bind,
                            NetCompletionStatus::Error,
                            0,
                            error,
                        );
                    }
                }
            }
            Err(err) => {
                self.queue_completion(
                    cmd.seq,
                    NetCmdKind::Bind,
                    NetCompletionStatus::Error,
                    0,
                    Self::map_io_error(&err),
                );
            }
        }
    }

    fn process_listen(&mut self, cmd: NetCommand) {
        if self.listeners.contains_key(&cmd.conn_id) {
            let local_port = self
                .listeners
                .get(&cmd.conn_id)
                .and_then(|listener| listener.listener.local_addr().ok())
                .map(|addr| addr.port())
                .unwrap_or(0);
            self.set_conn_entry(cmd.conn_id, NetConnState::Listening, local_port, 0, 0);
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Listen,
                NetCompletionStatus::Complete,
                cmd.conn_id,
                GuestNetError::Success,
            );
        } else {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Listen,
                NetCompletionStatus::Error,
                0,
                GuestNetError::BadConnId,
            );
        }
    }

    fn process_accept(&mut self, cmd: NetCommand) {
        let Some(listener) = self.listeners.get_mut(&cmd.conn_id) else {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Accept,
                NetCompletionStatus::Error,
                0,
                GuestNetError::BadConnId,
            );
            return;
        };

        if let Some(conn_id) = listener.accepted.pop_front() {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Accept,
                NetCompletionStatus::Complete,
                conn_id,
                GuestNetError::Success,
            );
        } else if listener.pending_accept_seq.is_none() {
            listener.pending_accept_seq = Some(cmd.seq);
        } else {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Accept,
                NetCompletionStatus::Error,
                0,
                GuestNetError::InvalidArg,
            );
        }
    }

    fn process_close(&mut self, cmd: NetCommand) {
        if let Some(listener) = self.listeners.remove(&cmd.conn_id) {
            if let Some(seq) = listener.pending_accept_seq {
                self.queue_completion(
                    seq,
                    NetCmdKind::Accept,
                    NetCompletionStatus::Error,
                    0,
                    GuestNetError::BadConnId,
                );
            }
            for conn_id in listener.accepted {
                self.connections.remove(&conn_id);
                self.clear_conn_entry(conn_id);
                self.free_conn_id(conn_id);
            }
            self.clear_conn_entry(cmd.conn_id);
            self.free_conn_id(cmd.conn_id);
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Close,
                NetCompletionStatus::Complete,
                cmd.conn_id,
                GuestNetError::Success,
            );
            return;
        }

        if let Some(connection) = self.connections.remove(&cmd.conn_id) {
            let _ = connection.stream.shutdown(net::Shutdown::Both);
            self.clear_conn_entry(cmd.conn_id);
            self.free_conn_id(cmd.conn_id);
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Close,
                NetCompletionStatus::Complete,
                cmd.conn_id,
                GuestNetError::Success,
            );
            return;
        }

        self.queue_completion(
            cmd.seq,
            NetCmdKind::Close,
            NetCompletionStatus::Error,
            0,
            GuestNetError::BadConnId,
        );
    }

    fn process_shutdown(&mut self, cmd: NetCommand) {
        let Some(connection) = self.connections.get(&cmd.conn_id) else {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Shutdown,
                NetCompletionStatus::Error,
                0,
                GuestNetError::BadConnId,
            );
            return;
        };

        let how = match cmd.shutdown_how {
            0 => net::Shutdown::Read,
            1 => net::Shutdown::Write,
            _ => net::Shutdown::Both,
        };
        if connection.stream.shutdown(how).is_ok() {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Shutdown,
                NetCompletionStatus::Complete,
                cmd.conn_id,
                GuestNetError::Success,
            );
        } else {
            self.queue_completion(
                cmd.seq,
                NetCmdKind::Shutdown,
                NetCompletionStatus::Error,
                0,
                GuestNetError::Internal,
            );
        }
    }

    pub fn process_command_ring(&mut self) {
        if self.mode != VmNetMode::HostSocket {
            return;
        }
        while let Some(cmd) = self.pop_command() {
            match cmd.kind() {
                NetCmdKind::Connect => self.process_connect(cmd),
                NetCmdKind::Bind => self.process_bind(cmd),
                NetCmdKind::Listen => self.process_listen(cmd),
                NetCmdKind::Accept => self.process_accept(cmd),
                NetCmdKind::Close => self.process_close(cmd),
                NetCmdKind::Shutdown => self.process_shutdown(cmd),
                NetCmdKind::None => {}
            }
        }
        self.flush_pending_completions();
    }

    pub fn drain_tx(&mut self) {
        if !self.enabled {
            return;
        }
        if self.mode != VmNetMode::HostSocket {
            return;
        }

        let ring = self.tx_ring();
        loop {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            if head == tail {
                break;
            }

            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let desc = unsafe { ptr::read_volatile(self.tx_desc_slot(tail)) };
            let len = (desc.len as usize).min(self.packet_buf_size());

            if desc.flags & PKT_FLAG_FIN != 0 {
                // If the peer still has data queued in pending_write, we
                // must not close the socket yet — that would discard the
                // unwritten reply bytes. Mark the connection for closure
                // and let `flush_pending_write` perform the shutdown
                // once EPOLLOUT drains the buffer.
                let has_pending = self
                    .connections
                    .get(&desc.conn_id)
                    .map(|c| !c.pending_write.is_empty())
                    .unwrap_or(false);
                if has_pending {
                    if let Some(connection) = self.connections.get_mut(&desc.conn_id) {
                        connection.close_after_flush = true;
                    }
                } else if let Some(connection) = self.connections.remove(&desc.conn_id) {
                    let _ = connection.stream.shutdown(net::Shutdown::Both);
                    self.clear_conn_entry(desc.conn_id);
                    self.free_conn_id(desc.conn_id);
                }
            } else {
                let payload_ptr = self.packet_buf(desc.buf_idx);
                let payload = unsafe { core::slice::from_raw_parts(payload_ptr, len) };
                // Copy into a Vec so we don't hold an aliasing pointer
                // into guest memory across the write_or_buffer call.
                let payload_vec = payload.to_vec();
                if self.connections.contains_key(&desc.conn_id) {
                    self.write_or_buffer(desc.conn_id, &payload_vec);
                }
            }

            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            let next_tail = (tail + 1) & (size - 1);
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, next_tail);
            }
        }
    }

    /// Try to write `payload` on `conn_id`'s socket. Any bytes that
    /// would block are appended to the connection's `pending_write`
    /// buffer so the reactor's `EPOLLOUT` handler can flush them later.
    ///
    /// On a hard I/O error (anything other than `WouldBlock`), the
    /// connection is removed and its slot released — same behavior as
    /// before the deferred-write fix for non-transient errors.
    fn write_or_buffer(&mut self, conn_id: u32, payload: &[u8]) {
        let Some(connection) = self.connections.get_mut(&conn_id) else {
            return;
        };

        // If a previous write already stashed bytes, append and let the
        // EPOLLOUT path drain them in order. Don't try to push through
        // synchronously — writing new bytes before old ones would
        // reorder the byte stream.
        if !connection.pending_write.is_empty() {
            connection.pending_write.extend(payload.iter().copied());
            return;
        }

        let mut written = 0usize;
        let mut hard_error = false;
        while written < payload.len() {
            match connection.stream.write(&payload[written..]) {
                Ok(0) => {
                    // Peer closed the write end; treat as hard error.
                    hard_error = true;
                    break;
                }
                Ok(n) => written += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    hard_error = true;
                    break;
                }
            }
        }

        if hard_error {
            self.connections.remove(&conn_id);
            self.clear_conn_entry(conn_id);
            self.free_conn_id(conn_id);
            return;
        }

        if written < payload.len() {
            connection
                .pending_write
                .extend(payload[written..].iter().copied());
            // Ask the reactor to notify us on EPOLLOUT so we can
            // flush the remainder.
            self.notify_reactor();
        }
    }

    /// Flush as much of `pending_write` as the kernel will accept.
    /// Returns whether the buffer was fully drained (i.e. EPOLLOUT
    /// interest should be removed). If the connection was marked
    /// `close_after_flush` and the buffer drained, the connection is
    /// shut down and removed.
    fn flush_pending_write(&mut self, conn_id: u32) -> bool {
        let Some(connection) = self.connections.get_mut(&conn_id) else {
            return true;
        };

        let mut hard_error = false;
        let mut would_block = false;
        while !connection.pending_write.is_empty() {
            // Write the largest contiguous run we can in one syscall.
            // `as_slices()` returns (front, back); writing `front`
            // makes progress and eventually flips the back into the
            // new front on wraparound.
            let (front, _back) = connection.pending_write.as_slices();
            debug_assert!(!front.is_empty());
            let write_result = connection.stream.write(front);
            match write_result {
                Ok(0) => {
                    hard_error = true;
                    break;
                }
                Ok(n) => {
                    // O(n) single memmove via `drain`, vs O(n) *per* pop
                    // in the old `pop_front` loop. The `.min(len())` is
                    // defensive — `n` is bounded by `front.len()` which
                    // is bounded by `pending_write.len()`, but the clamp
                    // prevents a panic if that invariant ever slips.
                    let take = n.min(connection.pending_write.len());
                    connection.pending_write.drain(..take);
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    would_block = true;
                    break;
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    hard_error = true;
                    break;
                }
            }
        }

        if would_block {
            return false;
        }

        if hard_error {
            // Telegraph RST to the guest so its FluxOS socket can
            // transition cleanly out of any in-flight send state. The
            // guest won't otherwise learn that a buffered write (and
            // possibly a deferred FIN) died on the host side. Mirrors
            // the RST path in `handle_connection_ready` for read errors.
            self.queue_rx_packet(conn_id, PKT_FLAG_RST, &[]);
            self.flush_pending_rx();
            self.connections.remove(&conn_id);
            self.clear_conn_entry(conn_id);
            self.free_conn_id(conn_id);
            return true;
        }

        // Buffer is empty; if the connection was waiting for this
        // before closing, perform the shutdown now.
        let close_now = connection.pending_write.is_empty() && connection.close_after_flush;
        if close_now {
            let connection = self.connections.remove(&conn_id).unwrap();
            let _ = connection.stream.shutdown(net::Shutdown::Both);
            self.clear_conn_entry(conn_id);
            self.free_conn_id(conn_id);
        }
        true
    }

    pub fn flush_reactor_housekeeping(&mut self) {
        let _ = self.flush_pending_rx();
        self.flush_pending_completions();
    }

    pub fn registered_fds(&self) -> Vec<NetPollRegistration> {
        let mut regs = Vec::with_capacity(self.listeners.len() + self.connections.len());
        for listener in self.listeners.values() {
            regs.push(NetPollRegistration {
                fd: listener.listener.as_raw_fd(),
                events: POLL_READ_EVENTS,
            });
        }
        for connection in self.connections.values() {
            // Modulate epoll interest: connections with buffered outbound
            // bytes need EPOLLOUT so the reactor wakes us when the kernel
            // has send-buffer headroom; the mask drops back to
            // read-only once the buffer drains (see `flush_pending_write`).
            let events = match (connection.read_closed, connection.pending_write.is_empty()) {
                (true, true) => continue,
                (true, false) => POLL_WRITE_EVENTS,
                (false, true) => POLL_READ_EVENTS,
                (false, false) => POLL_READ_WRITE_EVENTS,
            };
            regs.push(NetPollRegistration {
                fd: connection.stream.as_raw_fd(),
                events,
            });
        }
        regs
    }

    fn listener_id_by_fd(&self, fd: RawFd) -> Option<u32> {
        self.listeners.iter().find_map(|(conn_id, listener)| {
            (listener.listener.as_raw_fd() == fd).then_some(*conn_id)
        })
    }

    fn connection_id_by_fd(&self, fd: RawFd) -> Option<u32> {
        self.connections.iter().find_map(|(conn_id, connection)| {
            (connection.stream.as_raw_fd() == fd).then_some(*conn_id)
        })
    }

    fn handle_listener_ready(&mut self, listener_id: u32) -> bool {
        let mut delivered = false;
        loop {
            let accepted = {
                let Some(listener) = self.listeners.get(&listener_id) else {
                    return delivered;
                };
                match listener.listener.accept() {
                    Ok((stream, peer)) => Some((stream, peer)),
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => None,
                    Err(e) => {
                        debug!(listener_id, error = %e, "listener accept failed");
                        None
                    }
                }
            };

            let Some((stream, peer)) = accepted else {
                break;
            };

            let _ = stream.set_nonblocking(true);
            let conn_id = match self.alloc_conn_id() {
                Ok(id) => id,
                Err(_) => break,
            };
            let peer_ip = match peer.ip() {
                std::net::IpAddr::V4(v4) => u32::from_be_bytes(v4.octets()),
                _ => 0,
            };
            self.set_conn_entry(
                conn_id,
                NetConnState::Connected,
                stream
                    .local_addr()
                    .ok()
                    .map(|addr| addr.port())
                    .unwrap_or(0),
                peer_ip,
                peer.port(),
            );
            self.connections
                .insert(conn_id, HostConnection::new(stream));

            if let Some(listener) = self.listeners.get_mut(&listener_id) {
                if let Some(seq) = listener.pending_accept_seq.take() {
                    self.queue_completion(
                        seq,
                        NetCmdKind::Accept,
                        NetCompletionStatus::Complete,
                        conn_id,
                        GuestNetError::Success,
                    );
                    delivered = true;
                } else {
                    listener.accepted.push_back(conn_id);
                    delivered = true;
                }
            }
        }
        self.flush_pending_completions();
        delivered
    }

    fn handle_connection_ready(&mut self, conn_id: u32) -> bool {
        let mut delivered = false;
        let mut should_remove = false;

        loop {
            self.flush_pending_rx();
            let mut buf = vec![0u8; self.packet_buf_size()];
            let read_result = {
                let Some(connection) = self.connections.get_mut(&conn_id) else {
                    return delivered;
                };
                if connection.read_closed {
                    return delivered;
                }
                connection.stream.read(&mut buf)
            };

            match read_result {
                Ok(0) => {
                    self.queue_rx_packet(conn_id, PKT_FLAG_FIN, &[]);
                    delivered |= self.flush_pending_rx();
                    if let Some(connection) = self.connections.get_mut(&conn_id) {
                        connection.read_closed = true;
                    }
                    break;
                }
                Ok(n) => {
                    self.queue_rx_packet(conn_id, 0, &buf[..n]);
                    delivered |= self.flush_pending_rx();
                    if n < buf.len() {
                        break;
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => {
                    self.queue_rx_packet(conn_id, PKT_FLAG_RST, &[]);
                    delivered |= self.flush_pending_rx();
                    should_remove = true;
                    break;
                }
            }
        }

        if should_remove {
            self.connections.remove(&conn_id);
            self.clear_conn_entry(conn_id);
            self.free_conn_id(conn_id);
        }

        delivered
    }

    pub fn handle_ready_fd(&mut self, fd: RawFd, events: u32) -> bool {
        if let Some(listener_id) = self.listener_id_by_fd(fd) {
            return self.handle_listener_ready(listener_id);
        }
        if let Some(conn_id) = self.connection_id_by_fd(fd) {
            // EPOLLOUT means the kernel send buffer has headroom —
            // flush any deferred-write bytes first. The flush may
            // remove the connection (hard error or close-after-flush
            // completion), so guard subsequent RX handling.
            if events & libc::EPOLLOUT as u32 != 0 {
                self.flush_pending_write(conn_id);
                if !self.connections.contains_key(&conn_id) {
                    return false;
                }
            }
            // Gate the speculative RX read on real read-readiness
            // signals. On an EPOLLOUT-only event (flush-only wake),
            // reading the socket can race with a not-yet-arrived FIN
            // and see `Ok(0)` that gets misinterpreted as peer close,
            // tearing down a connection that is otherwise healthy.
            // EPOLLHUP / EPOLLERR / EPOLLRDHUP still trigger the read
            // path because they surface as read errors or EOF that
            // correctly drive teardown via `handle_connection_ready`.
            const READ_READY_MASK: u32 =
                (libc::EPOLLIN | libc::EPOLLHUP | libc::EPOLLERR | libc::EPOLLRDHUP) as u32;
            if events & READ_READY_MASK != 0 {
                return self.handle_connection_ready(conn_id);
            }
            return false;
        }
        false
    }

    #[inline]
    pub fn handles_port(port: u16) -> bool {
        port == NET_DOORBELL_PORT || port == NET_CTRL_PORT
    }

    pub fn handle_io_out(&mut self, port: u16, _data: &[u8]) -> bool {
        if !self.enabled {
            return false;
        }

        match port {
            NET_DOORBELL_PORT => {
                if self.mode == VmNetMode::HostSocket {
                    self.drain_tx();
                } else if self.mode == VmNetMode::Packet {
                    self.increment_status_counter(|status| {
                        status.tx_doorbells = status.tx_doorbells.saturating_add(1);
                    });
                }
                self.notify_reactor();
                true
            }
            NET_CTRL_PORT => {
                if self.mode == VmNetMode::HostSocket {
                    self.process_command_ring();
                }
                self.notify_reactor();
                true
            }
            _ => false,
        }
    }

    pub fn active_connections(&self) -> usize {
        self.connections.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::{
        NET_CTRL_RING_LEN, NET_DESC_RING_LEN, NET_PACKET_BUF_SIZE, NET_PACKET_LANE_RING_LEN,
        NET_REGION_BASE, NET_REGION_MIN_SIZE, NET_TX_PACKET_SLOTS, NetQueueHeader,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new() -> Self {
            let mem_size = (NET_REGION_BASE + NET_REGION_MIN_SIZE) as usize;
            let layout = std::alloc::Layout::from_size_align(mem_size, 64).unwrap();
            let ptr = unsafe {
                let p = std::alloc::alloc_zeroed(layout);
                assert!(!p.is_null());
                p
            };
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }

        fn len(&self) -> usize {
            self.layout.size()
        }
    }

    impl Drop for AlignedMem {
        fn drop(&mut self) {
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }

    fn init_region(ptr: *mut u8) {
        unsafe {
            let base = ptr.add(NET_REGION_BASE as usize);
            ptr::write(base as *mut NetRegionHeader, NetRegionHeader::new());
            ptr::write(
                base.add(NET_COMMAND_RING_OFFSET as usize) as *mut NetQueueHeader,
                NetQueueHeader::new(NET_CTRL_RING_LEN),
            );
            ptr::write(
                base.add(NET_COMPLETION_RING_OFFSET as usize) as *mut NetQueueHeader,
                NetQueueHeader::new(NET_CTRL_RING_LEN),
            );
            ptr::write(
                base.add(NET_WAKE_INTEREST_OFFSET as usize) as *mut NetWakeInterest,
                NetWakeInterest::new(),
            );
            ptr::write(
                base.add(NET_TX_QUEUE_OFFSET as usize) as *mut NetQueueHeader,
                NetQueueHeader::new(NET_DESC_RING_LEN),
            );
            ptr::write(
                base.add(NET_RX_QUEUE_OFFSET as usize) as *mut NetQueueHeader,
                NetQueueHeader::new(NET_DESC_RING_LEN),
            );
        }
    }

    fn packet_net_config() -> VmNetConfig {
        VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2])
    }

    fn jumbo_packet_net_config() -> VmNetConfig {
        let mut config = packet_net_config();
        config.mtu = 9000;
        config.jumbo_frame = crate::vm::VmNetJumboFrame::Enabled;
        config
    }

    fn host_socket_net_config() -> VmNetConfig {
        VmNetConfig::host_socket()
    }

    fn packet_lane(backend: &NetBackend, lane: usize) -> NetPacketLane {
        backend
            .packet_lane_meta(lane)
            .expect("packet lane metadata")
    }

    fn packet_lane_tx_ring(backend: &NetBackend, lane: usize) -> *mut NetQueueHeader {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_tx_ring(meta)
    }

    fn packet_lane_rx_ring(backend: &NetBackend, lane: usize) -> *mut NetQueueHeader {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_rx_ring(meta)
    }

    #[test]
    fn test_backend_creation() {
        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let backend = NetBackend::new(mem.as_mut_ptr(), mem.len() as u64);
        assert_eq!(backend.active_connections(), 0);
        assert_eq!(backend.net_mode(), VmNetMode::Disabled);
    }

    #[test]
    fn test_packet_backend_initializes_device_config() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());

        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        let config = unsafe { ptr::read_volatile(backend.device_config_ptr()) };
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(backend.net_mode(), VmNetMode::Packet);
        assert_eq!(header.mode(), NetMode::Packet);
        assert_eq!(header.packet_lane_count, 1);
        assert_eq!(header.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
        assert_eq!(config.mode(), NetMode::Packet);
        assert_eq!(config.ipv4, 0x0a00_0002);
        assert_eq!(config.mac, [2, 0, 0, 0, 0, 2]);
        assert_eq!(status.state(), NetDeviceState::LinkUp);
        assert_eq!(status.link_up, 1);
        assert_eq!(
            backend.wake_interest_snapshot(),
            Some(NetWakeInterest::new())
        );
        assert_eq!(
            backend.device_profile_snapshot(),
            Some(NetDeviceProfile::new())
        );
        let lane0 = packet_lane(&backend, 0);
        assert_eq!(lane0.lane_id, 0);
        assert_eq!(lane0.ring_len, NET_PACKET_LANE_RING_LEN);
        assert_eq!(
            unsafe { (*packet_lane_tx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
        assert_eq!(
            unsafe { (*packet_lane_rx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
    }

    #[test]
    fn test_packet_backend_initializes_vcpu_derived_lanes() {
        let mut mem = AlignedMem::new();
        let backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            4,
        );

        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        assert_eq!(backend.packet_lane_count(), 4);
        assert_eq!(header.packet_lane_count, 4);
        for lane in 0..4 {
            let meta = packet_lane(&backend, lane);
            assert_eq!(meta.lane_id as usize, lane);
            assert_eq!(
                meta.tx_packet_base_idx,
                lane as u32 * NET_PACKET_LANE_RING_LEN
            );
            assert_eq!(
                meta.rx_packet_base_idx,
                hyperflux_common::packet_rx_packet_base_idx_for_count(4)
                    + lane as u32 * NET_PACKET_LANE_RING_LEN
            );
            assert_eq!(
                unsafe { (*packet_lane_tx_ring(&backend, lane)).size },
                NET_PACKET_LANE_RING_LEN
            );
            assert_eq!(
                unsafe { (*packet_lane_rx_ring(&backend, lane)).size },
                NET_PACKET_LANE_RING_LEN
            );
        }
    }

    #[test]
    fn test_packet_backend_reads_guest_wake_interest() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());

        unsafe {
            ptr::write_volatile(
                backend.wake_interest_ptr(),
                NetWakeInterest {
                    generation: 2,
                    rx_waiters: 1,
                    tx_waiters: 3,
                    arm_count: 4,
                    ..NetWakeInterest::new()
                },
            );
        }

        let snapshot = backend
            .wake_interest_snapshot()
            .expect("wake interest snapshot");
        assert!(snapshot.has_rx_interest());
        assert!(snapshot.has_tx_interest());
        assert_eq!(snapshot.rx_waiters, 1);
        assert_eq!(snapshot.tx_waiters, 3);
        assert_eq!(snapshot.arm_count, 4);
    }

    #[test]
    fn test_packet_backend_drains_guest_tx_frames() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 1, 2, 3, 4];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    flags: 0x40,
                    queue_id: 3,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, payload);
        assert_eq!(frames[0].flags, 0x40);
        assert_eq!(frames[0].queue_id, 3);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(status.tx_packets, 1);
        assert_eq!(status.tx_bytes, payload.len() as u64);
        assert_eq!(status.tx_ring_high_water, 1);
    }

    #[test]
    fn test_packet_backend_borrowed_tx_drain_advances_tail_after_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0x10, 0x20, 0x30, 0x40];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let stats = backend.drain_packet_tx_borrowed(8, |frames| {
            assert_eq!(unsafe { (*tx_ring).tail }, 0);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
        });

        assert_eq!(stats.frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_reports_tx_occupancy_snapshot() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(0));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, 3);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(3));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, 1);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(2));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, 1);
            ptr::write_volatile(&mut (*tx_ring).tail, 3);
        }
        assert_eq!(
            backend.packet_tx_occupancy_snapshot(),
            Some(NET_PACKET_LANE_RING_LEN - 2)
        );

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).size, 3);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), None);
    }

    #[test]
    fn test_packet_queue_pressure_tracks_rx_busy_since_until_guest_drains() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 0, 0, 0, 0, 2, 0x08, 0x06,
        ];
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        let empty = backend.packet_queue_pressure_snapshot(10).unwrap();
        assert_eq!(empty.rx_occupancy, 0);
        assert_eq!(empty.rx_oldest_busy_since_tsc, None);

        assert!(backend.push_packet_rx(&payload));
        let busy = backend.packet_queue_pressure_snapshot(100).unwrap();
        assert_eq!(busy.rx_occupancy, 1);
        assert_eq!(busy.rx_busy_lanes, 1);
        assert_eq!(busy.rx_busy_lane_mask, 1);
        assert_eq!(busy.rx_oldest_busy_since_tsc, Some(100));

        let still_busy = backend.packet_queue_pressure_snapshot(150).unwrap();
        assert_eq!(still_busy.rx_oldest_busy_since_tsc, Some(100));

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }
        let drained = backend.packet_queue_pressure_snapshot(200).unwrap();
        assert_eq!(drained.rx_occupancy, 0);
        assert_eq!(drained.rx_oldest_busy_since_tsc, None);

        assert!(backend.push_packet_rx(&payload));
        let busy_again = backend.packet_queue_pressure_snapshot(300).unwrap();
        assert_eq!(busy_again.rx_oldest_busy_since_tsc, Some(300));
    }

    #[test]
    fn test_packet_queue_pressure_reports_tx_backpressure() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, NET_PACKET_LANE_RING_LEN - 1);
        }
        let full = backend.packet_queue_pressure_snapshot(500).unwrap();
        assert_eq!(full.tx_occupancy, NET_PACKET_LANE_RING_LEN - 1);
        assert_eq!(full.tx_busy_lanes, 1);
        assert_eq!(full.tx_full_lanes, 1);
        assert_eq!(full.tx_busy_lane_mask, 1);
        assert_eq!(full.tx_full_lane_mask, 1);
        assert_eq!(full.tx_oldest_busy_since_tsc, Some(500));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, NET_PACKET_LANE_RING_LEN - 1);
        }
        let drained = backend.packet_queue_pressure_snapshot(600).unwrap();
        assert_eq!(drained.tx_occupancy, 0);
        assert_eq!(drained.tx_oldest_busy_since_tsc, None);
    }

    #[test]
    fn test_packet_backend_coalesce_snapshot_inspects_pending_tx_frame() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0xde, 0xad, 0xbe, 0xef];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |frame| frame == payload),
            Some((1, true))
        );
        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |_| false),
            Some((1, false))
        );

        unsafe {
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: NET_TX_PACKET_SLOTS,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
        }
        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |_| true),
            Some((1, false))
        );
    }

    #[test]
    fn test_packet_backend_drops_invalid_guest_tx_descriptor() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: NET_TX_PACKET_SLOTS,
                    len: 64,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert!(frames.is_empty());
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(status.tx_packets, 0);
        assert_eq!(status.tx_drops, 1);
        assert_eq!(status.tx_invalid_desc, 1);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_packet_backend_pushes_host_rx_frames() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 0, 0, 0, 0, 2, 0x08, 0x06,
        ];

        assert!(backend.push_packet_rx(&payload));

        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        let data = unsafe {
            std::slice::from_raw_parts(backend.packet_buf(desc.buf_idx), desc.len as usize)
        };
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(unsafe { (*rx_ring).head }, 1);
        assert_eq!(desc.buf_idx, lane.rx_packet_base_idx);
        assert_eq!(data, payload);
        assert_eq!(status.rx_packets, 1);
        assert_eq!(status.rx_bytes, payload.len() as u64);
        assert_eq!(status.rx_ring_high_water, 1);
    }

    #[test]
    fn test_packet_backend_pushes_rx_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        let stats = backend.push_packet_rx_batch([first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 2);
        assert_eq!(stats.delivered_bytes, (first.len() + second.len()) as u64);
        assert_eq!(unsafe { (*rx_ring).head }, 2);
        assert_eq!(status.rx_packets, 2);
        assert_eq!(status.rx_bytes, (first.len() + second.len()) as u64);
        assert_eq!(status.rx_ring_high_water, 2);
    }

    #[test]
    fn test_packet_backend_accepts_jumbo_packet_slots() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config(
            mem.as_mut_ptr(),
            mem.len() as u64,
            jumbo_packet_net_config(),
        );
        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        let expected_buf_size = hyperflux_common::packet_buf_size_for_mtu(9000);
        assert_eq!(backend.packet_buf_size(), expected_buf_size as usize);
        assert_eq!(header.packet_buf_size, expected_buf_size);
        assert!(header.packet_buf_size as usize > NET_PACKET_BUF_SIZE);

        let payload = vec![0x5au8; NET_PACKET_BUF_SIZE + 512];
        assert!(backend.push_packet_rx(&payload));
        let lane = packet_lane(&backend, 0);
        let rx_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(rx_desc.len as usize, payload.len());
        let rx_data = unsafe {
            std::slice::from_raw_parts(backend.packet_buf(rx_desc.buf_idx), rx_desc.len as usize)
        };
        assert_eq!(rx_data, payload.as_slice());

        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let tx_payload = vec![0xa5u8; NET_PACKET_BUF_SIZE + 256];
        unsafe {
            ptr::copy_nonoverlapping(
                tx_payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                tx_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: tx_payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, tx_payload);
    }

    #[test]
    fn test_packet_backend_counts_unexpected_packet_doorbells() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());

        assert!(backend.handle_io_out(NET_DOORBELL_PORT, &[0, 0]));
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(status.tx_doorbells, 1);
        assert_eq!(status.tx_doorbells_suppressed, 0);
    }

    #[test]
    fn test_packet_backend_drops_rx_when_ring_full() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, 0);
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        assert!(!backend.push_packet_rx(&[1, 2, 3, 4]));
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
        assert_eq!(status.rx_drops, 1);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_drops_oversized_host_rx_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = vec![0u8; NET_PACKET_BUF_SIZE + 1];

        assert!(!backend.push_packet_rx(&payload));
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
        assert_eq!(unsafe { (*packet_lane_rx_ring(&backend, 0)).head }, 0);
        assert_eq!(status.rx_drops, 1);
        assert_eq!(status.rx_truncated, 1);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_handles_port() {
        assert!(NetBackend::handles_port(NET_DOORBELL_PORT));
        assert!(NetBackend::handles_port(NET_CTRL_PORT));
        assert!(!NetBackend::handles_port(0x3f8));
    }

    #[test]
    fn test_bind_and_listen_via_command_ring() {
        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());

        let cmd_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_COMMAND_RING_OFFSET) as usize)
                as *mut NetQueueHeader)
        };
        let cmd_slot = unsafe {
            &mut *(ptr.add(
                (NET_REGION_BASE + NET_COMMAND_RING_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *mut NetCommand)
        };
        *cmd_slot = NetCommand::new(NetCmdKind::Bind, 1);
        cmd_slot.local_port = 32099;
        cmd_ring.head = 1;
        backend.process_command_ring();

        let completion_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_COMPLETION_RING_OFFSET) as usize)
                as *const NetQueueHeader)
        };
        assert_eq!(completion_ring.head, 1);
        let completion = unsafe {
            &*(ptr.add(
                (NET_REGION_BASE + NET_COMPLETION_RING_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *const NetCompletion)
        };
        assert_eq!(completion.seq, 1);
        assert_eq!(completion.status(), NetCompletionStatus::Complete);
        let listener_id = completion.conn_id;

        *cmd_slot = NetCommand::new(NetCmdKind::Listen, 2);
        cmd_slot.conn_id = listener_id;
        cmd_ring.head = 2;
        backend.process_command_ring();
        assert_eq!(backend.listeners.len(), 1);
    }

    #[test]
    fn test_tx_drain_sends_payload() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        backend.flush_pending_completions();

        let accepted = listener.accept().unwrap().0;
        let conn_id = backend.connections.keys().copied().next().unwrap();
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize) as *mut NetQueueHeader)
        };
        let slot = unsafe {
            &mut *(ptr.add(
                (NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *mut NetDesc)
        };
        let payload = b"reactor tx";
        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                ptr.add((NET_REGION_BASE + hyperflux_common::NET_PACKET_ARENA_OFFSET) as usize),
                payload.len(),
            );
        }
        *slot = NetDesc {
            seq: 0,
            conn_id,
            buf_idx: 0,
            len: payload.len() as u16,
            flags: 0,
            _reserved: [0u8; 16],
        };
        tx_ring.head = 1;
        backend.drain_tx();

        let mut accepted = accepted;
        let mut buf = [0u8; 32];
        let n = accepted.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], payload);
    }

    #[test]
    fn test_rx_ready_posts_descriptor() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        let (mut host_stream, _) = listener.accept().unwrap();
        let conn_id = backend.connections.keys().copied().next().unwrap();
        host_stream.write_all(b"hello").unwrap();
        host_stream.flush().unwrap();

        let delivered = backend.handle_connection_ready(conn_id);
        assert!(delivered);
        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_QUEUE_OFFSET) as usize) as *const NetQueueHeader)
        };
        assert_eq!(rx_ring.head, 1);
        let desc = unsafe {
            &*(ptr.add(
                (NET_REGION_BASE + NET_RX_QUEUE_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *const NetDesc)
        };
        assert_eq!(desc.conn_id, conn_id);
        let buf_ptr = unsafe {
            ptr.add(
                (NET_REGION_BASE + hyperflux_common::NET_PACKET_ARENA_OFFSET) as usize
                    + (hyperflux_common::packet_rx_packet_base_idx_for_count(1) as usize
                        * NET_PACKET_BUF_SIZE),
            )
        };
        let data = unsafe { std::slice::from_raw_parts(buf_ptr, 5) };
        assert_eq!(data, b"hello");
    }

    #[test]
    fn test_peer_half_close_keeps_connection_for_guest_reply() {
        use std::net::Shutdown;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        let (mut host_stream, _) = listener.accept().unwrap();
        let conn_id = backend.connections.keys().copied().next().unwrap();

        host_stream.write_all(b"request").unwrap();
        host_stream.shutdown(Shutdown::Write).unwrap();

        assert!(backend.handle_connection_ready(conn_id));
        assert!(backend.handle_connection_ready(conn_id));
        let connection = backend.connections.get(&conn_id).unwrap();
        assert!(
            connection.read_closed,
            "peer write-half close should not remove the connection"
        );

        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize) as *mut NetQueueHeader)
        };
        let slot = unsafe {
            &mut *(ptr.add(
                (NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *mut NetDesc)
        };
        let reply = b"reply";
        unsafe {
            ptr::copy_nonoverlapping(
                reply.as_ptr(),
                ptr.add((NET_REGION_BASE + hyperflux_common::NET_PACKET_ARENA_OFFSET) as usize),
                reply.len(),
            );
        }
        *slot = NetDesc {
            seq: 0,
            conn_id,
            buf_idx: 0,
            len: reply.len() as u16,
            flags: 0,
            _reserved: [0u8; 16],
        };
        tx_ring.head = 1;
        backend.drain_tx();

        let mut buf = [0u8; 5];
        host_stream.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, reply);
    }

    #[test]
    fn test_connection_ids_are_not_reused_after_close() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());

        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        let (_first_peer, _) = listener.accept().unwrap();
        let first_id = backend.connections.keys().copied().next().unwrap();

        backend.process_close(NetCommand {
            seq: 2,
            kind: NetCmdKind::Close as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: first_id,
            remote_ip: 0,
            remote_port: 0,
            local_port: 0,
            _reserved: [0u8; 12],
        });

        backend.process_connect(NetCommand {
            seq: 3,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        let (_second_peer, _) = listener.accept().unwrap();
        let second_id = backend.connections.keys().copied().next().unwrap();

        assert!(
            second_id > first_id,
            "conn_id should advance rather than reuse a stale id"
        );
    }

    /// Shrink a stream's SO_SNDBUF to the smallest value the kernel
    /// will honor (typically 4096 on Linux after the kernel doubles
    /// the supplied value). Returns the effective size.
    fn set_small_sndbuf(stream: &TcpStream) -> usize {
        let fd = stream.as_raw_fd();
        let want: libc::c_int = 1024;
        unsafe {
            let ret = libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &want as *const _ as *const libc::c_void,
                core::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            assert_eq!(ret, 0, "setsockopt SO_SNDBUF failed");
        }
        let mut got: libc::c_int = 0;
        let mut optlen = core::mem::size_of::<libc::c_int>() as libc::socklen_t;
        unsafe {
            let ret = libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &mut got as *mut _ as *mut libc::c_void,
                &mut optlen,
            );
            assert_eq!(ret, 0, "getsockopt SO_SNDBUF failed");
        }
        got as usize
    }

    /// Regression test for the drain_tx WouldBlock bug.
    ///
    /// Before the fix, `drain_tx` called `stream.write_all(payload)` on a
    /// non-blocking socket and removed the connection on ANY error,
    /// including `WouldBlock` — silently discarding reply bytes and
    /// causing peers to observe `UnexpectedEof` on subsequent reads.
    ///
    /// This test:
    ///   1. Puts a real non-blocking TCP pair into `NetBackend`.
    ///   2. Shrinks the write side's SO_SNDBUF so a single 2KB payload
    ///      fills the kernel buffer and a second write hits WouldBlock.
    ///   3. Asserts the connection survives (is NOT removed) and the
    ///      bytes live on in `pending_write`.
    ///   4. Asserts the registered epoll mask now includes EPOLLOUT so
    ///      the reactor will be notified when there's send-buffer
    ///      headroom again.
    ///   5. Drains the peer, invokes `handle_ready_fd` with EPOLLOUT,
    ///      and asserts the buffer flushes and EPOLLOUT is dropped.
    ///   6. Verifies that every byte that was enqueued arrives intact,
    ///      in order, on the peer.
    #[test]
    fn test_drain_tx_wouldblock_defers_close_and_buffers() {
        use std::io::Read as _;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        backend.flush_pending_completions();
        let (mut peer, _) = listener.accept().unwrap();

        let conn_id = backend.connections.keys().copied().next().unwrap();
        // Small sndbuf on our side — the kernel refuses to accept more
        // than this into its TCP send buffer at once, so a large payload
        // will WouldBlock before the peer has had time to drain.
        let sndbuf = set_small_sndbuf(&backend.connections.get(&conn_id).unwrap().stream);
        assert!(sndbuf >= 1024, "kernel gave us sndbuf={}", sndbuf);

        // Build a payload much larger than sndbuf; with SO_SNDBUF clamped
        // to a few KB, pushing 1MB synchronously will reliably WouldBlock
        // before the peer has pulled any bytes off the wire.
        let big_payload: Vec<u8> = (0..(1024 * 1024)).map(|i| (i & 0xFF) as u8).collect();

        // Drive write_or_buffer directly; this is the same path
        // drain_tx takes for a non-FIN TX descriptor.
        backend.write_or_buffer(conn_id, &big_payload);

        // The connection MUST still be present — this is the core
        // assertion: WouldBlock must not cause removal.
        assert!(
            backend.connections.contains_key(&conn_id),
            "connection removed on WouldBlock — bug regressed!"
        );
        let pending_len = backend
            .connections
            .get(&conn_id)
            .unwrap()
            .pending_write
            .len();
        assert!(
            pending_len > 0,
            "no bytes buffered despite payload exceeding sndbuf; pending_len={}",
            pending_len
        );
        assert!(
            pending_len <= big_payload.len(),
            "pending_write larger than payload itself"
        );

        // Epoll mask must now advertise EPOLLOUT for this fd.
        let fd = backend
            .connections
            .get(&conn_id)
            .unwrap()
            .stream
            .as_raw_fd();
        let reg = backend
            .registered_fds()
            .into_iter()
            .find(|r| r.fd == fd)
            .expect("connection fd not in registered_fds");
        assert!(
            reg.events & libc::EPOLLOUT as u32 != 0,
            "EPOLLOUT not requested while buffer pending (events={:#x})",
            reg.events
        );

        // Drain the peer in a background thread so the kernel gets
        // continuous send-buffer headroom as we call flush_pending_write.
        // Use blocking reads so the reader doesn't spin.
        let payload_len = big_payload.len();
        let reader = std::thread::spawn(move || {
            let mut received = Vec::with_capacity(payload_len);
            let mut tmp = [0u8; 16 * 1024];
            peer.set_read_timeout(Some(Duration::from_millis(50))).ok();
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            while received.len() < payload_len && std::time::Instant::now() < deadline {
                match peer.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => received.extend_from_slice(&tmp[..n]),
                    Err(_) => {
                        // Timeout or transient; just retry.
                        continue;
                    }
                }
            }
            received
        });

        // Simulate repeated EPOLLOUT-only wakeups by calling the
        // private flusher directly. We specifically don't go through
        // `handle_ready_fd(..., EPOLLOUT)` because that would also
        // issue a speculative read on the socket — while the peer
        // thread is actively draining, a speculative read can race
        // against a not-yet-arrived FIN and see partial bytes. The
        // flusher is the real unit under test anyway.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while backend
            .connections
            .get(&conn_id)
            .map(|c| !c.pending_write.is_empty())
            .unwrap_or(false)
        {
            backend.flush_pending_write(conn_id);
            // Tiny yield so the reader thread makes progress — the
            // kernel has per-TCP in-flight limits that require the
            // peer to ACK before more bytes can be sent.
            std::thread::sleep(Duration::from_micros(500));
            if std::time::Instant::now() > deadline {
                panic!(
                    "pending_write did not drain within 15s; remaining={}",
                    backend
                        .connections
                        .get(&conn_id)
                        .map(|c| c.pending_write.len())
                        .unwrap_or(0)
                );
            }
        }

        let received = reader.join().expect("reader thread panicked");
        assert_eq!(
            received.len(),
            big_payload.len(),
            "peer received {} bytes but driver enqueued {}",
            received.len(),
            big_payload.len()
        );
        assert_eq!(
            &received, &big_payload,
            "byte stream corrupted after deferred flush"
        );

        // After full drain, EPOLLOUT interest should be dropped.
        let reg = backend
            .registered_fds()
            .into_iter()
            .find(|r| r.fd == fd)
            .expect("connection fd not in registered_fds after drain");
        assert_eq!(
            reg.events & libc::EPOLLOUT as u32,
            0,
            "EPOLLOUT still requested after buffer drained (events={:#x})",
            reg.events
        );
    }

    /// Companion regression test: a FIN descriptor arriving while the
    /// deferred-write buffer is still populated must not close the
    /// socket until the buffer drains. Before the fix, the FIN would
    /// shut down the socket immediately (and earlier, the WouldBlock
    /// path had already silently removed the connection anyway), so
    /// the peer saw truncated data.
    #[test]
    fn test_drain_tx_fin_deferred_until_pending_write_flushes() {
        use std::io::Read as _;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        backend.flush_pending_completions();
        let (mut peer, _) = listener.accept().unwrap();
        let conn_id = backend.connections.keys().copied().next().unwrap();
        set_small_sndbuf(&backend.connections.get(&conn_id).unwrap().stream);

        // Force a buffered write.
        let big_payload: Vec<u8> = (0..(1024 * 1024)).map(|i| ((i * 7) & 0xFF) as u8).collect();
        backend.write_or_buffer(conn_id, &big_payload);
        assert!(backend.connections.contains_key(&conn_id));
        assert!(
            !backend
                .connections
                .get(&conn_id)
                .unwrap()
                .pending_write
                .is_empty()
        );

        // Now push a FIN descriptor through drain_tx (simulating the
        // guest sending "reply then close" where the reply is the
        // buffered payload and the FIN is the close).
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize) as *mut NetQueueHeader)
        };
        let slot = unsafe {
            &mut *(ptr.add(
                (NET_REGION_BASE + NET_TX_QUEUE_OFFSET) as usize
                    + core::mem::size_of::<NetQueueHeader>(),
            ) as *mut NetDesc)
        };
        *slot = NetDesc {
            seq: 0,
            conn_id,
            buf_idx: 0,
            len: 0,
            flags: PKT_FLAG_FIN,
            _reserved: [0u8; 16],
        };
        tx_ring.head = 1;
        backend.drain_tx();

        // The connection MUST still exist — FIN was deferred.
        assert!(
            backend.connections.contains_key(&conn_id),
            "FIN closed connection while pending_write still populated — bug!"
        );
        assert!(
            backend.connections.get(&conn_id).unwrap().close_after_flush,
            "close_after_flush flag not set"
        );

        // Drain the peer in a background thread + fire EPOLLOUT until
        // the connection closes. Since close_after_flush is set, the
        // connection should be GONE once it drains.
        let payload_len = big_payload.len();
        let reader = std::thread::spawn(move || {
            let mut received = Vec::with_capacity(payload_len);
            let mut tmp = [0u8; 16 * 1024];
            peer.set_read_timeout(Some(Duration::from_millis(50))).ok();
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            while received.len() < payload_len && std::time::Instant::now() < deadline {
                match peer.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => received.extend_from_slice(&tmp[..n]),
                    Err(_) => continue,
                }
            }
            received
        });

        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while backend.connections.contains_key(&conn_id) {
            backend.flush_pending_write(conn_id);
            std::thread::sleep(Duration::from_micros(500));
            if std::time::Instant::now() > deadline {
                panic!("FIN-after-drain close did not occur within 15s");
            }
        }

        let received = reader.join().expect("reader thread panicked");
        assert_eq!(
            received, big_payload,
            "peer did not receive full payload despite deferred FIN"
        );
    }

    /// Production-chain regression test co-validating the EPOLLIN
    /// gate. The other two deferred-write tests exercise
    /// `flush_pending_write` directly, which bypasses `handle_ready_fd`.
    /// If a future refactor breaks the EPOLLOUT -> flush dispatch (or
    /// the gate that suppresses a speculative RX read on an EPOLLOUT-only
    /// wake), those tests still pass but real traffic breaks.
    ///
    /// This test:
    ///   1. Sets up the same non-blocking TCP pair with SO_SNDBUF
    ///      clamped so a 1 MB payload forces deferred-write buffering.
    ///   2. Invokes `handle_ready_fd(fd, EPOLLOUT)` — the production
    ///      call path — not `flush_pending_write` directly.
    ///   3. Asserts `pending_write` drains to empty and the full
    ///      payload lands intact on the peer.
    ///   4. Asserts the connection is still present at the end. If
    ///      the EPOLLIN gate regressed, the EPOLLOUT event would also trigger
    ///      a speculative RX read; the peer has not sent anything, so
    ///      the read would see `Ok(0)` (FIN) or `WouldBlock` — the
    ///      former would remove the connection. We also close the peer
    ///      half after the flush completes to actively test that the
    ///      gate correctly allows subsequent EPOLLIN-bearing events
    ///      through.
    #[test]
    fn test_handle_ready_fd_epollout_routes_to_flush() {
        use std::io::Read as _;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let ptr = mem.as_mut_ptr();
        let mut backend =
            NetBackend::new_with_config(ptr, mem.len() as u64, host_socket_net_config());
        backend.process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });
        backend.flush_pending_completions();
        let (mut peer, _) = listener.accept().unwrap();

        let conn_id = backend.connections.keys().copied().next().unwrap();
        let sndbuf = set_small_sndbuf(&backend.connections.get(&conn_id).unwrap().stream);
        assert!(sndbuf >= 1024, "kernel gave us sndbuf={}", sndbuf);

        let big_payload: Vec<u8> = (0..(1024 * 1024))
            .map(|i| ((i * 13) & 0xFF) as u8)
            .collect();
        backend.write_or_buffer(conn_id, &big_payload);
        assert!(
            backend.connections.contains_key(&conn_id),
            "connection removed on WouldBlock — deferred-write buffering regressed!"
        );
        let pending_before = backend
            .connections
            .get(&conn_id)
            .unwrap()
            .pending_write
            .len();
        assert!(pending_before > 0, "expected buffered bytes");

        let fd = backend
            .connections
            .get(&conn_id)
            .unwrap()
            .stream
            .as_raw_fd();

        // Drain peer in a background thread so the kernel gets
        // send-buffer headroom. Critically, the peer DOES NOT send
        // anything back — this lets us detect a regression of the EPOLLIN
        // gate: if handle_ready_fd(fd, EPOLLOUT) speculatively reads
        // the socket, and the peer hasn't written, the read returns
        // WouldBlock (harmless) OR — if the peer closes — `Ok(0)` which
        // teardowns the conn. We hold the peer open for the duration
        // so only the EPOLLOUT path should fire.
        let payload_len = big_payload.len();
        let reader = std::thread::spawn(move || {
            let mut received = Vec::with_capacity(payload_len);
            let mut tmp = [0u8; 16 * 1024];
            peer.set_read_timeout(Some(Duration::from_millis(50))).ok();
            let deadline = std::time::Instant::now() + Duration::from_secs(15);
            while received.len() < payload_len && std::time::Instant::now() < deadline {
                match peer.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => received.extend_from_slice(&tmp[..n]),
                    Err(_) => continue,
                }
            }
            // Drop peer here (end-of-scope) closes it — but only after
            // we've received the full payload, so the backend's
            // handle_ready_fd EPOLLOUT calls above have already finished.
            received
        });

        // Drive the production call path: handle_ready_fd with an
        // EPOLLOUT-only events mask. This must (a) flush the buffer
        // and (b) NOT teardown the connection via speculative RX.
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while backend
            .connections
            .get(&conn_id)
            .map(|c| !c.pending_write.is_empty())
            .unwrap_or(false)
        {
            backend.handle_ready_fd(fd, libc::EPOLLOUT as u32);
            assert!(
                backend.connections.contains_key(&conn_id),
                "handle_ready_fd(EPOLLOUT) removed the connection — \
                 EPOLLIN gate regressed: speculative RX read on EPOLLOUT-only \
                 event misinterpreted a WouldBlock/Ok(0) as peer close!"
            );
            std::thread::sleep(Duration::from_micros(500));
            if std::time::Instant::now() > deadline {
                panic!(
                    "handle_ready_fd EPOLLOUT path did not drain buffer in 15s; \
                     remaining={} — deferred-write drain or EPOLLOUT dispatch regressed?",
                    backend
                        .connections
                        .get(&conn_id)
                        .map(|c| c.pending_write.len())
                        .unwrap_or(0)
                );
            }
        }

        // Connection must still exist: EPOLLOUT alone must not tear it
        // down. This directly fails if the EPOLLIN gate is wrong.
        assert!(
            backend.connections.contains_key(&conn_id),
            "connection absent after EPOLLOUT-driven flush — EPOLLIN gate regressed"
        );

        let received = reader.join().expect("reader thread panicked");
        assert_eq!(
            received.len(),
            big_payload.len(),
            "peer received {} bytes but driver enqueued {}",
            received.len(),
            big_payload.len()
        );
        assert_eq!(
            &received, &big_payload,
            "byte stream corrupted under handle_ready_fd(EPOLLOUT) path"
        );

        // After drain, EPOLLOUT interest should be gone.
        let reg = backend
            .registered_fds()
            .into_iter()
            .find(|r| r.fd == fd)
            .expect("connection fd not in registered_fds after drain");
        assert_eq!(
            reg.events & libc::EPOLLOUT as u32,
            0,
            "EPOLLOUT still requested after buffer drained (events={:#x})",
            reg.events
        );
    }

    #[test]
    fn test_reactor_register_unregister() {
        let (handle, join) = spawn_net_reactor("test-net-reactor", None).unwrap();
        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let backend = Arc::new(Mutex::new(NetBackend::new_with_config(
            mem.as_mut_ptr(),
            mem.len() as u64,
            host_socket_net_config(),
        )));
        handle.register_vm(7, backend, None);
        handle.unregister_vm(7);
        handle.shutdown();
        join.join().unwrap();
    }

    #[test]
    fn test_listener_ready_reports_delivery_for_queued_accept() {
        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let mut backend = NetBackend::new_with_config(
            mem.as_mut_ptr(),
            mem.len() as u64,
            host_socket_net_config(),
        );

        let mut bind = NetCommand::new(NetCmdKind::Bind, 1);
        bind.local_port = 0;
        backend.process_bind(bind);
        let listener_id = *backend.listeners.keys().next().expect("listener id");
        let port = backend
            .listeners
            .get(&listener_id)
            .and_then(|listener| listener.listener.local_addr().ok())
            .map(|addr| addr.port())
            .expect("listener port");

        let mut listen = NetCommand::new(NetCmdKind::Listen, 2);
        listen.conn_id = listener_id;
        backend.process_listen(listen);

        let _client = TcpStream::connect(("127.0.0.1", port)).expect("connect to listener");
        let delivered = backend.handle_listener_ready(listener_id);

        assert!(
            delivered,
            "queued accepted connections must wake zero-core guests even without a pending accept"
        );
        assert_eq!(
            backend
                .listeners
                .get(&listener_id)
                .expect("listener")
                .accepted
                .len(),
            1
        );
    }

    #[test]
    fn test_reactor_invokes_wake_callback_on_rx_ready() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let backend = Arc::new(Mutex::new(NetBackend::new_with_config(
            mem.as_mut_ptr(),
            mem.len() as u64,
            host_socket_net_config(),
        )));
        backend.lock().unwrap().process_connect(NetCommand {
            seq: 1,
            kind: NetCmdKind::Connect as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0x7F00_0001,
            remote_port: port,
            local_port: 0,
            _reserved: [0u8; 12],
        });

        let (mut host_stream, _) = listener.accept().unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let wake_cb: NetWakeCallback = {
            let counter = counter.clone();
            Arc::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            })
        };

        let (handle, join) = spawn_net_reactor("test-net-reactor-wake", None).unwrap();
        handle.register_vm(9, backend, Some(wake_cb));

        host_stream.write_all(b"wake").unwrap();
        host_stream.flush().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while counter.load(Ordering::SeqCst) == 0 {
            if std::time::Instant::now() >= deadline {
                panic!("reactor did not invoke wake callback for inbound RX");
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        handle.shutdown();
        join.join().unwrap();
    }
}
