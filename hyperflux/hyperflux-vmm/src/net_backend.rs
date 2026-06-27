//! Shared-memory networking backend plus host reactor support.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::mem::MaybeUninit;
use std::net::{self, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use tracing::{debug, info, warn};

use hyperflux_common::{
    NET_ABI_VERSION, NET_COMMAND_RING_OFFSET, NET_COMPLETION_RING_OFFSET, NET_CTRL_PORT,
    NET_CTRL_RING_LEN, NET_DESC_RING_LEN, NET_DEVICE_CONFIG_OFFSET, NET_DEVICE_PROFILE_OFFSET,
    NET_DEVICE_STATUS_OFFSET, NET_DOORBELL_PORT, NET_PACKET_MAX_LANES,
    NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE, NET_PACKET_RX_RELEASE_BITMAP_WORDS,
    NET_PACKET_TX_RELEASE_BITMAP_WORDS, NET_REGION_HEADER_OFFSET, NET_RX_QUEUE_OFFSET,
    NET_TX_ACTIVITY_OFFSET, NET_TX_QUEUE_OFFSET, NET_WAKE_INTEREST_OFFSET, NetCmdKind, NetCommand,
    NetCompletion, NetCompletionStatus, NetConnEntry, NetConnState, NetDesc, NetDeviceConfig,
    NetDeviceProfile, NetDeviceState, NetDeviceStatus, NetError as GuestNetError, NetMode,
    NetPacketDesc, NetPacketLane, NetPacketRxReleaseBitmap, NetPacketTxActivity,
    NetPacketTxReleaseBitmap, NetQueueHeader, NetRegionHeader, NetRegionLayout, NetWakeInterest,
    PKT_FLAG_FIN, PKT_FLAG_RST, net_region_layout_with_packet_buf_size, packet_default_lane_count,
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
/// Match Caladan's iokernel TX burst size for source-side borrowed handoff.
const PACKET_TX_BORROWED_INLINE_BATCH: usize = 64;

fn packet_tx_active_hint_lane_slice(active_lanes: u32) -> usize {
    if active_lanes <= 1 {
        usize::MAX
    } else {
        (PACKET_TX_BORROWED_INLINE_BATCH / active_lanes as usize).max(1)
    }
}

pub type NetBackendHandle = Arc<Mutex<NetBackend>>;
pub type NetWakeCallback = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxActivitySnapshot {
    pub valid: bool,
    pub abi_version: u32,
    pub lane_mask: u64,
    pub set_count: u64,
    pub clear_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketLaneQueueSnapshot {
    pub lane_id: usize,
    pub valid: bool,
    pub active: bool,
    pub tx_head: u32,
    pub tx_tail: u32,
    pub tx_size: u32,
    pub tx_occupancy: u32,
    pub rx_head: u32,
    pub rx_tail: u32,
    pub rx_size: u32,
    pub rx_occupancy: u32,
    pub rx_free_slots: u32,
    pub rx_in_use_slots: u32,
}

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
    pub flow_hash_hint: Option<u64>,
    pub dst_ipv4_hint: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxHostRelease {
    pub lane: u16,
    pub word: u16,
    pub mask: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct GuestPacketLease {
    data_ptr: *const u8,
    len: usize,
    pub flags: u16,
    pub queue_id: u16,
    pub flow_hash_hint: Option<u64>,
    pub dst_ipv4_hint: Option<u32>,
    pub host_release: Option<PacketTxHostRelease>,
}

impl GuestPacketLease {
    fn new(frame: GuestPacketRef<'_>, host_release: Option<PacketTxHostRelease>) -> Self {
        Self {
            data_ptr: frame.data.as_ptr(),
            len: frame.data.len(),
            flags: frame.flags,
            queue_id: frame.queue_id,
            flow_hash_hint: frame.flow_hash_hint,
            dst_ipv4_hint: frame.dst_ipv4_hint,
            host_release,
        }
    }

    /// Reconstruct a borrowed frame from a retained Packet TX lease.
    ///
    /// The caller must ensure the source retained slot has not been released
    /// back to FluxOS yet. This is the host-side analogue of Caladan holding an
    /// mbuf over runtime-owned packet memory until loopback/NIC completion.
    pub unsafe fn as_ref<'a>(&self) -> GuestPacketRef<'a> {
        GuestPacketRef {
            data: unsafe { std::slice::from_raw_parts(self.data_ptr, self.len) },
            flags: self.flags,
            queue_id: self.queue_id,
            flow_hash_hint: self.flow_hash_hint,
            dst_ipv4_hint: self.dst_ipv4_hint,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PacketRxFrameRef<'a> {
    pub data: &'a [u8],
    pub flags: u16,
}

impl<'a> From<&'a [u8]> for PacketRxFrameRef<'a> {
    fn from(data: &'a [u8]) -> Self {
        Self { data, flags: 0 }
    }
}

struct InlineGuestPacketRefBatch<'a> {
    frames: [MaybeUninit<GuestPacketRef<'a>>; PACKET_TX_BORROWED_INLINE_BATCH],
    len: usize,
}

impl<'a> InlineGuestPacketRefBatch<'a> {
    fn new() -> Self {
        Self {
            // `MaybeUninit<T>` may be left uninitialized. `push()` initializes
            // exactly the first `len` entries and `GuestPacketRef` is `Copy`,
            // so `clear()` does not need to drop old entries.
            frames: unsafe {
                MaybeUninit::<
                    [MaybeUninit<GuestPacketRef<'a>>; PACKET_TX_BORROWED_INLINE_BATCH],
                >::uninit()
                .assume_init()
            },
            len: 0,
        }
    }

    fn push(&mut self, frame: GuestPacketRef<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len].write(frame);
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[GuestPacketRef<'a>] {
        unsafe { std::slice::from_raw_parts(self.frames.as_ptr().cast(), self.len) }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

pub struct PacketTxLeaseBatch {
    frames: [MaybeUninit<GuestPacketLease>; PACKET_TX_BORROWED_INLINE_BATCH],
    len: usize,
}

impl PacketTxLeaseBatch {
    pub fn new() -> Self {
        Self {
            frames: [const { MaybeUninit::uninit() }; PACKET_TX_BORROWED_INLINE_BATCH],
            len: 0,
        }
    }

    fn push(&mut self, frame: GuestPacketLease) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len].write(frame);
        self.len += 1;
        true
    }

    pub fn as_slice(&self) -> &[GuestPacketLease] {
        unsafe { std::slice::from_raw_parts(self.frames.as_ptr().cast(), self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }
}

impl Default for PacketTxLeaseBatch {
    fn default() -> Self {
        Self::new()
    }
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
    pub lanes_scanned: u64,
    pub empty_lanes: u64,
    pub nonempty_lanes: u64,
    pub callback_calls: u64,
    pub callback_full_flushes: u64,
    pub callback_frames: u64,
    pub callback_max_frames: u64,
    pub tail_commit_calls: u64,
    pub tail_commit_lanes: u64,
    pub active_hint_mask_lanes: u64,
    pub retained_tail_early_commit_calls: u64,
    pub retained_tail_early_commit_lanes: u64,
    pub retained_tail_early_commit_frames: u64,
    pub staged_handoff_frames: u64,
    pub staged_retained_ref_frames: u64,
    pub staged_leased_ring_frames: u64,
    pub staged_owned_ring_frames: u64,
    pub staged_owned_inline_frames: u64,
    pub staged_owned_heap_frames: u64,
    pub lane_occupancy_1: u64,
    pub lane_occupancy_2_3: u64,
    pub lane_occupancy_4_7: u64,
    pub lane_occupancy_8_15: u64,
    pub lane_occupancy_16_plus: u64,
    pub retained_tx_buf_frames: u64,
    pub ring_tx_buf_frames: u64,
    pub host_released_retained_tx_frames: u64,
    pub retained_lease_blocked_ring_frames: u64,
    pub active_hint_cleared_lanes: u64,
    pub active_hint_reactivated_lanes: u64,
}

impl PacketTxDrainStats {
    fn record_lane_initial_occupancy(&mut self, occupancy: u32) {
        match occupancy {
            0 => {}
            1 => self.lane_occupancy_1 = self.lane_occupancy_1.saturating_add(1),
            2..=3 => self.lane_occupancy_2_3 = self.lane_occupancy_2_3.saturating_add(1),
            4..=7 => self.lane_occupancy_4_7 = self.lane_occupancy_4_7.saturating_add(1),
            8..=15 => self.lane_occupancy_8_15 = self.lane_occupancy_8_15.saturating_add(1),
            _ => {
                self.lane_occupancy_16_plus = self.lane_occupancy_16_plus.saturating_add(1);
            }
        }
    }

    fn record_retained_tail_early_commit(&mut self, lanes: usize, frames: u64) {
        if lanes == 0 {
            return;
        }
        self.tail_commit_calls = self.tail_commit_calls.saturating_add(1);
        self.tail_commit_lanes = self.tail_commit_lanes.saturating_add(lanes as u64);
        self.retained_tail_early_commit_calls =
            self.retained_tail_early_commit_calls.saturating_add(1);
        self.retained_tail_early_commit_lanes = self
            .retained_tail_early_commit_lanes
            .saturating_add(lanes as u64);
        self.retained_tail_early_commit_frames = self
            .retained_tail_early_commit_frames
            .saturating_add(frames);
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketRxBatchStats {
    pub delivered_frames: usize,
    pub delivered_bytes: u64,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
    pub consumed_frames: usize,
    pub stopped_by_full: bool,
    pub initial_occupancy: u32,
    pub final_occupancy: u32,
    pub rx_release_scans: u64,
    pub rx_release_scan_skips: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PacketRxFullPolicy {
    DropOneAndStop,
    StopBeforeFull,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PacketTxActivityClearOutcome {
    cleared: bool,
    reactivated: bool,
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
    pub rx_progress_lane_mask: u64,
    pub tx_progress_lane_mask: u64,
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
    packet_rx_last_tail: [u32; NET_PACKET_MAX_LANES as usize],
    packet_tx_last_tail: [u32; NET_PACKET_MAX_LANES as usize],
    packet_rx_free_slots: Vec<VecDeque<u32>>,
    packet_rx_in_use_words: Vec<[u64; NET_PACKET_RX_RELEASE_BITMAP_WORDS]>,
    packet_rx_deferred_head: [u32; NET_PACKET_MAX_LANES as usize],
    packet_rx_deferred_active_mask: u64,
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
        let (packet_rx_free_slots, packet_rx_in_use_words) =
            Self::packet_rx_slot_state_for_lane_count(device_config.mode, packet_lane_count);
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
            packet_rx_last_tail: [0; NET_PACKET_MAX_LANES as usize],
            packet_tx_last_tail: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_free_slots,
            packet_rx_in_use_words,
            packet_rx_deferred_head: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_deferred_active_mask: 0,
        };
        backend.init_shared_region();
        backend
    }

    fn packet_rx_slot_state_for_lane_count(
        mode: VmNetMode,
        packet_lane_count: usize,
    ) -> (
        Vec<VecDeque<u32>>,
        Vec<[u64; NET_PACKET_RX_RELEASE_BITMAP_WORDS]>,
    ) {
        let mut free_lanes = Vec::with_capacity(packet_lane_count);
        let mut in_use_lanes = Vec::with_capacity(packet_lane_count);
        for lane in 0..packet_lane_count {
            let meta = NetPacketLane::new_with_lane_count(lane as u16, packet_lane_count as u16);
            let mut free = VecDeque::new();
            if mode == VmNetMode::Packet {
                let end = meta.rx_packet_base_idx.saturating_add(meta.rx_packet_slots);
                for buf_idx in meta.rx_packet_base_idx..end {
                    free.push_back(buf_idx);
                }
            }
            free_lanes.push(free);
            in_use_lanes.push([0; NET_PACKET_RX_RELEASE_BITMAP_WORDS]);
        }
        (free_lanes, in_use_lanes)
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

    fn packet_tx_activity_mask_snapshot(&self) -> Option<u64> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        if abi_version != NET_ABI_VERSION {
            return None;
        }
        let mask = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).load(Ordering::Acquire)
        };
        Some(mask & Self::packet_lane_mask(self.packet_lane_count()))
    }

    pub fn packet_tx_activity_addr(&self) -> Option<usize> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        Some(self.tx_activity_ptr() as usize)
    }

    pub fn packet_tx_activity_snapshot(&self) -> Option<PacketTxActivitySnapshot> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        let lane_mask = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).load(Ordering::Acquire)
        };
        let set_count = unsafe {
            let set_count_ptr = core::ptr::addr_of!((*activity).set_count) as *const AtomicU64;
            (*set_count_ptr).load(Ordering::Acquire)
        };
        let clear_count = unsafe {
            let clear_count_ptr = core::ptr::addr_of!((*activity).clear_count) as *const AtomicU64;
            (*clear_count_ptr).load(Ordering::Acquire)
        };
        let valid = abi_version == NET_ABI_VERSION;
        Some(PacketTxActivitySnapshot {
            valid,
            abi_version,
            lane_mask: if valid {
                lane_mask & Self::packet_lane_mask(self.packet_lane_count())
            } else {
                lane_mask
            },
            set_count,
            clear_count,
        })
    }

    pub fn packet_lane_queue_snapshots(&self) -> Option<Vec<PacketLaneQueueSnapshot>> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let active_mask = self
            .packet_tx_activity_snapshot()
            .filter(|snapshot| snapshot.valid)
            .map(|snapshot| snapshot.lane_mask)
            .unwrap_or(0);
        let mut lanes = Vec::with_capacity(self.packet_lane_count());
        for lane_id in 0..self.packet_lane_count() {
            let Some(meta) = self.packet_lane_meta(lane_id) else {
                lanes.push(PacketLaneQueueSnapshot {
                    lane_id,
                    valid: false,
                    active: (active_mask & (1u64 << lane_id.min(63))) != 0,
                    tx_head: 0,
                    tx_tail: 0,
                    tx_size: 0,
                    tx_occupancy: 0,
                    rx_head: 0,
                    rx_tail: 0,
                    rx_size: 0,
                    rx_occupancy: 0,
                    rx_free_slots: 0,
                    rx_in_use_slots: 0,
                });
                continue;
            };
            let tx_ring = self.packet_lane_tx_ring(meta);
            let rx_ring = self.packet_lane_rx_ring(meta);
            let tx_head = unsafe { ptr::read_volatile(&(*tx_ring).head) };
            let tx_tail = unsafe { ptr::read_volatile(&(*tx_ring).tail) };
            let tx_size = unsafe { ptr::read_volatile(&(*tx_ring).size) };
            let rx_head = unsafe { ptr::read_volatile(&(*rx_ring).head) };
            let rx_tail = unsafe { ptr::read_volatile(&(*rx_ring).tail) };
            let rx_size = unsafe { ptr::read_volatile(&(*rx_ring).size) };
            let tx_valid =
                Self::packet_ring_size_is_valid(tx_size) && tx_head < tx_size && tx_tail < tx_size;
            let rx_valid =
                Self::packet_ring_size_is_valid(rx_size) && rx_head < rx_size && rx_tail < rx_size;
            let rx_free_slots = self
                .packet_rx_free_slots
                .get(lane_id)
                .map(|slots| slots.len().min(u32::MAX as usize) as u32)
                .unwrap_or(0);
            let rx_in_use_slots = self
                .packet_rx_in_use_words
                .get(lane_id)
                .map(|words| words.iter().map(|word| word.count_ones()).sum::<u32>())
                .unwrap_or(0);
            lanes.push(PacketLaneQueueSnapshot {
                lane_id,
                valid: tx_valid && rx_valid,
                active: lane_id < 64 && (active_mask & (1u64 << lane_id)) != 0,
                tx_head,
                tx_tail,
                tx_size,
                tx_occupancy: if tx_valid {
                    Self::ring_occupancy(tx_head, tx_tail, tx_size)
                } else {
                    0
                },
                rx_head,
                rx_tail,
                rx_size,
                rx_occupancy: if rx_valid {
                    Self::ring_occupancy(rx_head, rx_tail, rx_size)
                } else {
                    0
                },
                rx_free_slots,
                rx_in_use_slots,
            });
        }
        Some(lanes)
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
            ptr::write_volatile(self.tx_activity_ptr(), NetPacketTxActivity::new());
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
                if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    ptr::write_volatile(
                        self.packet_lane_rx_release_bitmap_unchecked(lane),
                        NetPacketRxReleaseBitmap::new(),
                    );
                }
                if meta.tx_release_ring_len != 0 {
                    ptr::write_volatile(
                        self.packet_lane_tx_release_bitmap_unchecked(lane),
                        NetPacketTxReleaseBitmap::new(),
                    );
                }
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
    fn tx_activity_ptr(&self) -> *mut NetPacketTxActivity {
        self.guest_ptr(self.net_layout.base + NET_TX_ACTIVITY_OFFSET)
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

    #[inline]
    fn packet_lane_rx_release_bitmap_unchecked(
        &self,
        lane: usize,
    ) -> *mut NetPacketRxReleaseBitmap {
        let lane = NetPacketLane::new(lane as u16);
        self.guest_ptr(self.net_layout.base + lane.rx_release_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_tx_release_bitmap_unchecked(
        &self,
        lane: usize,
    ) -> *mut NetPacketTxReleaseBitmap {
        self.guest_ptr(
            self.net_layout.base
                + hyperflux_common::packet_lane_tx_release_bitmap_offset(lane as u32),
        )
    }

    fn packet_lane_meta(&self, lane: usize) -> Option<NetPacketLane> {
        if lane >= self.packet_lane_count() {
            return None;
        }
        let meta = unsafe { ptr::read_volatile(self.packet_lane_ptr(lane)) };
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let tx_end = meta.tx_packet_base_idx.saturating_add(meta.tx_packet_slots);
        let rx_end = meta.rx_packet_base_idx.saturating_add(meta.rx_packet_slots);
        let expected_tx_release_ring_len = if meta.tx_packet_slots > meta.ring_len {
            meta.tx_packet_slots
        } else {
            0
        };
        if meta.abi_version != NET_ABI_VERSION
            || meta.lane_id as usize != lane
            || meta.ring_len == 0
            || meta.ring_len > hyperflux_common::NET_PACKET_LANE_DESC_RING_LEN
            || !meta.ring_len.is_power_of_two()
            || meta.tx_packet_slots < meta.ring_len
            || meta.rx_packet_slots != meta.ring_len
            || meta.rx_release_ring_len
                != if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    meta.ring_len
                } else {
                    0
                }
            || meta.tx_release_ring_len != expected_tx_release_ring_len
            || (meta.tx_release_ring_len == 0 && meta.tx_release_bitmap_offset != 0)
            || (meta.tx_release_ring_len != 0 && meta.tx_release_bitmap_offset == 0)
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
    fn packet_lane_rx_release_bitmap(&self, meta: NetPacketLane) -> *mut NetPacketRxReleaseBitmap {
        self.guest_ptr(self.net_layout.base + meta.rx_release_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_tx_release_bitmap(&self, meta: NetPacketLane) -> *mut NetPacketTxReleaseBitmap {
        self.guest_ptr(self.net_layout.base + meta.tx_release_bitmap_offset as u64)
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
    fn packet_lane_rx_slot_offset(meta: NetPacketLane, buf_idx: u32) -> Option<usize> {
        if !Self::packet_lane_buf_idx_is_valid(meta, buf_idx, false) {
            return None;
        }
        Some(buf_idx.saturating_sub(meta.rx_packet_base_idx) as usize)
    }

    #[inline]
    fn packet_lane_rx_release_word_and_mask(slot_offset: usize) -> Option<(usize, u64)> {
        let word = slot_offset / 64;
        if word >= NET_PACKET_RX_RELEASE_BITMAP_WORDS {
            return None;
        }
        Some((word, 1u64 << (slot_offset % 64)))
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
    fn packet_lane_mask(lane_count: usize) -> u64 {
        if lane_count >= 64 {
            u64::MAX
        } else if lane_count == 0 {
            0
        } else {
            (1u64 << lane_count) - 1
        }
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

    #[inline]
    fn packet_lane_tx_buf_idx_is_retained(meta: NetPacketLane, buf_idx: u32) -> bool {
        buf_idx >= meta.tx_packet_base_idx.saturating_add(meta.ring_len)
            && buf_idx < meta.tx_packet_base_idx.saturating_add(meta.tx_packet_slots)
    }

    #[inline]
    fn packet_lane_tx_release_word_and_mask(
        meta: NetPacketLane,
        buf_idx: u32,
    ) -> Option<(usize, u64)> {
        if meta.tx_release_ring_len == 0 || !Self::packet_lane_buf_idx_is_valid(meta, buf_idx, true)
        {
            return None;
        }
        let slot = buf_idx.saturating_sub(meta.tx_packet_base_idx) as usize;
        if slot < meta.ring_len as usize || slot >= meta.tx_release_ring_len as usize {
            return None;
        }
        let word = slot / 64;
        if word >= NET_PACKET_TX_RELEASE_BITMAP_WORDS {
            return None;
        }
        Some((word, 1u64 << (slot % 64)))
    }

    fn queue_packet_tx_host_release(
        release_words: &mut [[u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                 NET_PACKET_MAX_LANES as usize],
        release_lane_mask: &mut u64,
        lane: usize,
        word: usize,
        mask: u64,
    ) {
        if lane >= release_words.len() || word >= NET_PACKET_TX_RELEASE_BITMAP_WORDS {
            return;
        }
        release_words[lane][word] |= mask;
        *release_lane_mask |= 1u64 << lane;
    }

    fn publish_packet_tx_host_releases(
        &self,
        release_words: &mut [[u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                 NET_PACKET_MAX_LANES as usize],
        release_lane_mask: &mut u64,
    ) -> u64 {
        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let publish_mask = *release_lane_mask & lane_mask;
        if publish_mask == 0 {
            return 0;
        }

        let mut mask = publish_mask;
        let mut frames = 0u64;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let Some(meta) = self.packet_lane_meta(lane) else {
                release_words[lane] = [0; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                continue;
            };
            if meta.tx_release_ring_len == 0 {
                release_words[lane] = [0; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                continue;
            }
            let bitmap = self.packet_lane_tx_release_bitmap(meta);
            for word_idx in 0..NET_PACKET_TX_RELEASE_BITMAP_WORDS {
                let word = release_words[lane][word_idx];
                if word == 0 {
                    continue;
                }
                release_words[lane][word_idx] = 0;
                frames = frames.saturating_add(word.count_ones() as u64);
                unsafe {
                    let word_ptr =
                        core::ptr::addr_of!((*bitmap).words[word_idx]) as *const AtomicU64;
                    (*word_ptr).fetch_or(word, Ordering::Release);
                }
            }
        }
        *release_lane_mask &= !publish_mask;
        frames
    }

    pub fn publish_packet_tx_host_release_tokens(
        &self,
        releases: impl IntoIterator<Item = PacketTxHostRelease>,
    ) -> u64 {
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        for release in releases {
            Self::queue_packet_tx_host_release(
                &mut release_words,
                &mut release_lane_mask,
                release.lane as usize,
                release.word as usize,
                release.mask,
            );
        }
        self.publish_packet_tx_host_releases(&mut release_words, &mut release_lane_mask)
    }

    fn drain_packet_rx_releases_for_lane(&mut self, lane: usize, meta: NetPacketLane) -> bool {
        if !NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            return true;
        }
        if lane >= self.packet_rx_free_slots.len() || lane >= self.packet_rx_in_use_words.len() {
            return false;
        }

        let bitmap = self.packet_lane_rx_release_bitmap(meta);
        let mut reclaimed = 0u64;
        let mut invalid = 0u64;
        for word_idx in 0..NET_PACKET_RX_RELEASE_BITMAP_WORDS {
            let word = unsafe {
                let word_ptr = core::ptr::addr_of!((*bitmap).words[word_idx]) as *const AtomicU64;
                (*word_ptr).swap(0, Ordering::Acquire)
            };
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;

                let slot_offset = word_idx * 64 + bit;
                if slot_offset >= meta.rx_packet_slots as usize {
                    invalid = invalid.saturating_add(1);
                    continue;
                }

                let mask = 1u64 << bit;
                let in_use_word = &mut self.packet_rx_in_use_words[lane][word_idx];
                if *in_use_word & mask == 0 {
                    invalid = invalid.saturating_add(1);
                    continue;
                }

                *in_use_word &= !mask;
                self.packet_rx_free_slots[lane]
                    .push_back(meta.rx_packet_base_idx + slot_offset as u32);
                reclaimed = reclaimed.saturating_add(1);
            }
        }

        if reclaimed > 0 || invalid > 0 {
            self.increment_status_counter(|status| {
                status.rx_buffer_releases = status.rx_buffer_releases.saturating_add(reclaimed);
                status.rx_buffer_release_invalid =
                    status.rx_buffer_release_invalid.saturating_add(invalid);
                if invalid > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        true
    }

    fn clear_packet_tx_activity_lane_if_empty(
        &mut self,
        lane: usize,
        meta: NetPacketLane,
    ) -> PacketTxActivityClearOutcome {
        if lane >= 64 {
            return PacketTxActivityClearOutcome::default();
        }
        let bit = 1u64 << lane;

        let ring = self.packet_lane_tx_ring(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size || head != tail {
            return PacketTxActivityClearOutcome::default();
        }

        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        if abi_version != NET_ABI_VERSION {
            return PacketTxActivityClearOutcome::default();
        }

        let cleared = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            ((*mask_ptr).fetch_and(!bit, Ordering::AcqRel) & bit) != 0
        };

        std::sync::atomic::fence(Ordering::Acquire);
        let head_after = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail_after = unsafe { ptr::read_volatile(&(*ring).tail) };
        if head_after != tail_after {
            unsafe {
                let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
                (*mask_ptr).fetch_or(bit, Ordering::Release);
            }
            return PacketTxActivityClearOutcome {
                cleared,
                reactivated: cleared,
            };
        } else if cleared {
            unsafe {
                let clear_count_ptr =
                    core::ptr::addr_of!((*activity).clear_count) as *const AtomicU64;
                (*clear_count_ptr).fetch_add(1, Ordering::Relaxed);
            }
        }
        PacketTxActivityClearOutcome {
            cleared,
            reactivated: false,
        }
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
                lanes_scanned: 1,
                nonempty_lanes: 1,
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
        let mut stats = PacketTxDrainStats {
            lanes_scanned: 1,
            ..PacketTxDrainStats::default()
        };
        let mut frames = InlineGuestPacketRefBatch::new();
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        let mut processed = 0usize;
        let mut new_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let mut saw_nonempty = false;
        while processed < budget {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = new_tail;
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                stats.drops = stats.drops.saturating_add(1);
                break;
            }
            let occupancy = Self::ring_occupancy(head, tail, size);
            stats.ring_high_water = stats.ring_high_water.max(occupancy);
            if head == tail {
                break;
            }
            saw_nonempty = true;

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
            let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
            let host_release = if desc.tx_host_release_hint() {
                if !retained_tx {
                    stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                    stats.drops = stats.drops.saturating_add(1);
                    processed += 1;
                    new_tail = (tail + 1) & (size - 1);
                    continue;
                }
                let Some((word, mask)) =
                    Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                else {
                    stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                    stats.drops = stats.drops.saturating_add(1);
                    processed += 1;
                    new_tail = (tail + 1) & (size - 1);
                    continue;
                };
                Some((word, mask))
            } else {
                None
            };
            if retained_tx {
                stats.retained_tx_buf_frames = stats.retained_tx_buf_frames.saturating_add(1);
            } else {
                stats.ring_tx_buf_frames = stats.ring_tx_buf_frames.saturating_add(1);
            }

            let data = unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
            let frame = GuestPacketRef {
                data,
                flags: desc.flags,
                queue_id: desc.queue_id,
                flow_hash_hint: desc.flow_hash_hint(),
                dst_ipv4_hint: desc.dst_ipv4_hint(),
            };
            if !frames.push(frame) {
                let batch_len = frames.len() as u64;
                stats.callback_calls = stats.callback_calls.saturating_add(1);
                stats.callback_full_flushes = stats.callback_full_flushes.saturating_add(1);
                stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
                stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
                on_frames(frames.as_slice());
                frames.clear();
                stats.host_released_retained_tx_frames = stats
                    .host_released_retained_tx_frames
                    .saturating_add(self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ));
                let pushed = frames.push(frame);
                debug_assert!(pushed);
            }
            if let Some((word, mask)) = host_release {
                Self::queue_packet_tx_host_release(
                    &mut release_words,
                    &mut release_lane_mask,
                    lane,
                    word,
                    mask,
                );
            }
            stats.frames += 1;
            stats.bytes = stats.bytes.saturating_add(len as u64);
            processed += 1;
            new_tail = (tail + 1) & (size - 1);
        }
        if saw_nonempty || stats.invalid_desc > 0 {
            stats.nonempty_lanes = 1;
        } else {
            stats.empty_lanes = 1;
        }

        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
            stats.host_released_retained_tx_frames =
                stats.host_released_retained_tx_frames.saturating_add(
                    self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ),
                );
        }

        if processed > 0 {
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, new_tail);
            }
            stats.tail_commit_calls = stats.tail_commit_calls.saturating_add(1);
            stats.tail_commit_lanes = stats.tail_commit_lanes.saturating_add(1);
        }
        if stats.invalid_desc == 0 {
            if !saw_nonempty {
                let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
                if outcome.cleared {
                    stats.active_hint_cleared_lanes =
                        stats.active_hint_cleared_lanes.saturating_add(1);
                }
                if outcome.reactivated {
                    stats.active_hint_reactivated_lanes =
                        stats.active_hint_reactivated_lanes.saturating_add(1);
                }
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

    pub fn drain_packet_tx_borrowed_active_hints(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return self.drain_packet_tx_borrowed(budget, on_frames);
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let mut active_mask = active_mask & lane_mask;
        if active_mask == 0 {
            return PacketTxDrainStats::default();
        }
        let mut aggregate = PacketTxDrainStats::default();
        let active_hint_lanes = active_mask.count_ones();
        let lane_slice_budget = packet_tx_active_hint_lane_slice(active_hint_lanes);
        aggregate.active_hint_mask_lanes = active_hint_lanes as u64;
        let mut remaining = budget;
        let mut frames = InlineGuestPacketRefBatch::new();
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        while active_mask != 0 && remaining > 0 {
            let lane = active_mask.trailing_zeros() as usize;
            active_mask &= active_mask - 1;
            if lane >= lane_count {
                continue;
            }

            let Some(meta) = self.packet_lane_meta(lane) else {
                aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(1);
                aggregate.drops = aggregate.drops.saturating_add(1);
                aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                continue;
            };
            let ring = self.packet_lane_tx_ring(meta);
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);

            let lane_bit = 1u64 << lane;
            let mut lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
            let mut new_tail = if lane_has_pending_tail {
                pending_tails[lane]
            } else {
                unsafe { ptr::read_volatile(&(*ring).tail) }
            };
            let mut saw_nonempty = false;
            let mut lane_initial_occupancy = 0;
            let mut lane_invalid = 0u64;
            let mut lane_drops = 0u64;
            let mut lane_frames = 0usize;
            while remaining > 0 && lane_frames < lane_slice_budget {
                let head = unsafe { ptr::read_volatile(&(*ring).head) };
                let tail = new_tail;
                let size = unsafe { ptr::read_volatile(&(*ring).size) };
                if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    pending_tails[lane] = tail;
                    pending_tail_mask |= lane_bit;
                    remaining = remaining.saturating_sub(1);
                    break;
                }
                let occupancy = Self::ring_occupancy(head, tail, size);
                aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
                if head == tail {
                    break;
                }
                if !saw_nonempty {
                    lane_initial_occupancy = occupancy;
                }
                saw_nonempty = true;

                std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
                let len = desc.len as usize;
                let next_tail = (tail + 1) & (size - 1);
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len > self.packet_buf_size()
                {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    lane_frames = lane_frames.saturating_add(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                }
                let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
                let host_release = if desc.tx_host_release_hint() {
                    if !retained_tx {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    }
                    let Some((word, mask)) =
                        Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                    else {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    };
                    Some((word, mask))
                } else {
                    None
                };
                if retained_tx {
                    aggregate.retained_tx_buf_frames =
                        aggregate.retained_tx_buf_frames.saturating_add(1);
                } else {
                    aggregate.ring_tx_buf_frames = aggregate.ring_tx_buf_frames.saturating_add(1);
                }

                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                let frame = GuestPacketRef {
                    data,
                    flags: desc.flags,
                    queue_id: desc.queue_id,
                    flow_hash_hint: desc.flow_hash_hint(),
                    dst_ipv4_hint: desc.dst_ipv4_hint(),
                };
                if !frames.push(frame) {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);

                    let batch_len = frames.len() as u64;
                    aggregate.callback_calls = aggregate.callback_calls.saturating_add(1);
                    aggregate.callback_full_flushes =
                        aggregate.callback_full_flushes.saturating_add(1);
                    aggregate.callback_frames = aggregate.callback_frames.saturating_add(batch_len);
                    aggregate.callback_max_frames = aggregate.callback_max_frames.max(batch_len);
                    on_frames(frames.as_slice());
                    frames.clear();
                    aggregate.host_released_retained_tx_frames = aggregate
                        .host_released_retained_tx_frames
                        .saturating_add(self.publish_packet_tx_host_releases(
                            &mut release_words,
                            &mut release_lane_mask,
                        ));
                    let committed = self.commit_packet_tx_pending_tails(
                        lane_count,
                        &pending_tails,
                        &mut pending_tail_mask,
                    );
                    if committed > 0 {
                        aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
                        aggregate.tail_commit_lanes =
                            aggregate.tail_commit_lanes.saturating_add(committed as u64);
                    }
                    lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
                    let pushed = frames.push(frame);
                    debug_assert!(pushed);
                }
                if let Some((word, mask)) = host_release {
                    Self::queue_packet_tx_host_release(
                        &mut release_words,
                        &mut release_lane_mask,
                        lane,
                        word,
                        mask,
                    );
                }
                aggregate.frames += 1;
                aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
                remaining = remaining.saturating_sub(1);
                lane_frames = lane_frames.saturating_add(1);
                new_tail = next_tail;
                if retained_tx && !lane_has_pending_tail {
                    retained_tails[lane] = new_tail;
                    retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                    retained_tail_mask |= lane_bit;
                } else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                }
            }

            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
            aggregate.drops = aggregate.drops.saturating_add(lane_drops);
            if saw_nonempty || lane_invalid > 0 {
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
            } else {
                aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
            }
            if lane_invalid == 0 {
                if !saw_nonempty {
                    let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
                    if outcome.cleared {
                        aggregate.active_hint_cleared_lanes =
                            aggregate.active_hint_cleared_lanes.saturating_add(1);
                    }
                    if outcome.reactivated {
                        aggregate.active_hint_reactivated_lanes =
                            aggregate.active_hint_reactivated_lanes.saturating_add(1);
                    }
                }
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            aggregate.callback_calls = aggregate.callback_calls.saturating_add(1);
            aggregate.callback_frames = aggregate.callback_frames.saturating_add(batch_len);
            aggregate.callback_max_frames = aggregate.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
            frames.clear();
            aggregate.host_released_retained_tx_frames =
                aggregate.host_released_retained_tx_frames.saturating_add(
                    self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ),
                );
        }
        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        aggregate
    }

    pub fn drain_packet_tx_retained_leased_active_hints(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketLease]),
    ) -> PacketTxDrainStats {
        let mut frames = PacketTxLeaseBatch::new();
        let mut stats = self.drain_packet_tx_retained_leased_active_hints_into(budget, &mut frames);
        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
        }
        stats
    }

    pub fn drain_packet_tx_retained_leased_active_hints_into(
        &mut self,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        self.drain_packet_tx_retained_leased_active_hints_into_with_policy(budget, out_frames)
    }

    fn drain_packet_tx_retained_leased_active_hints_into_with_policy(
        &mut self,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return PacketTxDrainStats::default();
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let mut active_mask = active_mask & lane_mask;
        if active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let mut aggregate = PacketTxDrainStats::default();
        let active_hint_lanes = active_mask.count_ones();
        let lane_slice_budget = packet_tx_active_hint_lane_slice(active_hint_lanes);
        aggregate.active_hint_mask_lanes = active_hint_lanes as u64;
        let mut remaining = budget;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        'lanes: while active_mask != 0
            && remaining > 0
            && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH
        {
            let lane = active_mask.trailing_zeros() as usize;
            active_mask &= active_mask - 1;
            if lane >= lane_count {
                continue;
            }

            let Some(meta) = self.packet_lane_meta(lane) else {
                aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(1);
                aggregate.drops = aggregate.drops.saturating_add(1);
                aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                continue;
            };
            let ring = self.packet_lane_tx_ring(meta);
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);

            let lane_bit = 1u64 << lane;
            let mut lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
            let mut new_tail = if lane_has_pending_tail {
                pending_tails[lane]
            } else {
                unsafe { ptr::read_volatile(&(*ring).tail) }
            };
            let mut saw_nonempty = false;
            let mut lane_initial_occupancy = 0;
            let mut lane_invalid = 0u64;
            let mut lane_drops = 0u64;

            let mut lane_frames = 0usize;
            while remaining > 0
                && lane_frames < lane_slice_budget
                && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH
            {
                let head = unsafe { ptr::read_volatile(&(*ring).head) };
                let tail = new_tail;
                let size = unsafe { ptr::read_volatile(&(*ring).size) };
                if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    pending_tails[lane] = tail;
                    pending_tail_mask |= lane_bit;
                    remaining = remaining.saturating_sub(1);
                    break;
                }
                let occupancy = Self::ring_occupancy(head, tail, size);
                aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
                if head == tail {
                    break;
                }
                if !saw_nonempty {
                    lane_initial_occupancy = occupancy;
                }
                saw_nonempty = true;

                std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
                let len = desc.len as usize;
                let next_tail = (tail + 1) & (size - 1);
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len > self.packet_buf_size()
                {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    lane_frames = lane_frames.saturating_add(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                }

                let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
                if !retained_tx {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    aggregate.retained_lease_blocked_ring_frames = aggregate
                        .retained_lease_blocked_ring_frames
                        .saturating_add(1);
                    break 'lanes;
                }

                let host_release = if desc.tx_host_release_hint() {
                    let Some((word, mask)) =
                        Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                    else {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    };
                    aggregate.host_released_retained_tx_frames =
                        aggregate.host_released_retained_tx_frames.saturating_add(1);
                    Some(PacketTxHostRelease {
                        lane: lane as u16,
                        word: word as u16,
                        mask,
                    })
                } else {
                    None
                };

                aggregate.retained_tx_buf_frames =
                    aggregate.retained_tx_buf_frames.saturating_add(1);
                aggregate.staged_handoff_frames = aggregate.staged_handoff_frames.saturating_add(1);
                aggregate.staged_retained_ref_frames =
                    aggregate.staged_retained_ref_frames.saturating_add(1);

                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                let frame = GuestPacketRef {
                    data,
                    flags: desc.flags,
                    queue_id: desc.queue_id,
                    flow_hash_hint: desc.flow_hash_hint(),
                    dst_ipv4_hint: desc.dst_ipv4_hint(),
                };
                let lease = GuestPacketLease::new(frame, host_release);
                if !out_frames.push(lease) {
                    break 'lanes;
                }

                aggregate.frames += 1;
                aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
                remaining = remaining.saturating_sub(1);
                lane_frames = lane_frames.saturating_add(1);
                new_tail = next_tail;
                if !lane_has_pending_tail {
                    retained_tails[lane] = new_tail;
                    retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                    retained_tail_mask |= lane_bit;
                } else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                }
            }

            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
            aggregate.drops = aggregate.drops.saturating_add(lane_drops);
            if saw_nonempty || lane_invalid > 0 {
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
            } else {
                aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
            }
            if lane_invalid == 0 {
                if !saw_nonempty {
                    let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
                    if outcome.cleared {
                        aggregate.active_hint_cleared_lanes =
                            aggregate.active_hint_cleared_lanes.saturating_add(1);
                    }
                    if outcome.reactivated {
                        aggregate.active_hint_reactivated_lanes =
                            aggregate.active_hint_reactivated_lanes.saturating_add(1);
                    }
                }
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }

        aggregate
    }

    pub fn drain_packet_tx_retained_leased_active_hint_lane(
        &mut self,
        lane: usize,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketLease]),
    ) -> PacketTxDrainStats {
        let mut frames = PacketTxLeaseBatch::new();
        let mut stats =
            self.drain_packet_tx_retained_leased_active_hint_lane_into(lane, budget, &mut frames);
        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
        }
        stats
    }

    pub fn drain_packet_tx_retained_leased_active_hint_lane_into(
        &mut self,
        lane: usize,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return PacketTxDrainStats::default();
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        if lane >= lane_count || lane >= 64 {
            return PacketTxDrainStats::default();
        }
        let lane_bit = 1u64 << lane;
        if active_mask & Self::packet_lane_mask(lane_count) & lane_bit == 0 {
            return PacketTxDrainStats::default();
        }

        let Some(meta) = self.packet_lane_meta(lane) else {
            let stats = PacketTxDrainStats {
                invalid_desc: 1,
                drops: 1,
                lanes_scanned: 1,
                nonempty_lanes: 1,
                active_hint_mask_lanes: 1,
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
        let mut aggregate = PacketTxDrainStats {
            lanes_scanned: 1,
            active_hint_mask_lanes: 1,
            ..PacketTxDrainStats::default()
        };
        let mut remaining = budget;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        let mut lane_has_pending_tail = false;
        let mut new_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let mut saw_nonempty = false;
        let mut lane_initial_occupancy = 0;
        let mut lane_invalid = 0u64;
        let mut lane_drops = 0u64;

        while remaining > 0 && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = new_tail;
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                lane_invalid = lane_invalid.saturating_add(1);
                lane_drops = lane_drops.saturating_add(1);
                pending_tails[lane] = tail;
                pending_tail_mask |= lane_bit;
                break;
            }
            let occupancy = Self::ring_occupancy(head, tail, size);
            aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
            if head == tail {
                break;
            }
            if !saw_nonempty {
                lane_initial_occupancy = occupancy;
            }
            saw_nonempty = true;

            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let desc =
                unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
            let len = desc.len as usize;
            let next_tail = (tail + 1) & (size - 1);
            if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                || len > self.packet_buf_size()
            {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                lane_invalid = lane_invalid.saturating_add(1);
                lane_drops = lane_drops.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                new_tail = next_tail;
                pending_tails[lane] = new_tail;
                pending_tail_mask |= lane_bit;
                lane_has_pending_tail = true;
                continue;
            }

            let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
            if !retained_tx {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                aggregate.retained_lease_blocked_ring_frames = aggregate
                    .retained_lease_blocked_ring_frames
                    .saturating_add(1);
                break;
            }

            let host_release = if desc.tx_host_release_hint() {
                let Some((word, mask)) =
                    Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                };
                aggregate.host_released_retained_tx_frames =
                    aggregate.host_released_retained_tx_frames.saturating_add(1);
                Some(PacketTxHostRelease {
                    lane: lane as u16,
                    word: word as u16,
                    mask,
                })
            } else {
                None
            };

            aggregate.retained_tx_buf_frames = aggregate.retained_tx_buf_frames.saturating_add(1);
            aggregate.staged_handoff_frames = aggregate.staged_handoff_frames.saturating_add(1);
            aggregate.staged_retained_ref_frames =
                aggregate.staged_retained_ref_frames.saturating_add(1);

            let data = unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
            let frame = GuestPacketRef {
                data,
                flags: desc.flags,
                queue_id: desc.queue_id,
                flow_hash_hint: desc.flow_hash_hint(),
                dst_ipv4_hint: desc.dst_ipv4_hint(),
            };
            let lease = GuestPacketLease::new(frame, host_release);
            if !out_frames.push(lease) {
                break;
            }

            aggregate.frames += 1;
            aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
            remaining = remaining.saturating_sub(1);
            new_tail = next_tail;
            if !lane_has_pending_tail {
                retained_tails[lane] = new_tail;
                retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                retained_tail_mask |= lane_bit;
            } else {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                pending_tails[lane] = new_tail;
                pending_tail_mask |= lane_bit;
                lane_has_pending_tail = true;
            }
        }

        aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
        aggregate.drops = aggregate.drops.saturating_add(lane_drops);
        if saw_nonempty || lane_invalid > 0 {
            aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
            aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
        } else {
            aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
        }
        if lane_invalid == 0 && !saw_nonempty {
            let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
            if outcome.cleared {
                aggregate.active_hint_cleared_lanes =
                    aggregate.active_hint_cleared_lanes.saturating_add(1);
            }
            if outcome.reactivated {
                aggregate.active_hint_reactivated_lanes =
                    aggregate.active_hint_reactivated_lanes.saturating_add(1);
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }
        if lane_invalid == 0 && saw_nonempty {
            let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
            if outcome.cleared {
                aggregate.active_hint_cleared_lanes =
                    aggregate.active_hint_cleared_lanes.saturating_add(1);
            }
            if outcome.reactivated {
                aggregate.active_hint_reactivated_lanes =
                    aggregate.active_hint_reactivated_lanes.saturating_add(1);
            }
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }

        aggregate
    }

    fn commit_packet_tx_pending_tails(
        &mut self,
        lane_count: usize,
        pending_tails: &[u32; NET_PACKET_MAX_LANES as usize],
        pending_tail_mask: &mut u64,
    ) -> usize {
        let lane_mask = if lane_count >= 64 {
            *pending_tail_mask
        } else {
            *pending_tail_mask & ((1u64 << lane_count) - 1)
        };
        if lane_mask == 0 {
            return 0;
        }
        let mut mask = lane_mask;
        let mut committed = 0usize;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(pending_meta) = self.packet_lane_meta(lane) {
                let pending_ring = self.packet_lane_tx_ring(pending_meta);
                unsafe {
                    ptr::write_volatile(&mut (*pending_ring).tail, pending_tails[lane]);
                }
                committed += 1;
            }
        }
        *pending_tail_mask &= !lane_mask;
        committed
    }

    fn commit_packet_tx_retained_tails(
        &mut self,
        lane_count: usize,
        retained_tails: &[u32; NET_PACKET_MAX_LANES as usize],
        retained_tail_frames: &mut [u64; NET_PACKET_MAX_LANES as usize],
        retained_tail_mask: &mut u64,
    ) -> (usize, u64) {
        // Retained TX payload slots outlive descriptor-ring ownership, so this
        // only releases the source descriptor slots. Ring-backed frames keep
        // the older tail-after-callback lifetime.
        let lane_mask = if lane_count >= 64 {
            *retained_tail_mask
        } else {
            *retained_tail_mask & ((1u64 << lane_count) - 1)
        };
        if lane_mask == 0 {
            return (0, 0);
        }
        let mut mask = lane_mask;
        let mut committed = 0usize;
        let mut frames = 0u64;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(pending_meta) = self.packet_lane_meta(lane) {
                let pending_ring = self.packet_lane_tx_ring(pending_meta);
                unsafe {
                    ptr::write_volatile(&mut (*pending_ring).tail, retained_tails[lane]);
                }
                committed += 1;
                frames = frames.saturating_add(retained_tail_frames[lane]);
            }
            retained_tail_frames[lane] = 0;
        }
        *retained_tail_mask &= !lane_mask;
        (committed, frames)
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
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(stats.lanes_scanned);
            aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(stats.empty_lanes);
            aggregate.nonempty_lanes = aggregate
                .nonempty_lanes
                .saturating_add(stats.nonempty_lanes);
            aggregate.callback_calls = aggregate
                .callback_calls
                .saturating_add(stats.callback_calls);
            aggregate.callback_full_flushes = aggregate
                .callback_full_flushes
                .saturating_add(stats.callback_full_flushes);
            aggregate.callback_frames = aggregate
                .callback_frames
                .saturating_add(stats.callback_frames);
            aggregate.callback_max_frames =
                aggregate.callback_max_frames.max(stats.callback_max_frames);
            aggregate.tail_commit_calls = aggregate
                .tail_commit_calls
                .saturating_add(stats.tail_commit_calls);
            aggregate.tail_commit_lanes = aggregate
                .tail_commit_lanes
                .saturating_add(stats.tail_commit_lanes);
            aggregate.retained_tx_buf_frames = aggregate
                .retained_tx_buf_frames
                .saturating_add(stats.retained_tx_buf_frames);
            aggregate.ring_tx_buf_frames = aggregate
                .ring_tx_buf_frames
                .saturating_add(stats.ring_tx_buf_frames);
            aggregate.host_released_retained_tx_frames = aggregate
                .host_released_retained_tx_frames
                .saturating_add(stats.host_released_retained_tx_frames);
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
            let last_rx_tail = self.packet_rx_last_tail[lane];
            self.packet_rx_last_tail[lane] = rx_tail;
            if rx_occupancy == 0 {
                self.packet_rx_busy_since_tsc[lane] = 0;
            } else {
                let rx_tail_progressed = rx_tail != last_rx_tail;
                if self.packet_rx_busy_since_tsc[lane] == 0 || rx_tail_progressed {
                    self.packet_rx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.rx_busy_lanes = snapshot.rx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.rx_busy_lane_mask |= 1u64 << lane;
                    if rx_tail_progressed {
                        snapshot.rx_progress_lane_mask |= 1u64 << lane;
                    }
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
            let last_tx_tail = self.packet_tx_last_tail[lane];
            self.packet_tx_last_tail[lane] = tx_tail;
            if tx_occupancy == 0 {
                self.packet_tx_busy_since_tsc[lane] = 0;
            } else {
                let tx_tail_progressed = tx_tail != last_tx_tail;
                if self.packet_tx_busy_since_tsc[lane] == 0 || tx_tail_progressed {
                    self.packet_tx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.tx_busy_lanes = snapshot.tx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.tx_busy_lane_mask |= 1u64 << lane;
                    if tx_tail_progressed {
                        snapshot.tx_progress_lane_mask |= 1u64 << lane;
                    }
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
            self.packet_rx_last_tail[lane] = 0;
            self.packet_tx_last_tail[lane] = 0;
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

    fn account_packet_rx_batch_drops<'a>(
        stats: &mut PacketRxBatchStats,
        frames: impl Iterator<Item = PacketRxFrameRef<'a>>,
    ) {
        for frame in frames {
            stats.dropped_frames = stats.dropped_frames.saturating_add(1);
            stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.data.len() as u64);
            stats.consumed_frames = stats.consumed_frames.saturating_add(1);
        }
    }

    pub fn push_packet_rx_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_frame_batch_to_lane(lane, frames.into_iter().map(Into::into))
    }

    pub fn push_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy(
            lane,
            frames,
            PacketRxFullPolicy::DropOneAndStop,
        )
    }

    /// Pushes as many frames as fit into the Packet RX lane without accounting
    /// ring-full suffix frames as drops. The caller can retry frames after
    /// `consumed_frames` when `stopped_by_full` is set.
    pub fn try_push_packet_rx_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.try_push_packet_rx_frame_batch_to_lane(lane, frames.into_iter().map(Into::into))
    }

    pub fn try_push_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy(
            lane,
            frames,
            PacketRxFullPolicy::StopBeforeFull,
        )
    }

    pub fn stage_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy_and_publish(
            lane,
            frames,
            PacketRxFullPolicy::StopBeforeFull,
            false,
        )
    }

    pub fn publish_staged_packet_rx_lane(&mut self, lane: usize) -> bool {
        if lane >= NET_PACKET_MAX_LANES as usize {
            return false;
        }
        let lane_bit = 1u64 << lane;
        if self.packet_rx_deferred_active_mask & lane_bit == 0 {
            return false;
        }
        let Some(meta) = self.packet_lane_meta(lane) else {
            self.packet_rx_deferred_active_mask &= !lane_bit;
            return false;
        };
        let ring = self.packet_lane_rx_ring(meta);
        let head = self.packet_rx_deferred_head[lane];
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size {
            self.packet_rx_deferred_active_mask &= !lane_bit;
            return false;
        }
        unsafe {
            std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
            ptr::write_volatile(&mut (*ring).head, head);
        }
        self.packet_rx_deferred_active_mask &= !lane_bit;
        true
    }

    fn push_packet_rx_batch_to_lane_with_policy<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
        full_policy: PacketRxFullPolicy,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy_and_publish(lane, frames, full_policy, true)
    }

    fn push_packet_rx_batch_to_lane_with_policy_and_publish<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
        full_policy: PacketRxFullPolicy,
        publish_head: bool,
    ) -> PacketRxBatchStats {
        let mut stats = PacketRxBatchStats::default();
        if !self.enabled || self.mode != VmNetMode::Packet {
            return stats;
        }

        let frames = frames.into_iter();
        let frame_count_upper = frames.size_hint().1;
        let Some(meta) = self.packet_lane_meta(lane) else {
            Self::account_packet_rx_batch_drops(&mut stats, frames);
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            match frame_count_upper {
                Some(0) => {}
                Some(needed) => {
                    let free_slots = self
                        .packet_rx_free_slots
                        .get(lane)
                        .map(VecDeque::len)
                        .unwrap_or(0);
                    if free_slots < needed {
                        stats.rx_release_scans = stats.rx_release_scans.saturating_add(1);
                        self.drain_packet_rx_releases_for_lane(lane, meta);
                    } else {
                        stats.rx_release_scan_skips = stats.rx_release_scan_skips.saturating_add(1);
                    }
                }
                None => {
                    stats.rx_release_scans = stats.rx_release_scans.saturating_add(1);
                    self.drain_packet_rx_releases_for_lane(lane, meta);
                }
            }
        }

        let ring = self.packet_lane_rx_ring(meta);
        let deferred_bit = 1u64 << lane;
        let deferred_active = (self.packet_rx_deferred_active_mask & deferred_bit) != 0;
        let mut rx_ring_high_water = 0u32;
        let mut rx_truncated = 0u64;
        let mut rx_buffer_free_empty = 0u64;
        let mut head = if deferred_active {
            self.packet_rx_deferred_head[lane]
        } else {
            unsafe { ptr::read_volatile(&(*ring).head) }
        };
        let mut tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
            self.packet_rx_deferred_active_mask &= !deferred_bit;
            Self::account_packet_rx_batch_drops(&mut stats, frames);
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        }
        stats.initial_occupancy = Self::ring_occupancy(head, tail, size);

        for frame in frames {
            if frame.data.len() > self.packet_buf_size() {
                stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                stats.consumed_frames = stats.consumed_frames.saturating_add(1);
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
                rx_ring_high_water = rx_ring_high_water.max(size.saturating_sub(1));
                stats.stopped_by_full = true;
                if full_policy == PacketRxFullPolicy::DropOneAndStop {
                    stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                    stats.dropped_bytes =
                        stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                    stats.consumed_frames = stats.consumed_frames.saturating_add(1);
                }
                break;
            }

            let len = frame.data.len();
            let buf_idx = if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let Some(buf_idx) = self
                    .packet_rx_free_slots
                    .get_mut(lane)
                    .and_then(VecDeque::pop_front)
                else {
                    rx_buffer_free_empty = rx_buffer_free_empty.saturating_add(1);
                    stats.stopped_by_full = true;
                    if full_policy == PacketRxFullPolicy::DropOneAndStop {
                        stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                        stats.dropped_bytes =
                            stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                        stats.consumed_frames = stats.consumed_frames.saturating_add(1);
                    }
                    break;
                };
                if let Some(slot_offset) = Self::packet_lane_rx_slot_offset(meta, buf_idx)
                    && let Some((word, mask)) =
                        Self::packet_lane_rx_release_word_and_mask(slot_offset)
                {
                    self.packet_rx_in_use_words[lane][word] |= mask;
                }
                buf_idx
            } else {
                meta.rx_packet_base_idx.saturating_add(head)
            };
            unsafe {
                core::ptr::copy_nonoverlapping(frame.data.as_ptr(), self.packet_buf(buf_idx), len);
                ptr::write_volatile(
                    self.packet_lane_rx_packet_desc_slot(meta, head),
                    NetPacketDesc {
                        buf_idx,
                        len: len as u16,
                        flags: frame.flags,
                        queue_id: lane as u16,
                        ..NetPacketDesc::empty()
                    },
                );
            }

            stats.delivered_frames += 1;
            stats.delivered_bytes = stats.delivered_bytes.saturating_add(len as u64);
            stats.consumed_frames = stats.consumed_frames.saturating_add(1);
            rx_ring_high_water =
                rx_ring_high_water.max(Self::ring_occupancy(next_head, tail, size));
            head = next_head;
        }
        stats.final_occupancy = Self::ring_occupancy(head, tail, size);

        if stats.delivered_frames > 0 {
            if publish_head {
                unsafe {
                    std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                    ptr::write_volatile(&mut (*ring).head, head);
                }
                self.packet_rx_deferred_active_mask &= !deferred_bit;
            } else {
                self.packet_rx_deferred_head[lane] = head;
                self.packet_rx_deferred_active_mask |= deferred_bit;
            }
        }

        if stats.delivered_frames > 0
            || stats.dropped_frames > 0
            || rx_ring_high_water > 0
            || rx_buffer_free_empty > 0
        {
            self.increment_status_counter(|status| {
                status.rx_packets = status
                    .rx_packets
                    .saturating_add(stats.delivered_frames as u64);
                status.rx_bytes = status.rx_bytes.saturating_add(stats.delivered_bytes);
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.rx_truncated = status.rx_truncated.saturating_add(rx_truncated);
                status.rx_ring_high_water = status.rx_ring_high_water.max(rx_ring_high_water);
                status.rx_buffer_free_empty = status
                    .rx_buffer_free_empty
                    .saturating_add(rx_buffer_free_empty);
                if rx_truncated > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        stats
    }

    pub fn packet_rx_lane_available_slots(&mut self, lane: usize) -> Option<usize> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return Some(0);
        }
        let meta = self.packet_lane_meta(lane)?;
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            self.drain_packet_rx_releases_for_lane(lane, meta);
        }
        let ring = self.packet_lane_rx_ring(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        if !Self::packet_ring_size_is_valid(size) || head >= size || tail >= size {
            return None;
        }
        let occupancy = Self::ring_occupancy(head, tail, size);
        let ring_slots = size.saturating_sub(1).saturating_sub(occupancy) as usize;
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let free_slots = self.packet_rx_free_slots.get(lane)?.len();
            Some(ring_slots.min(free_slots))
        } else {
            Some(ring_slots)
        }
    }

    pub fn packet_rx_lane_has_space(&mut self, lane: usize) -> Option<bool> {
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

    fn packet_lane_rx_release_bitmap(
        backend: &NetBackend,
        lane: usize,
    ) -> *mut NetPacketRxReleaseBitmap {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_rx_release_bitmap(meta)
    }

    fn packet_lane_tx_release_bitmap(
        backend: &NetBackend,
        lane: usize,
    ) -> *mut NetPacketTxReleaseBitmap {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_tx_release_bitmap(meta)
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
        assert_eq!(lane0.tx_release_ring_len, lane0.tx_packet_slots);
        assert_ne!(lane0.tx_release_bitmap_offset, 0);
        assert_eq!(
            unsafe { (*packet_lane_tx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
        assert_eq!(
            unsafe { (*packet_lane_rx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
        let tx_release_bitmap =
            unsafe { ptr::read_volatile(packet_lane_tx_release_bitmap(&backend, 0)) };
        assert!(tx_release_bitmap.words.iter().all(|word| *word == 0));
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
                hyperflux_common::packet_lane_tx_packet_base_idx_for_count(lane as u32, 4)
            );
            assert_eq!(
                meta.tx_packet_slots,
                hyperflux_common::packet_lane_tx_slots_for_count(4)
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
                }
                .with_flow_hash_hint(0xfeed_beef)
                .with_dst_ipv4_hint(0x0a00_0002),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let stats = backend.drain_packet_tx_borrowed(8, |frames| {
            assert_eq!(unsafe { (*tx_ring).tail }, 0);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
            assert_eq!(frames[0].flow_hash_hint, Some(0xfeed_beef));
            assert_eq!(frames[0].dst_ipv4_hint, Some(0x0a00_0002));
        });

        assert_eq!(stats.frames, 1);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_active_hint_default_clears_on_first_empty_validation() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0x10, 0x20, 0x30, 0x40];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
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

        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |_| {});
        assert_eq!(stats.frames, 1);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!((*mask_ptr).load(Ordering::Acquire) & 1, 1);
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 0);
        }

        let empty = backend.drain_packet_tx_borrowed_active_hints(8, |_| {});
        assert_eq!(empty.frames, 0);
        assert_eq!(empty.empty_lanes, 1);
        assert_eq!(empty.active_hint_cleared_lanes, 1);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!(
                (*mask_ptr).load(Ordering::Acquire) & 1,
                0,
                "default active hints clear after the first empty validation"
            );
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 1);
        }
    }

    #[test]
    fn test_packet_backend_active_hint_gathers_lanes_before_advancing_tails() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();
        let payload0 = [0xa0u8];
        let payload1 = [0xb0u8];

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload0.as_ptr(),
                backend.packet_buf(lane0.tx_packet_base_idx),
                payload0.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane0, 0),
                NetPacketDesc {
                    buf_idx: lane0.tx_packet_base_idx,
                    len: payload0.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring0).head, 1);

            ptr::copy_nonoverlapping(
                payload1.as_ptr(),
                backend.packet_buf(lane1.tx_packet_base_idx),
                payload1.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane1, 0),
                NetPacketDesc {
                    buf_idx: lane1.tx_packet_base_idx,
                    len: payload1.len() as u16,
                    queue_id: 1,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring1).head, 1);
        }

        let mut batch_lens = Vec::new();
        let mut queues = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            assert_eq!(unsafe { (*tx_ring0).tail }, 0);
            assert_eq!(unsafe { (*tx_ring1).tail }, 0);
            batch_lens.push(frames.len());
            for frame in frames {
                queues.push(frame.queue_id);
            }
        });

        assert_eq!(stats.frames, 2);
        assert_eq!(stats.lanes_scanned, 2);
        assert_eq!(stats.nonempty_lanes, 2);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 2);
        assert_eq!(stats.lane_occupancy_1, 2);
        assert_eq!(stats.lane_occupancy_2_3, 0);
        assert_eq!(stats.ring_tx_buf_frames, 2);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(batch_lens, vec![2]);
        assert_eq!(queues, vec![0, 1]);
        assert_eq!(unsafe { (*tx_ring0).tail }, 1);
        assert_eq!(unsafe { (*tx_ring1).tail }, 1);
    }

    #[test]
    fn test_packet_backend_tx_drain_classifies_retained_tx_buffers() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let payload = [0xc0u8, 0xff];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 3,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut seen = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            for frame in frames {
                assert_eq!(frame.queue_id, 3);
                seen.extend_from_slice(frame.data);
            }
        });

        assert_eq!(seen, payload);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_active_hint_retained_tail_commits_before_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let payload = [0xd0u8, 0xd1, 0xd2];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_tail_early_commit_calls, 1);
        assert_eq!(stats.retained_tail_early_commit_lanes, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_host_releases_retained_tx_after_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let release_bitmap = packet_lane_tx_release_bitmap(&backend, 0);
        let payload = [0xd8u8, 0xd9, 0xda];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let (release_word, release_mask) =
            NetBackend::packet_lane_tx_release_word_and_mask(lane, retained_buf_idx)
                .expect("release word");

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                }
                .with_tx_host_release_hint()
                .with_dst_ipv4_hint(0x0a00_0003),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
            assert_eq!(
                unsafe { (*release_bitmap).words[release_word] & release_mask },
                0
            );
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.host_released_retained_tx_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_ne!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
    }

    #[test]
    fn test_packet_backend_retained_lease_delays_host_release_until_token_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let release_bitmap = packet_lane_tx_release_bitmap(&backend, 0);
        let payload = [0xdau8, 0xdb, 0xdc];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let (release_word, release_mask) =
            NetBackend::packet_lane_tx_release_word_and_mask(lane, retained_buf_idx)
                .expect("release word");

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                }
                .with_tx_host_release_hint()
                .with_dst_ipv4_hint(0x0a00_0003),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let mut release_token = None;
        let stats = backend.drain_packet_tx_retained_leased_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            let frame = unsafe { frames[0].as_ref() };
            assert_eq!(frame.data, payload);
            assert_eq!(frame.dst_ipv4_hint, Some(0x0a00_0003));
            release_token = frames[0].host_release;
            assert_eq!(
                unsafe { (*release_bitmap).words[release_word] & release_mask },
                0
            );
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.host_released_retained_tx_frames, 1);
        assert_eq!(stats.staged_retained_ref_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
        let published = backend.publish_packet_tx_host_release_tokens([release_token.unwrap()]);
        assert_eq!(published, 1);
        assert_ne!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
    }

    #[test]
    fn test_packet_backend_retained_lease_stops_before_ring_backed_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let retained_payload = [0xe2u8];
        let ring_payload = [0xe3u8];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let ring_buf_idx = lane.tx_packet_base_idx + 1;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                retained_payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                retained_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: retained_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::copy_nonoverlapping(
                ring_payload.as_ptr(),
                backend.packet_buf(ring_buf_idx),
                ring_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 1),
                NetPacketDesc {
                    buf_idx: ring_buf_idx,
                    len: ring_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut callback_tails = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_retained_leased_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            for frame in frames {
                payloads.push(unsafe { frame.as_ref() }.data[0]);
            }
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(payloads, vec![retained_payload[0]]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_lease_blocked_ring_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);

        let mut ring_payloads = Vec::new();
        let fallback = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            for frame in frames {
                ring_payloads.push(frame.data[0]);
            }
        });
        assert_eq!(ring_payloads, vec![ring_payload[0]]);
        assert_eq!(fallback.frames, 1);
        assert_eq!(fallback.ring_tx_buf_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_fair_slices_busy_lanes() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();
        let per_lane = PACKET_TX_BORROWED_INLINE_BATCH;
        let expected_per_lane = PACKET_TX_BORROWED_INLINE_BATCH / 2;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            for idx in 0..per_lane {
                let payload = [idx as u8];
                let retained_idx = lane0.tx_packet_base_idx + lane0.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane0, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );

                let payload = [0x80 | idx as u8];
                let retained_idx = lane1.tx_packet_base_idx + lane1.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane1, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 1,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring0).head, per_lane as u32);
            ptr::write_volatile(&mut (*tx_ring1).head, per_lane as u32);
        }

        let mut batch_lens = Vec::new();
        let mut queue_counts = [0usize; 2];
        let stats = backend.drain_packet_tx_retained_leased_active_hints(per_lane * 2, |frames| {
            assert_eq!(unsafe { (*tx_ring0).tail }, expected_per_lane as u32);
            assert_eq!(unsafe { (*tx_ring1).tail }, expected_per_lane as u32);
            batch_lens.push(frames.len());
            for frame in frames {
                queue_counts[frame.queue_id as usize] += 1;
            }
        });

        assert_eq!(batch_lens, vec![PACKET_TX_BORROWED_INLINE_BATCH]);
        assert_eq!(queue_counts, [expected_per_lane, expected_per_lane]);
        assert_eq!(stats.frames, PACKET_TX_BORROWED_INLINE_BATCH);
        assert_eq!(stats.callback_calls, 1);
        assert_eq!(
            stats.callback_max_frames,
            PACKET_TX_BORROWED_INLINE_BATCH as u64
        );
        assert_eq!(stats.callback_full_flushes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 2);
        assert_eq!(stats.lanes_scanned, 2);
        assert_eq!(stats.nonempty_lanes, 2);
        assert_eq!(
            stats.retained_tail_early_commit_frames,
            PACKET_TX_BORROWED_INLINE_BATCH as u64
        );
        assert_eq!(unsafe { (*tx_ring0).tail }, expected_per_lane as u32);
        assert_eq!(unsafe { (*tx_ring1).tail }, expected_per_lane as u32);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_lane_drains_only_requested_lane() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            for idx in 0..4 {
                let payload = [idx as u8];
                let retained_idx = lane0.tx_packet_base_idx + lane0.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane0, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );

                let payload = [0x80 | idx as u8];
                let retained_idx = lane1.tx_packet_base_idx + lane1.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane1, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 1,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring0).head, 4);
            ptr::write_volatile(&mut (*tx_ring1).head, 4);
        }

        let mut leases = PacketTxLeaseBatch::new();
        let stats =
            backend.drain_packet_tx_retained_leased_active_hint_lane_into(1, 3, &mut leases);
        let payloads = leases
            .as_slice()
            .iter()
            .map(|frame| unsafe { frame.as_ref() }.data[0])
            .collect::<Vec<_>>();

        assert_eq!(payloads, vec![0x80, 0x81, 0x82]);
        assert_eq!(stats.frames, 3);
        assert_eq!(stats.callback_calls, 0);
        assert_eq!(stats.callback_frames, 0);
        assert_eq!(stats.active_hint_mask_lanes, 1);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 3);
        assert_eq!(unsafe { (*tx_ring0).tail }, 0);
        assert_eq!(unsafe { (*tx_ring1).tail }, 3);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_lane_clears_after_empty_drain() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            for idx in 0..2 {
                let payload = [0xd0 | idx as u8];
                let retained_idx = lane.tx_packet_base_idx + lane.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut leases = PacketTxLeaseBatch::new();
        let stats =
            backend.drain_packet_tx_retained_leased_active_hint_lane_into(0, 2, &mut leases);

        assert_eq!(stats.frames, 2);
        assert_eq!(stats.active_hint_cleared_lanes, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!((*mask_ptr).load(Ordering::Acquire) & 1, 0);
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 1);
        }
    }

    #[test]
    fn test_packet_backend_active_hint_retained_prefix_does_not_release_ring_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let retained_payload = [0xe0u8];
        let ring_payload = [0xe1u8];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let ring_buf_idx = lane.tx_packet_base_idx + 1;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                retained_payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                retained_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: retained_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::copy_nonoverlapping(
                ring_payload.as_ptr(),
                backend.packet_buf(ring_buf_idx),
                ring_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 1),
                NetPacketDesc {
                    buf_idx: ring_buf_idx,
                    len: ring_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut callback_tails = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            for frame in frames {
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(payloads, vec![retained_payload[0], ring_payload[0]]);
        assert_eq!(stats.frames, 2);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
    }

    #[test]
    fn test_packet_backend_active_hint_batches_without_advancing_tail() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let total = PACKET_TX_BORROWED_INLINE_BATCH + 3;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            for idx in 0..total {
                let payload = [idx as u8];
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(buf_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx,
                        len: 1,
                        queue_id: 7,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, total as u32);
        }

        let mut callback_tails = Vec::new();
        let mut batch_lens = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(total, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            batch_lens.push(frames.len());
            for frame in frames {
                assert_eq!(frame.queue_id, 7);
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(
            batch_lens,
            vec![
                PACKET_TX_BORROWED_INLINE_BATCH,
                total - PACKET_TX_BORROWED_INLINE_BATCH
            ]
        );
        assert_eq!(
            callback_tails,
            vec![0, PACKET_TX_BORROWED_INLINE_BATCH as u32]
        );
        assert_eq!(payloads.len(), total);
        for (idx, payload) in payloads.iter().copied().enumerate() {
            assert_eq!(payload, idx as u8);
        }
        assert_eq!(stats.frames, total);
        assert_eq!(stats.bytes, total as u64);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 1);
        assert_eq!(stats.lane_occupancy_16_plus, 1);
        assert_eq!(stats.lane_occupancy_1, 0);
        assert_eq!(stats.ring_tx_buf_frames, total as u64);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, total as u32);
    }

    #[test]
    fn test_packet_backend_borrowed_tx_drain_batches_without_advancing_tail() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let total = PACKET_TX_BORROWED_INLINE_BATCH + 3;

        unsafe {
            for idx in 0..total {
                let payload = idx as u8;
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                ptr::copy_nonoverlapping(&payload, backend.packet_buf(buf_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx,
                        len: 1,
                        flags: 0x40,
                        queue_id: 7,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, total as u32);
        }

        let mut batch_lens = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed(total, |frames| {
            assert_eq!(unsafe { (*tx_ring).tail }, 0);
            batch_lens.push(frames.len());
            for frame in frames {
                assert_eq!(frame.flags, 0x40);
                assert_eq!(frame.queue_id, 7);
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(
            batch_lens,
            vec![
                PACKET_TX_BORROWED_INLINE_BATCH,
                total - PACKET_TX_BORROWED_INLINE_BATCH
            ]
        );
        assert_eq!(payloads.len(), total);
        for (idx, payload) in payloads.iter().copied().enumerate() {
            assert_eq!(payload, idx as u8);
        }
        assert_eq!(stats.frames, total);
        assert_eq!(stats.bytes, total as u64);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.ring_tx_buf_frames, total as u64);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, total as u32);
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
    fn test_packet_queue_pressure_refreshes_rx_busy_since_on_guest_progress() {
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
        assert_eq!(busy.rx_progress_lane_mask, 0);
        assert_eq!(busy.rx_oldest_busy_since_tsc, Some(100));

        let still_busy = backend.packet_queue_pressure_snapshot(150).unwrap();
        assert_eq!(still_busy.rx_progress_lane_mask, 0);
        assert_eq!(still_busy.rx_oldest_busy_since_tsc, Some(100));

        assert!(backend.push_packet_rx(&payload));
        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }
        let progressing = backend.packet_queue_pressure_snapshot(200).unwrap();
        assert_eq!(progressing.rx_occupancy, 1);
        assert_eq!(progressing.rx_progress_lane_mask, 1);
        assert_eq!(progressing.rx_oldest_busy_since_tsc, Some(200));

        let still_progressing = backend.packet_queue_pressure_snapshot(250).unwrap();
        assert_eq!(still_progressing.rx_progress_lane_mask, 0);
        assert_eq!(still_progressing.rx_oldest_busy_since_tsc, Some(200));

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 2);
        }
        let drained = backend.packet_queue_pressure_snapshot(275).unwrap();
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
        assert_eq!(full.tx_progress_lane_mask, 0);
        assert_eq!(full.tx_full_lane_mask, 1);
        assert_eq!(full.tx_oldest_busy_since_tsc, Some(500));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, 1);
        }
        let progressing = backend.packet_queue_pressure_snapshot(550).unwrap();
        assert_eq!(progressing.tx_occupancy, NET_PACKET_LANE_RING_LEN - 2);
        assert_eq!(progressing.tx_progress_lane_mask, 1);
        assert_eq!(progressing.tx_oldest_busy_since_tsc, Some(550));

        let still_progressing = backend.packet_queue_pressure_snapshot(575).unwrap();
        assert_eq!(still_progressing.tx_progress_lane_mask, 0);
        assert_eq!(still_progressing.tx_oldest_busy_since_tsc, Some(550));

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
        assert_eq!(stats.initial_occupancy, 0);
        assert_eq!(stats.final_occupancy, 2);
        assert_eq!(unsafe { (*rx_ring).head }, 2);
        assert_eq!(status.rx_packets, 2);
        assert_eq!(status.rx_bytes, (first.len() + second.len()) as u64);
        assert_eq!(status.rx_ring_high_water, 2);
    }

    #[test]
    fn test_packet_backend_preserves_rx_frame_flags() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [1u8, 2, 3, 4];
        let flags = hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY
            | hyperflux_common::NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY;

        let stats = backend.push_packet_rx_frame_batch_to_lane(
            0,
            [PacketRxFrameRef {
                data: payload.as_slice(),
                flags,
            }],
        );
        let lane = packet_lane(&backend, 0);
        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };

        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(desc.flags, flags);
    }

    #[test]
    fn test_packet_backend_invalid_rx_lane_drops_whole_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];

        let stats = backend.push_packet_rx_batch_to_lane(1, [first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 2);
        assert_eq!(stats.dropped_bytes, (first.len() + second.len()) as u64);
        assert_eq!(status.rx_packets, 0);
        assert_eq!(status.rx_drops, 2);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_packet_backend_invalid_rx_ring_drops_whole_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).size, 3);
        }

        let stats = backend.push_packet_rx_batch([first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 2);
        assert_eq!(stats.dropped_bytes, (first.len() + second.len()) as u64);
        assert_eq!(unsafe { (*rx_ring).head }, 0);
        assert_eq!(status.rx_packets, 0);
        assert_eq!(status.rx_drops, 2);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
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
    fn test_packet_backend_try_push_rx_stops_before_full_without_drop() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, 0);
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        let frame = [1u8, 2, 3, 4];
        let stats = backend.try_push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.consumed_frames, 0);
        assert!(stats.stopped_by_full);
        assert_eq!(status.rx_drops, 0);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_try_push_rx_reports_retry_suffix() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, NET_PACKET_LANE_RING_LEN - 2);
            ptr::write_volatile(&mut (*rx_ring).tail, 0);
        }

        let stats =
            backend.try_push_packet_rx_batch_to_lane(0, [first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(stats.delivered_bytes, first.len() as u64);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.consumed_frames, 1);
        assert!(stats.stopped_by_full);
        assert_eq!(unsafe { (*rx_ring).head }, NET_PACKET_LANE_RING_LEN - 1);
        assert_eq!(status.rx_packets, 1);
        assert_eq!(status.rx_bytes, first.len() as u64);
        assert_eq!(status.rx_drops, 0);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_staged_rx_defers_head_until_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let frame = [1u8, 2, 3, 4];

        let stats = backend.stage_packet_rx_frame_batch_to_lane(0, [frame.as_slice().into()]);
        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 0);

        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(desc.len as usize, frame.len());
        let copied =
            unsafe { core::slice::from_raw_parts(backend.packet_buf(desc.buf_idx), frame.len()) };
        assert_eq!(copied, frame);

        assert!(backend.publish_staged_packet_rx_lane(0));
        assert_eq!(unsafe { (*rx_ring).head }, 1);
        assert!(!backend.publish_staged_packet_rx_lane(0));
    }

    #[test]
    fn test_packet_backend_staged_rx_appends_before_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        let first_stats = backend.stage_packet_rx_frame_batch_to_lane(0, [first.as_slice().into()]);
        let second_stats =
            backend.stage_packet_rx_frame_batch_to_lane(0, [second.as_slice().into()]);

        assert_eq!(first_stats.delivered_frames, 1);
        assert_eq!(second_stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 0);

        assert!(backend.publish_staged_packet_rx_lane(0));
        assert_eq!(unsafe { (*rx_ring).head }, 2);
    }

    #[test]
    fn test_packet_backend_immediate_rx_publish_includes_staged_head() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let staged = [1u8, 2, 3, 4];
        let immediate = [5u8, 6, 7, 8];

        let staged_stats =
            backend.stage_packet_rx_frame_batch_to_lane(0, [staged.as_slice().into()]);
        let immediate_stats = backend.push_packet_rx_batch_to_lane(0, [immediate.as_slice()]);

        assert_eq!(staged_stats.delivered_frames, 1);
        assert_eq!(immediate_stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 2);
        assert!(!backend.publish_staged_packet_rx_lane(0));
    }

    #[test]
    fn test_packet_backend_rx_buffer_lifetime_matches_release_mode() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        assert_eq!(
            backend
                .try_push_packet_rx_batch_to_lane(0, [first.as_slice()])
                .delivered_frames,
            1
        );
        let first_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(first_desc.buf_idx, lane.rx_packet_base_idx);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        assert_eq!(
            backend
                .try_push_packet_rx_batch_to_lane(0, [second.as_slice()])
                .delivered_frames,
            1
        );
        let second_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 1)) };
        assert_ne!(
            second_desc.buf_idx, first_desc.buf_idx,
            "descriptor consumption alone must not make an RX buffer reusable"
        );

        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let release_bitmap = packet_lane_rx_release_bitmap(&backend, 0);
            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
            assert_eq!(status.rx_buffer_release_invalid, 0);

            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
            assert_eq!(status.rx_buffer_release_invalid, 1);
        } else {
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 0);
            assert_eq!(status.rx_buffer_release_invalid, 0);
        }
    }

    #[test]
    fn test_packet_backend_skips_rx_release_scan_when_free_pool_has_capacity() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        let first_stats = backend.try_push_packet_rx_batch_to_lane(0, [first.as_slice()]);
        assert_eq!(first_stats.delivered_frames, 1);
        let first_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let release_bitmap = packet_lane_rx_release_bitmap(&backend, 0);
            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            let second_stats = backend.try_push_packet_rx_batch_to_lane(0, [second.as_slice()]);
            assert_eq!(second_stats.delivered_frames, 1);
            assert_eq!(second_stats.rx_release_scans, 0);
            assert_eq!(second_stats.rx_release_scan_skips, 1);

            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(
                status.rx_buffer_releases, 0,
                "the release bitmap should stay pending while the free pool can satisfy delivery"
            );

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
        }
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
