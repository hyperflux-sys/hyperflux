//! VMM-side network backend for FluxOS VMs.
//!
//! The `NetBackend` reads TX ring buffers from guest physical memory (zero-copy)
//! and manages host-side TCP connections via `std::net`.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{self, SocketAddr, TcpListener, TcpStream};
use std::ptr;

use tracing::debug;

use hyperflux_common::{
    NET_CTRL_PORT, NET_DOORBELL_PORT, NET_MTU, NET_REGION_SIZE, NET_RX_RING_OFFSET,
    NET_TX_RING_OFFSET, NetControlBlock, NetCtrlCmd, NetCtrlStatus, NetError as GuestNetError,
    NetPacketDesc, NetRingHeader, PKT_FLAG_FIN, layout::net_region_base,
};

/// VMM-side network backend.
///
/// Holds host TCP connections and reads/writes to guest ring buffers
/// via the shared physical memory mapping.
pub struct NetBackend {
    /// Host-side TCP connections indexed by conn_id.
    connections: HashMap<u32, TcpStream>,
    /// Connections for which peer EOF has already been published to the guest.
    peer_eof_reported: HashSet<u32>,
    /// Host-side TCP listeners indexed by conn_id.
    listeners: HashMap<u32, TcpListener>,
    /// Next conn_id to assign.
    next_conn_id: u32,
    /// Pointer to the start of guest memory (host virtual address).
    guest_mem_base: *mut u8,
    /// Size of guest memory.
    guest_mem_size: u64,
    /// Base GPA of the net region, computed as `memory_size - NET_REGION_SIZE`.
    net_region_base: u64,
    /// Pending accept: listener conn_id for which accept returned WouldBlock.
    /// VMM retries on each poll_rx iteration until a connection arrives.
    pending_accept: Option<u32>,
    /// Whether networking is enabled (net region fits in guest memory).
    enabled: bool,
}

// Safety: NetBackend is used within a single VMM thread processing vCPU exits.
// The guest_mem_base pointer is valid for the lifetime of the VM.
unsafe impl Send for NetBackend {}

impl NetBackend {
    /// Create a new net backend.
    ///
    /// # Arguments
    /// - `guest_mem_base`: Host virtual address of the start of guest physical memory.
    /// - `guest_mem_size`: Size of guest physical memory.
    pub fn new(guest_mem_base: *mut u8, guest_mem_size: u64) -> Self {
        // Guard against underflow: guest_mem_size=0 is used for dummy placeholders
        // (e.g., when moving NetBackend into a thread scope via std::mem::replace).
        let nrb = if guest_mem_size >= NET_REGION_SIZE {
            net_region_base(guest_mem_size)
        } else {
            0
        };
        let enabled = guest_mem_size >= NET_REGION_SIZE;
        Self {
            connections: HashMap::new(),
            peer_eof_reported: HashSet::new(),
            listeners: HashMap::new(),
            next_conn_id: 1,
            guest_mem_base,
            guest_mem_size,
            net_region_base: nrb,
            pending_accept: None,
            enabled,
        }
    }

    /// Allocate the next connection ID, panicking on overflow.
    fn alloc_conn_id(&mut self) -> u32 {
        let id = self.next_conn_id;
        self.next_conn_id = self
            .next_conn_id
            .checked_add(1)
            .expect("conn_id overflow: exhausted 2^32 connection IDs");
        id
    }

    /// Get a mutable pointer into guest memory at the given GPA offset.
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

    /// Get the TX ring header.
    #[inline]
    fn tx_ring(&self) -> *mut NetRingHeader {
        self.guest_ptr(self.net_region_base + NET_TX_RING_OFFSET)
    }

    /// Get the RX ring header.
    #[inline]
    fn rx_ring(&self) -> *mut NetRingHeader {
        self.guest_ptr(self.net_region_base + NET_RX_RING_OFFSET)
    }

    /// Get the control block.
    #[inline]
    fn ctrl_block(&self) -> *mut NetControlBlock {
        self.guest_ptr(self.net_region_base)
    }

    /// Get a TX ring slot.
    #[inline]
    fn tx_slot(&self, index: u32) -> *mut NetPacketDesc {
        let base_gpa = self.net_region_base
            + NET_TX_RING_OFFSET
            + core::mem::size_of::<NetRingHeader>() as u64;
        let offset = (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64;
        self.guest_ptr(base_gpa + offset)
    }

    /// Get an RX ring slot.
    #[inline]
    #[allow(dead_code)] // Used by future poll_rx optimizations; currently inlined.
    fn rx_slot(&self, index: u32) -> *mut NetPacketDesc {
        let base_gpa = self.net_region_base
            + NET_RX_RING_OFFSET
            + core::mem::size_of::<NetRingHeader>() as u64;
        let offset = (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64;
        self.guest_ptr(base_gpa + offset)
    }

    /// Poll the TX ring for outbound packets and send them via host sockets.
    ///
    /// Called on each vCPU iteration and on doorbell VMExits.
    /// Reads directly from guest physical memory (zero-copy).
    pub fn poll_tx(&mut self) {
        if !self.enabled {
            return;
        }
        let ring = self.tx_ring();
        loop {
            // Use volatile reads — guest may update head concurrently.
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };

            if head == tail {
                break; // Ring empty
            }

            // Acquire fence: ensure we see all data the guest wrote before
            // it published head.
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);

            let slot = self.tx_slot(tail);
            let conn_id = unsafe { ptr::read_volatile(&(*slot).conn_id) };
            let raw_len = unsafe { ptr::read_volatile(&(*slot).len) } as usize;
            let flags = unsafe { ptr::read_volatile(&(*slot).flags) };

            // Clamp len to MTU — a buggy/malicious guest could write len > MTU,
            // causing an out-of-bounds read past the slot's inline data buffer.
            let len = raw_len.min(NET_MTU);

            if flags & PKT_FLAG_FIN != 0 {
                // Connection close
                debug!(conn_id, "TX: FIN received, closing connection");
                if let Some(stream) = self.connections.remove(&conn_id) {
                    self.peer_eof_reported.remove(&conn_id);
                    let _ = stream.shutdown(net::Shutdown::Both);
                }
            } else if len > 0 {
                // Data packet
                if let Some(stream) = self.connections.get_mut(&conn_id) {
                    let data =
                        unsafe { core::slice::from_raw_parts(&(*slot).data as *const u8, len) };
                    match stream.write_all(data) {
                        Ok(()) => {
                            debug!(conn_id, len, "TX: sent data");
                        }
                        Err(e) => {
                            debug!(conn_id, error = %e, "TX: send error, dropping connection");
                            self.connections.remove(&conn_id);
                            self.peer_eof_reported.remove(&conn_id);
                        }
                    }
                } else {
                    debug!(conn_id, "TX: unknown conn_id, dropping packet");
                }
            }

            // Advance tail (consume the slot) — volatile write so guest sees it.
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            if size == 0 {
                break; // Ring not initialized
            }
            let next_tail = (tail + 1) & (size - 1);
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, next_tail);
            }
        }
    }

    /// Poll host sockets for inbound data and enqueue to the RX ring.
    ///
    /// Writes directly into guest physical memory (zero-copy).
    pub fn poll_rx(&mut self) {
        if !self.enabled {
            return;
        }
        // Pre-compute ring and slot pointers before borrowing self.connections.
        let ring = self.rx_ring();
        let guest_mem_base = self.guest_mem_base;
        let guest_mem_size = self.guest_mem_size;

        // Collect conn_ids to avoid borrow issues
        let conn_ids: Vec<u32> = self.connections.keys().copied().collect();

        for conn_id in conn_ids {
            if self.peer_eof_reported.contains(&conn_id) {
                continue;
            }

            // Volatile reads — guest may update tail concurrently.
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };

            // Ring not yet initialized by guest
            if size == 0 {
                break;
            }

            let next_head = (head + 1) & (size - 1);

            if next_head == tail {
                break; // RX ring full
            }

            if let Some(stream) = self.connections.get_mut(&conn_id) {
                // Compute slot pointer directly without going through self
                let base_gpa = self.net_region_base
                    + NET_RX_RING_OFFSET
                    + core::mem::size_of::<NetRingHeader>() as u64;
                let slot_gpa =
                    base_gpa + (head as u64) * core::mem::size_of::<NetPacketDesc>() as u64;
                assert!(slot_gpa + core::mem::size_of::<NetPacketDesc>() as u64 <= guest_mem_size);
                let slot = unsafe { guest_mem_base.add(slot_gpa as usize) as *mut NetPacketDesc };

                let buf = unsafe {
                    core::slice::from_raw_parts_mut(
                        &mut (*slot).data as *mut [u8; NET_MTU] as *mut u8,
                        NET_MTU,
                    )
                };

                match stream.read(buf) {
                    Ok(0) => {
                        // EOF — send FIN to guest
                        debug!(conn_id, "RX: EOF, sending FIN");
                        unsafe {
                            ptr::write_volatile(&mut (*slot).conn_id, conn_id);
                            ptr::write_volatile(&mut (*slot).len, 0);
                            ptr::write_volatile(&mut (*slot).flags, PKT_FLAG_FIN);
                            // Release fence: ensure slot data is visible before head.
                            std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                            ptr::write_volatile(&mut (*ring).head, next_head);
                        }
                        self.peer_eof_reported.insert(conn_id);
                    }
                    Ok(n) => {
                        debug!(conn_id, n, "RX: received data");
                        unsafe {
                            ptr::write_volatile(&mut (*slot).conn_id, conn_id);
                            ptr::write_volatile(&mut (*slot).len, n as u16);
                            ptr::write_volatile(&mut (*slot).flags, 0);
                            std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                            ptr::write_volatile(&mut (*ring).head, next_head);
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        // No data available — skip
                    }
                    Err(e) => {
                        debug!(conn_id, error = %e, "RX: read error");
                    }
                }
            }
        }

        // Retry pending accept — if a previous Accept command returned WouldBlock,
        // the guest is spinning in issue_ctrl_command() with status=Pending.
        // We retry here so the guest doesn't need to re-issue the VMExit.
        if let Some(listen_id) = self.pending_accept {
            if let Some(listener) = self.listeners.get(&listen_id) {
                match listener.accept() {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nonblocking(true);
                        let conn_id = self.alloc_conn_id();
                        self.connections.insert(conn_id, stream);
                        debug!(conn_id, %peer_addr, "Accepted connection (from pending)");

                        let block = self.ctrl_block();
                        unsafe {
                            ptr::write_volatile(&mut (*block).result_conn_id, conn_id);
                            ptr::write_volatile(
                                &mut (*block).error_code,
                                GuestNetError::Success as u32,
                            );
                            ptr::write_volatile(
                                &mut (*block).status,
                                NetCtrlStatus::Complete as u8,
                            );
                        }
                        self.pending_accept = None;
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        // Still no connection — keep pending.
                    }
                    Err(e) => {
                        debug!(error = %e, "Pending accept failed");
                        let block = self.ctrl_block();
                        unsafe {
                            ptr::write_volatile(
                                &mut (*block).error_code,
                                GuestNetError::Internal as u32,
                            );
                            ptr::write_volatile(&mut (*block).status, NetCtrlStatus::Error as u8);
                        }
                        self.pending_accept = None;
                    }
                }
            } else {
                // Listener was closed while accept was pending
                self.pending_accept = None;
            }
        }
    }

    /// Handle a control command from the guest.
    ///
    /// Called when the guest writes to `NET_CTRL_PORT`.
    pub fn handle_control(&mut self) {
        let block = self.ctrl_block();
        let cmd = unsafe { NetCtrlCmd::from((*block).cmd) };

        debug!(?cmd, "Net control command");

        match cmd {
            NetCtrlCmd::Connect => {
                let ip = unsafe { ptr::read_volatile(&(*block).remote_ip) };
                let port = unsafe { ptr::read_volatile(&(*block).remote_port) };
                let addr = SocketAddr::from((
                    [
                        ((ip >> 24) & 0xFF) as u8,
                        ((ip >> 16) & 0xFF) as u8,
                        ((ip >> 8) & 0xFF) as u8,
                        (ip & 0xFF) as u8,
                    ],
                    port,
                ));

                debug!(%addr, "Connecting to host");
                match TcpStream::connect(addr) {
                    Ok(stream) => {
                        let _ = stream.set_nonblocking(true);
                        let conn_id = self.alloc_conn_id();
                        self.connections.insert(conn_id, stream);
                        debug!(conn_id, %addr, "Connected");
                        unsafe {
                            (*block).result_conn_id = conn_id;
                            (*block).error_code = GuestNetError::Success as u32;
                            (*block).status = NetCtrlStatus::Complete as u8;
                        }
                    }
                    Err(e) => {
                        debug!(error = %e, "Connect failed");
                        unsafe {
                            (*block).error_code = GuestNetError::ConnectionRefused as u32;
                            (*block).status = NetCtrlStatus::Error as u8;
                        }
                    }
                }
            }
            NetCtrlCmd::Bind => {
                let port = unsafe { ptr::read_volatile(&(*block).local_port) };
                let addr: SocketAddr = ([0, 0, 0, 0], port).into();

                debug!(%addr, "Binding");
                match TcpListener::bind(addr) {
                    Ok(listener) => {
                        let _ = listener.set_nonblocking(true);
                        let conn_id = self.alloc_conn_id();
                        self.listeners.insert(conn_id, listener);
                        debug!(conn_id, "Bound");
                        unsafe {
                            (*block).result_conn_id = conn_id;
                            (*block).error_code = GuestNetError::Success as u32;
                            (*block).status = NetCtrlStatus::Complete as u8;
                        }
                    }
                    Err(e) => {
                        debug!(error = %e, "Bind failed");
                        unsafe {
                            (*block).error_code = GuestNetError::AddrInUse as u32;
                            (*block).status = NetCtrlStatus::Error as u8;
                        }
                    }
                }
            }
            NetCtrlCmd::Listen => {
                // In std::net, bind + listen are combined in TcpListener::bind.
                // We just return success since bind already started listening.
                let conn_id = unsafe { ptr::read_volatile(&(*block).conn_id) };
                if self.listeners.contains_key(&conn_id) {
                    unsafe {
                        (*block).result_conn_id = conn_id;
                        (*block).error_code = GuestNetError::Success as u32;
                        (*block).status = NetCtrlStatus::Complete as u8;
                    }
                } else {
                    unsafe {
                        (*block).error_code = GuestNetError::BadConnId as u32;
                        (*block).status = NetCtrlStatus::Error as u8;
                    }
                }
            }
            NetCtrlCmd::Accept => {
                let listen_id = unsafe { ptr::read_volatile(&(*block).conn_id) };
                if let Some(listener) = self.listeners.get(&listen_id) {
                    // Keep listener non-blocking — if no connection is pending,
                    // return without setting status. The guest's
                    // issue_ctrl_command() loop will yield and re-issue the
                    // control VMExit, avoiding freezing the vCPU run loop.
                    let _ = listener.set_nonblocking(true);
                    match listener.accept() {
                        Ok((stream, peer_addr)) => {
                            let _ = stream.set_nonblocking(true);
                            let conn_id = self.alloc_conn_id();
                            self.connections.insert(conn_id, stream);
                            debug!(conn_id, %peer_addr, "Accepted connection");
                            unsafe {
                                ptr::write_volatile(&mut (*block).result_conn_id, conn_id);
                                ptr::write_volatile(
                                    &mut (*block).error_code,
                                    GuestNetError::Success as u32,
                                );
                                ptr::write_volatile(
                                    &mut (*block).status,
                                    NetCtrlStatus::Complete as u8,
                                );
                            }
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            // No pending connection — leave status as Pending.
                            // VMM will retry via poll_rx's pending_accept logic.
                            self.pending_accept = Some(listen_id);
                            debug!("Accept: no pending connection, will retry in poll_rx");
                        }
                        Err(e) => {
                            debug!(error = %e, "Accept failed");
                            unsafe {
                                ptr::write_volatile(
                                    &mut (*block).error_code,
                                    GuestNetError::Internal as u32,
                                );
                                ptr::write_volatile(
                                    &mut (*block).status,
                                    NetCtrlStatus::Error as u8,
                                );
                            }
                        }
                    }
                } else {
                    unsafe {
                        ptr::write_volatile(
                            &mut (*block).error_code,
                            GuestNetError::BadConnId as u32,
                        );
                        ptr::write_volatile(&mut (*block).status, NetCtrlStatus::Error as u8);
                    }
                }
            }
            NetCtrlCmd::Close => {
                let conn_id = unsafe { ptr::read_volatile(&(*block).conn_id) };
                let removed_conn = self.connections.remove(&conn_id);
                let removed_listener = self.listeners.remove(&conn_id);

                // Clear pending accept if we're closing the listener
                if removed_listener.is_some() {
                    if self.pending_accept == Some(conn_id) {
                        self.pending_accept = None;
                    }
                }

                if removed_conn.is_some() || removed_listener.is_some() {
                    self.peer_eof_reported.remove(&conn_id);
                    debug!(conn_id, "Closed");
                    unsafe {
                        (*block).error_code = GuestNetError::Success as u32;
                        (*block).status = NetCtrlStatus::Complete as u8;
                    }
                } else {
                    unsafe {
                        (*block).error_code = GuestNetError::BadConnId as u32;
                        (*block).status = NetCtrlStatus::Error as u8;
                    }
                }
            }
            NetCtrlCmd::Shutdown => {
                let conn_id = unsafe { ptr::read_volatile(&(*block).conn_id) };
                let how = unsafe { ptr::read_volatile(&(*block).shutdown_how) };
                let shutdown = match how {
                    0 => net::Shutdown::Read,
                    1 => net::Shutdown::Write,
                    _ => net::Shutdown::Both,
                };
                if let Some(stream) = self.connections.get(&conn_id) {
                    let _ = stream.shutdown(shutdown);
                    unsafe {
                        (*block).error_code = GuestNetError::Success as u32;
                        (*block).status = NetCtrlStatus::Complete as u8;
                    }
                } else {
                    unsafe {
                        (*block).error_code = GuestNetError::BadConnId as u32;
                        (*block).status = NetCtrlStatus::Error as u8;
                    }
                }
            }
            NetCtrlCmd::None => {}
        }
    }

    /// Check if I/O port should be handled by the net backend.
    #[inline]
    pub fn handles_port(port: u16) -> bool {
        port == NET_DOORBELL_PORT || port == NET_CTRL_PORT
    }

    /// Handle an I/O port write from the guest.
    pub fn handle_io_out(&mut self, port: u16, _data: &[u8]) {
        if !self.enabled {
            return;
        }
        match port {
            NET_DOORBELL_PORT => {
                // Guest is signaling that TX ring has data
                self.poll_tx();
            }
            NET_CTRL_PORT => {
                // Guest has a control command
                self.handle_control();
            }
            _ => {}
        }
    }

    /// Return the number of active connections.
    pub fn active_connections(&self) -> usize {
        self.connections.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::{NET_REGION_BASE, NET_REGION_SIZE, NET_RING_SLOTS};

    /// Allocate test memory with 64-byte alignment (matching cache-line-aligned
    /// structs like NetRingHeader and NetControlBlock).
    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new() -> Self {
            let mem_size = (NET_REGION_BASE + NET_REGION_SIZE) as usize;
            let layout = std::alloc::Layout::from_size_align(mem_size, 64).unwrap();
            let ptr = unsafe {
                let p = std::alloc::alloc_zeroed(layout);
                assert!(!p.is_null(), "aligned allocation failed");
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

    fn init_rings(ptr: *mut u8) {
        let tx_ring_ptr = unsafe {
            ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader
        };
        let rx_ring_ptr = unsafe {
            ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *mut NetRingHeader
        };
        unsafe {
            *tx_ring_ptr = NetRingHeader::new(NET_RING_SLOTS);
            *rx_ring_ptr = NetRingHeader::new(NET_RING_SLOTS);
        }
    }

    #[test]
    fn test_net_backend_creation() {
        let mut mem = AlignedMem::new();
        let backend = NetBackend::new(mem.as_mut_ptr(), mem.len() as u64);
        assert_eq!(backend.active_connections(), 0);
    }

    #[test]
    fn test_handles_port() {
        assert!(NetBackend::handles_port(NET_DOORBELL_PORT));
        assert!(NetBackend::handles_port(NET_CTRL_PORT));
        assert!(!NetBackend::handles_port(0x3f8));
        assert!(!NetBackend::handles_port(0x510));
    }

    #[test]
    fn test_poll_tx_empty_ring() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);
        backend.poll_tx();
    }

    #[test]
    fn test_poll_rx_empty_ring() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);
        backend.poll_rx();
    }

    #[test]
    fn test_control_close_bad_conn_id() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Close as u8;
        block.conn_id = 999;
        block.status = NetCtrlStatus::Pending as u8;

        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Error);
        assert_eq!(
            GuestNetError::from(block.error_code),
            GuestNetError::BadConnId
        );
    }

    #[test]
    fn test_control_connect_loopback() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;

        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);
        assert!(block.result_conn_id > 0);
        assert_eq!(backend.active_connections(), 1);
    }

    #[test]
    fn test_tx_ring_send_data() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;

        let (mut accepted, _) = listener.accept().unwrap();

        // Write packet to TX ring
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slot_offset =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &mut *(ptr.add(slot_offset) as *mut NetPacketDesc) };

        let msg = b"Hello from VMM test!";
        slot.conn_id = conn_id;
        slot.len = msg.len() as u16;
        slot.flags = 0;
        slot.data[..msg.len()].copy_from_slice(msg);
        tx_ring.head = 1;

        // Poll TX — zero-copy read from shared memory
        backend.poll_tx();

        // Verify data arrived
        let mut buf = [0u8; 64];
        let n = accepted.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], msg);
    }

    // ── RX data path tests ──────────────────────────────────

    #[test]
    fn test_rx_ring_receive_data() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect via control block
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);
        let conn_id = block.result_conn_id;

        let (mut accepted, _) = listener.accept().unwrap();

        // Write data from host side
        let msg = b"Hello from host";
        accepted.write_all(msg).unwrap();
        accepted.flush().unwrap();

        // Small delay to ensure data arrives on the non-blocking socket
        std::thread::sleep(std::time::Duration::from_millis(50));

        // Poll RX — should enqueue data into RX ring
        backend.poll_rx();

        // Verify RX ring header
        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(rx_ring.head, 1, "RX ring head should advance to 1");

        // Verify slot contents
        let slot_offset =
            (NET_REGION_BASE + NET_RX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &*(ptr.add(slot_offset) as *const NetPacketDesc) };
        assert_eq!(slot.conn_id, conn_id);
        assert_eq!(slot.len as usize, msg.len());
        assert_eq!(slot.flags, 0);
        assert_eq!(&slot.data[..msg.len()], msg);
    }

    #[test]
    fn test_rx_ring_multiple_packets() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;

        let (mut accepted, _) = listener.accept().unwrap();

        // Write first chunk
        let msg1 = b"chunk-one";
        accepted.write_all(msg1).unwrap();
        accepted.flush().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));

        backend.poll_rx();

        // Write second chunk
        let msg2 = b"chunk-two";
        accepted.write_all(msg2).unwrap();
        accepted.flush().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));

        backend.poll_rx();

        // Verify head advanced to 2
        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(
            rx_ring.head, 2,
            "RX ring head should be 2 after two packets"
        );

        // Verify slot 0
        let slot0_offset =
            (NET_REGION_BASE + NET_RX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot0 = unsafe { &*(ptr.add(slot0_offset) as *const NetPacketDesc) };
        assert_eq!(slot0.conn_id, conn_id);
        assert_eq!(&slot0.data[..msg1.len()], msg1);

        // Verify slot 1
        let slot1_offset = slot0_offset + core::mem::size_of::<NetPacketDesc>();
        let slot1 = unsafe { &*(ptr.add(slot1_offset) as *const NetPacketDesc) };
        assert_eq!(slot1.conn_id, conn_id);
        assert_eq!(&slot1.data[..msg2.len()], msg2);
    }

    // ── FIN handling tests ──────────────────────────────────

    #[test]
    fn test_tx_fin_closes_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;
        assert_eq!(backend.active_connections(), 1);

        let (_accepted, _) = listener.accept().unwrap();

        // Write FIN to TX ring
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slot_offset =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &mut *(ptr.add(slot_offset) as *mut NetPacketDesc) };
        slot.conn_id = conn_id;
        slot.len = 0;
        slot.flags = PKT_FLAG_FIN;
        tx_ring.head = 1;

        backend.poll_tx();

        assert_eq!(
            backend.active_connections(),
            0,
            "FIN should remove connection"
        );
    }

    #[test]
    fn test_rx_fin_on_eof() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;

        let (accepted, _) = listener.accept().unwrap();
        // Drop the accepted stream to trigger EOF
        drop(accepted);
        std::thread::sleep(std::time::Duration::from_millis(50));

        backend.poll_rx();

        // Verify RX ring has a FIN packet
        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(rx_ring.head, 1, "RX ring head should advance for FIN");

        let slot_offset =
            (NET_REGION_BASE + NET_RX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &*(ptr.add(slot_offset) as *const NetPacketDesc) };
        assert_eq!(slot.conn_id, conn_id);
        assert_eq!(slot.len, 0, "FIN packet should have len=0");
        assert_ne!(slot.flags & PKT_FLAG_FIN, 0, "FIN flag should be set");
    }

    #[test]
    fn test_rx_fin_on_eof_only_enqueues_once() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        let (accepted, _) = listener.accept().unwrap();
        drop(accepted);
        std::thread::sleep(std::time::Duration::from_millis(50));

        backend.poll_rx();
        backend.poll_rx();

        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(
            rx_ring.head, 1,
            "EOF should enqueue a single FIN packet even if poll_rx is called again"
        );
    }

    // ── Control command tests ───────────────────────────────

    #[test]
    fn test_control_bind_listen_accept() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };

        // Bind on a random port
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Bind as u8;
        block.local_port = 0; // OS assigns port
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);
        let bind_id = block.result_conn_id;
        assert!(bind_id > 0);

        // Listen
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Listen as u8;
        block.conn_id = bind_id;
        block.backlog = 5;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);

        // Connect a client from host side to trigger accept
        // We need the actual port — retrieve it from the listener
        // Since the backend stores listeners by conn_id, we need to use accept.
        // First, connect a real TCP client.
        // We bound port 0, so we need to figure out the port from the listener...
        // Unfortunately there's no public API to get the port.
        // Instead, let's bind a specific port.
        // Restart with a known port.
        let mut mem2 = AlignedMem::new();
        let ptr2 = mem2.as_mut_ptr();
        init_rings(ptr2);
        let mut backend2 = NetBackend::new(ptr2, mem2.len() as u64);
        let block2 = unsafe { &mut *(ptr2.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };

        // Find a free port first
        let tmp_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = tmp_listener.local_addr().unwrap().port();
        drop(tmp_listener);

        // Bind
        *block2 = NetControlBlock::new();
        block2.cmd = NetCtrlCmd::Bind as u8;
        block2.local_port = port;
        block2.status = NetCtrlStatus::Pending as u8;
        backend2.handle_control();
        assert_eq!(
            NetCtrlStatus::from(block2.status),
            NetCtrlStatus::Complete,
            "Bind should succeed"
        );
        let bind_id2 = block2.result_conn_id;

        // Listen
        *block2 = NetControlBlock::new();
        block2.cmd = NetCtrlCmd::Listen as u8;
        block2.conn_id = bind_id2;
        block2.status = NetCtrlStatus::Pending as u8;
        backend2.handle_control();
        assert_eq!(
            NetCtrlStatus::from(block2.status),
            NetCtrlStatus::Complete,
            "Listen should succeed"
        );

        // Connect a client from host side
        let _client = std::net::TcpStream::connect(format!("127.0.0.1:{port}")).unwrap();

        // Accept
        *block2 = NetControlBlock::new();
        block2.cmd = NetCtrlCmd::Accept as u8;
        block2.conn_id = bind_id2;
        block2.status = NetCtrlStatus::Pending as u8;
        backend2.handle_control();
        assert_eq!(
            NetCtrlStatus::from(block2.status),
            NetCtrlStatus::Complete,
            "Accept should succeed"
        );
        assert!(
            block2.result_conn_id > 0,
            "Accepted conn should have valid ID"
        );
        assert_eq!(backend2.active_connections(), 1);
    }

    #[test]
    fn test_control_listen_bad_conn_id() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Listen as u8;
        block.conn_id = 999;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Error);
        assert_eq!(
            GuestNetError::from(block.error_code),
            GuestNetError::BadConnId
        );
    }

    #[test]
    fn test_control_accept_bad_conn_id() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Accept as u8;
        block.conn_id = 999;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Error);
        assert_eq!(
            GuestNetError::from(block.error_code),
            GuestNetError::BadConnId
        );
    }

    #[test]
    fn test_control_shutdown() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;
        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);

        // Shutdown (Both)
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Shutdown as u8;
        block.conn_id = conn_id;
        block.shutdown_how = 2; // Both
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);
    }

    #[test]
    fn test_control_shutdown_bad_conn_id() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Shutdown as u8;
        block.conn_id = 999;
        block.shutdown_how = 2;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Error);
        assert_eq!(
            GuestNetError::from(block.error_code),
            GuestNetError::BadConnId
        );
    }

    #[test]
    fn test_control_close_listener() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };

        // Bind
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Bind as u8;
        block.local_port = 0;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        assert_eq!(NetCtrlStatus::from(block.status), NetCtrlStatus::Complete);
        let bind_id = block.result_conn_id;

        // Close listener
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Close as u8;
        block.conn_id = bind_id;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        assert_eq!(
            NetCtrlStatus::from(block.status),
            NetCtrlStatus::Complete,
            "Closing listener should succeed"
        );
    }

    // ── Edge case & error path tests ────────────────────────

    #[test]
    fn test_tx_len_clamped_to_mtu() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;

        let (mut accepted, _) = listener.accept().unwrap();

        // Write packet with len > NET_MTU (malicious)
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slot_offset =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &mut *(ptr.add(slot_offset) as *mut NetPacketDesc) };

        // Fill data buffer with a known pattern
        slot.data.fill(0xAB);
        slot.conn_id = conn_id;
        slot.len = (NET_MTU + 500) as u16; // bogus len
        slot.flags = 0;
        tx_ring.head = 1;

        backend.poll_tx();

        // Read from host — should receive exactly NET_MTU bytes, not the bogus length
        accepted
            .set_read_timeout(Some(std::time::Duration::from_secs(1)))
            .unwrap();
        let mut buf = vec![0u8; NET_MTU + 1000];
        let n = accepted.read(&mut buf).unwrap();
        assert_eq!(n, NET_MTU, "Should clamp to NET_MTU");
    }

    #[test]
    fn test_tx_ring_full() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;

        let (mut accepted, _) = listener.accept().unwrap();

        // Fill ring with NET_RING_SLOTS - 1 entries (max before full)
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slots_base =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();

        let num_packets = (NET_RING_SLOTS - 1) as u32;
        for i in 0..num_packets {
            let slot = unsafe {
                &mut *(ptr.add(slots_base + (i as usize) * core::mem::size_of::<NetPacketDesc>())
                    as *mut NetPacketDesc)
            };
            let tag = format!("pkt-{i:02}");
            slot.conn_id = conn_id;
            slot.len = tag.len() as u16;
            slot.flags = 0;
            slot.data[..tag.len()].copy_from_slice(tag.as_bytes());
        }
        tx_ring.head = num_packets;

        backend.poll_tx();

        // Verify all packets arrived on host
        accepted
            .set_read_timeout(Some(std::time::Duration::from_secs(1)))
            .unwrap();
        let mut total_buf = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match accepted.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => total_buf.extend_from_slice(&buf[..n]),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut => break,
                Err(e) => panic!("read error: {e}"),
            }
        }
        // Verify at least some data arrived (exact verification depends on TCP buffering)
        assert!(
            !total_buf.is_empty(),
            "Should have received data from full ring"
        );
        assert!(
            total_buf.len() >= num_packets as usize * 6,
            "Expected at least {} bytes, got {}",
            num_packets * 6,
            total_buf.len()
        );
    }

    #[test]
    fn test_tx_multi_connection() {
        let listener1 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port1 = listener1.local_addr().unwrap().port();
        let listener2 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port2 = listener2.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };

        // Connect #1
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port1;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id1 = block.result_conn_id;

        // Connect #2
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port2;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id2 = block.result_conn_id;
        assert_eq!(backend.active_connections(), 2);

        let (mut accepted1, _) = listener1.accept().unwrap();
        let (mut accepted2, _) = listener2.accept().unwrap();

        // Write two TX packets with different conn_ids
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slots_base =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();

        let msg1 = b"for-conn-1";
        let slot0 = unsafe { &mut *(ptr.add(slots_base) as *mut NetPacketDesc) };
        slot0.conn_id = conn_id1;
        slot0.len = msg1.len() as u16;
        slot0.flags = 0;
        slot0.data[..msg1.len()].copy_from_slice(msg1);

        let msg2 = b"for-conn-2";
        let slot1 = unsafe {
            &mut *(ptr.add(slots_base + core::mem::size_of::<NetPacketDesc>())
                as *mut NetPacketDesc)
        };
        slot1.conn_id = conn_id2;
        slot1.len = msg2.len() as u16;
        slot1.flags = 0;
        slot1.data[..msg2.len()].copy_from_slice(msg2);

        tx_ring.head = 2;
        backend.poll_tx();

        // Verify each socket received its own data
        let mut buf1 = [0u8; 64];
        let n1 = accepted1.read(&mut buf1).unwrap();
        assert_eq!(&buf1[..n1], msg1);

        let mut buf2 = [0u8; 64];
        let n2 = accepted2.read(&mut buf2).unwrap();
        assert_eq!(&buf2[..n2], msg2);
    }

    #[test]
    fn test_tx_send_error_drops_connection() {
        use std::os::unix::io::AsRawFd;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();
        let conn_id = block.result_conn_id;
        assert_eq!(backend.active_connections(), 1);

        let (accepted, _) = listener.accept().unwrap();

        // Set SO_LINGER(0) to force RST on close instead of FIN
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        unsafe {
            libc::setsockopt(
                accepted.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                &linger as *const _ as *const libc::c_void,
                core::mem::size_of::<libc::linger>() as libc::socklen_t,
            );
        }
        drop(accepted);
        drop(listener);
        // Wait for the RST to propagate
        std::thread::sleep(std::time::Duration::from_millis(200));

        // Send multiple rounds of large writes to trigger the error
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slot_offset =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();

        for attempt in 0..10 {
            if backend.active_connections() == 0 {
                break;
            }

            let slot = unsafe { &mut *(ptr.add(slot_offset) as *mut NetPacketDesc) };
            slot.conn_id = conn_id;
            slot.len = NET_MTU as u16;
            slot.flags = 0;
            slot.data.fill(0xDD);
            tx_ring.head = tx_ring.tail.wrapping_add(1) & (tx_ring.size - 1);

            backend.poll_tx();

            if attempt < 9 {
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
        }

        assert_eq!(
            backend.active_connections(),
            0,
            "Send error should eventually drop connection"
        );
    }

    #[test]
    fn test_rx_ring_full_stops_enqueue() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Connect
        let block = unsafe { &mut *(ptr.add(NET_REGION_BASE as usize) as *mut NetControlBlock) };
        *block = NetControlBlock::new();
        block.cmd = NetCtrlCmd::Connect as u8;
        block.remote_ip = 0x7F000001;
        block.remote_port = port;
        block.status = NetCtrlStatus::Pending as u8;
        backend.handle_control();

        let (mut accepted, _) = listener.accept().unwrap();

        // Simulate RX ring full: set head such that next_head == tail
        // With size=16 and tail=0, head=15 means next_head=(15+1)&15=0==tail → full
        let rx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        rx_ring.head = (NET_RING_SLOTS - 1) as u32;

        // Send data from host
        accepted.write_all(b"should not be enqueued").unwrap();
        accepted.flush().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));

        backend.poll_rx();

        // Head should not have changed (ring full)
        let rx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_RX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(
            rx_ring.head,
            (NET_RING_SLOTS - 1) as u32,
            "Head should not advance when ring is full"
        );
    }

    #[test]
    fn test_poll_tx_unknown_conn_id() {
        let mut mem = AlignedMem::new();
        let ptr = mem.as_mut_ptr();
        init_rings(ptr);
        let mut backend = NetBackend::new(ptr, mem.len() as u64);

        // Write packet with unknown conn_id (no active connections)
        let tx_ring = unsafe {
            &mut *(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *mut NetRingHeader)
        };
        let slot_offset =
            (NET_REGION_BASE + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
        let slot = unsafe { &mut *(ptr.add(slot_offset) as *mut NetPacketDesc) };
        slot.conn_id = 999;
        slot.len = 10;
        slot.flags = 0;
        slot.data[..10].fill(0xCC);
        tx_ring.head = 1;

        // Should not panic — packet is silently dropped
        backend.poll_tx();

        // Tail should have advanced (slot consumed)
        let tx_ring = unsafe {
            &*(ptr.add((NET_REGION_BASE + NET_TX_RING_OFFSET) as usize) as *const NetRingHeader)
        };
        assert_eq!(
            tx_ring.tail, 1,
            "Tail should advance even for unknown conn_id"
        );
    }
}
