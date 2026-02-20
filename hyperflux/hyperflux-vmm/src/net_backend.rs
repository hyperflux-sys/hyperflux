//! VMM-side network backend for FluxOS VMs.
//!
//! The `NetBackend` reads TX ring buffers from guest physical memory (zero-copy)
//! and manages host-side TCP connections via `std::net`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{self, SocketAddr, TcpListener, TcpStream};
use std::ptr;

use tracing::debug;

use hyperflux_common::{
    NET_CTRL_PORT, NET_DOORBELL_PORT, NET_MTU, NET_REGION_BASE, NET_RX_RING_OFFSET,
    NET_TX_RING_OFFSET, NetControlBlock, NetCtrlCmd, NetCtrlStatus, NetError as GuestNetError,
    NetPacketDesc, NetRingHeader, PKT_FLAG_FIN,
};

/// VMM-side network backend.
///
/// Holds host TCP connections and reads/writes to guest ring buffers
/// via the shared physical memory mapping.
pub struct NetBackend {
    /// Host-side TCP connections indexed by conn_id.
    connections: HashMap<u32, TcpStream>,
    /// Host-side TCP listeners indexed by conn_id.
    listeners: HashMap<u32, TcpListener>,
    /// Next conn_id to assign.
    next_conn_id: u32,
    /// Pointer to the start of guest memory (host virtual address).
    guest_mem_base: *mut u8,
    /// Size of guest memory.
    guest_mem_size: u64,
    /// Pending accept: listener conn_id for which accept returned WouldBlock.
    /// VMM retries on each poll_rx iteration until a connection arrives.
    pending_accept: Option<u32>,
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
        Self {
            connections: HashMap::new(),
            listeners: HashMap::new(),
            next_conn_id: 1,
            guest_mem_base,
            guest_mem_size,
            pending_accept: None,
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
        self.guest_ptr(NET_REGION_BASE + NET_TX_RING_OFFSET)
    }

    /// Get the RX ring header.
    #[inline]
    fn rx_ring(&self) -> *mut NetRingHeader {
        self.guest_ptr(NET_REGION_BASE + NET_RX_RING_OFFSET)
    }

    /// Get the control block.
    #[inline]
    fn ctrl_block(&self) -> *mut NetControlBlock {
        self.guest_ptr(NET_REGION_BASE)
    }

    /// Get a TX ring slot.
    #[inline]
    fn tx_slot(&self, index: u32) -> *mut NetPacketDesc {
        let base_gpa =
            NET_REGION_BASE + NET_TX_RING_OFFSET + core::mem::size_of::<NetRingHeader>() as u64;
        let offset = (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64;
        self.guest_ptr(base_gpa + offset)
    }

    /// Get an RX ring slot.
    #[inline]
    #[allow(dead_code)] // Used by future poll_rx optimizations; currently inlined.
    fn rx_slot(&self, index: u32) -> *mut NetPacketDesc {
        let base_gpa =
            NET_REGION_BASE + NET_RX_RING_OFFSET + core::mem::size_of::<NetRingHeader>() as u64;
        let offset = (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64;
        self.guest_ptr(base_gpa + offset)
    }

    /// Poll the TX ring for outbound packets and send them via host sockets.
    ///
    /// Called on each vCPU iteration and on doorbell VMExits.
    /// Reads directly from guest physical memory (zero-copy).
    pub fn poll_tx(&mut self) {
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
                        }
                    }
                } else {
                    debug!(conn_id, "TX: unknown conn_id, dropping packet");
                }
            }

            // Advance tail (consume the slot) — volatile write so guest sees it.
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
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
        // Pre-compute ring and slot pointers before borrowing self.connections.
        let ring = self.rx_ring();
        let guest_mem_base = self.guest_mem_base;
        let guest_mem_size = self.guest_mem_size;

        // Collect conn_ids to avoid borrow issues
        let conn_ids: Vec<u32> = self.connections.keys().copied().collect();

        for conn_id in conn_ids {
            // Volatile reads — guest may update tail concurrently.
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            let next_head = (head + 1) & (size - 1);

            if next_head == tail {
                break; // RX ring full
            }

            if let Some(stream) = self.connections.get_mut(&conn_id) {
                // Compute slot pointer directly without going through self
                let base_gpa = NET_REGION_BASE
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
    use hyperflux_common::{NET_REGION_SIZE, NET_RING_SLOTS};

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
}
