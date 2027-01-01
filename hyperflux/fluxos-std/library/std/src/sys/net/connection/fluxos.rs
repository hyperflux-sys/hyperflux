//! TCP over the connections of FluxOS. It has no IPv6, UDP and name resolution yet.

use crate::ffi::c_void;
use crate::fmt;
use crate::io::{self, BorrowedCursor, ErrorKind, IoSlice, IoSliceMut};
use crate::net::{Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, ToSocketAddrs};
use crate::ptr;
use crate::sync::Arc;
use crate::sync::atomic::{Atomic, AtomicBool, AtomicPtr, AtomicU64, Ordering};
use crate::sys::pal::abi::{self, NO_TIMEOUT};
use crate::sys::pal::{cvt, unsupported_operation};
use crate::time::Duration;

const NO_IPV6: io::Error =
    io::const_error!(ErrorKind::Unsupported, "IPv6 is not available on FluxOS");
const NO_LOOPBACK: io::Error = io::const_error!(
    ErrorKind::AddrNotAvailable,
    "a program on FluxOS cannot connect to the VM it runs in, also not as 127.0.0.1"
);
const NO_LOOPBACK_LISTENER: io::Error = io::const_error!(
    ErrorKind::AddrNotAvailable,
    "127.0.0.1 is not available on FluxOS: listen on 0.0.0.0 for connections to the VM"
);
const NOT_OUR_ADDRESS: io::Error = io::const_error!(
    ErrorKind::AddrNotAvailable,
    "the VM does not have this address: listen on 0.0.0.0 or on the VM's own address"
);
const NOT_CONNECTED: io::Error =
    io::const_error!(ErrorKind::NotConnected, "the stream is not connected");
const STILL_CONNECTING: io::Error = io::const_error!(
    ErrorKind::NotConnected,
    "the other end has not accepted the connection yet"
);
const CONNECTED_BEFORE: io::Error = io::const_error!(
    ErrorKind::InvalidInput,
    "the stream is connected already, or connecting"
);
const ZERO_TIMEOUT: io::Error =
    io::const_error!(ErrorKind::InvalidInput, "cannot set a 0 duration timeout");

fn ipv4(address: &SocketAddr) -> io::Result<SocketAddrV4> {
    match address {
        SocketAddr::V4(address) => Ok(*address),
        SocketAddr::V6(_) => Err(NO_IPV6),
    }
}

/// The address of the VM. 0.0.0.0 means that it has no network.
fn own_address() -> Ipv4Addr {
    Ipv4Addr::from_bits(abi::fluxos_ipv4_address())
}

fn from_abi(address: abi::SocketAddress) -> SocketAddr {
    SocketAddrV4::new(Ipv4Addr::from_bits(address.ip), address.port).into()
}

fn nanoseconds(timeout: Option<Duration>) -> io::Result<u64> {
    match timeout {
        None => Ok(NO_TIMEOUT),
        Some(Duration::ZERO) => Err(ZERO_TIMEOUT),
        Some(timeout) => Ok(u64::try_from(timeout.as_nanos()).unwrap_or(NO_TIMEOUT)),
    }
}

/// What all clones of a stream share.
struct Connection {
    /// Null until it starts to connect. After that, it does not change.
    handle: Atomic<*mut c_void>,
    nonblocking: Atomic<bool>,
    read_timeout: Atomic<u64>,
    write_timeout: Atomic<u64>,
    nodelay: Atomic<bool>,
    /// `take_error` has returned the error that ended the connection.
    error_taken: Atomic<bool>,
}

// Every function of FluxOS that takes the handle can run in any thread, also in several at
// once. `drop` is the last one.
impl Drop for Connection {
    fn drop(&mut self) {
        let handle = *self.handle.get_mut();
        if !handle.is_null() {
            // SAFETY: nobody uses the handle after this.
            unsafe { abi::fluxos_tcp_close(handle) }
        }
    }
}

pub struct TcpStream(Arc<Connection>);

impl TcpStream {
    /// `handle` is null if it is not connected.
    fn new(handle: *mut c_void) -> TcpStream {
        TcpStream(Arc::new(Connection {
            handle: AtomicPtr::new(handle),
            nonblocking: AtomicBool::new(false),
            read_timeout: AtomicU64::new(NO_TIMEOUT),
            write_timeout: AtomicU64::new(NO_TIMEOUT),
            nodelay: AtomicBool::new(false),
            error_taken: AtomicBool::new(false),
        }))
    }

    pub fn connect<A: ToSocketAddrs>(address: A) -> io::Result<TcpStream> {
        super::each_addr(address, |address| Self::connect_within(address, NO_TIMEOUT))
    }

    pub fn connect_timeout(address: &SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
        Self::connect_within(address, nanoseconds(Some(timeout))?)
    }

    fn connect_within(address: &SocketAddr, timeout: u64) -> io::Result<TcpStream> {
        let address = Self::reachable(address)?;
        let mut handle = ptr::null_mut();
        // SAFETY: `handle` can be written.
        cvt(unsafe { abi::fluxos_tcp_connect(address, timeout, &mut handle) })?;
        Ok(Self::new(handle))
    }

    /// For `os::fluxos::net`.
    pub fn unconnected() -> TcpStream {
        Self::new(ptr::null_mut())
    }

    /// For `os::fluxos::net`.
    pub fn start_connect(&self, address: &SocketAddr) -> io::Result<()> {
        if self.handle().is_ok() {
            return Err(CONNECTED_BEFORE);
        }
        let address = Self::reachable(address)?;
        let mut handle = ptr::null_mut();
        // SAFETY: `handle` can be written.
        cvt(unsafe { abi::fluxos_tcp_start_connect(address, &mut handle) })?;
        self.0
            .handle
            .compare_exchange(ptr::null_mut(), handle, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                // Another thread was faster.
                // SAFETY: nobody else has this handle.
                unsafe { abi::fluxos_tcp_close(handle) };
                CONNECTED_BEFORE
            })?;
        Ok(())
    }

    fn reachable(address: &SocketAddr) -> io::Result<abi::SocketAddress> {
        let address = ipv4(address)?;
        let own = own_address();
        let ip = *address.ip();
        if !own.is_unspecified() && (ip.is_loopback() || ip.is_unspecified() || ip == own) {
            return Err(NO_LOOPBACK);
        }
        Ok(abi::SocketAddress {
            ip: ip.to_bits(),
            port: address.port(),
        })
    }

    /// It is valid while this stream is. Also for `os::fluxos::net`.
    pub fn handle(&self) -> io::Result<*mut c_void> {
        let handle = self.0.handle.load(Ordering::Acquire);
        if handle.is_null() {
            Err(NOT_CONNECTED)
        } else {
            Ok(handle)
        }
    }

    /// For `os::fluxos::net`.
    pub fn nonblocking(&self) -> bool {
        self.0.nonblocking.load(Ordering::Relaxed)
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.0
            .read_timeout
            .store(nanoseconds(timeout)?, Ordering::Relaxed);
        Ok(())
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.0
            .write_timeout
            .store(nanoseconds(timeout)?, Ordering::Relaxed);
        Ok(())
    }

    pub fn read_timeout(&self) -> io::Result<Option<Duration>> {
        Ok(duration(&self.0.read_timeout))
    }

    pub fn write_timeout(&self) -> io::Result<Option<Duration>> {
        Ok(duration(&self.0.write_timeout))
    }

    /// How long a call may wait.
    fn patience(&self, timeout: &Atomic<u64>) -> u64 {
        if self.nonblocking() {
            0
        } else {
            timeout.load(Ordering::Relaxed)
        }
    }

    /// # Safety
    /// `len` bytes at `buffer` can be written. They may be uninitialized.
    unsafe fn receive(&self, buffer: *mut u8, len: usize, peek: bool) -> io::Result<usize> {
        let timeout = self.patience(&self.0.read_timeout);
        // SAFETY: as this function requires; the handle is open.
        cvt(unsafe { abi::fluxos_tcp_receive(self.handle()?, buffer, len, timeout, peek) })
            .map(|received| received as usize)
    }

    pub fn peek(&self, buffer: &mut [u8]) -> io::Result<usize> {
        // SAFETY: the buffer can be written.
        unsafe { self.receive(buffer.as_mut_ptr(), buffer.len(), true) }
    }

    pub fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        // SAFETY: the buffer can be written.
        unsafe { self.receive(buffer.as_mut_ptr(), buffer.len(), false) }
    }

    pub fn read_buf(&self, mut cursor: BorrowedCursor<'_, u8>) -> io::Result<()> {
        // SAFETY: the capacity can be written, and FluxOS has written what it returns.
        unsafe {
            let read = self.receive(
                cursor.as_mut().as_mut_ptr().cast(),
                cursor.capacity(),
                false,
            )?;
            cursor.advance(read);
        }
        Ok(())
    }

    pub fn read_vectored(&self, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        io::default_read_vectored(|buffer| self.read(buffer), buffers)
    }

    pub fn is_read_vectored(&self) -> bool {
        false
    }

    pub fn write(&self, data: &[u8]) -> io::Result<usize> {
        let timeout = self.patience(&self.0.write_timeout);
        // SAFETY: the handle is open.
        cvt(unsafe { abi::fluxos_tcp_send(self.handle()?, data.as_ptr(), data.len(), timeout) })
            .map(|sent| sent as usize)
    }

    pub fn write_vectored(&self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        io::default_write_vectored(|buffer| self.write(buffer), buffers)
    }

    pub fn is_write_vectored(&self) -> bool {
        false
    }

    /// The addresses of this end and of the other one.
    fn addresses(&self) -> io::Result<[SocketAddr; 2]> {
        let mut addresses = [abi::SocketAddress { ip: 0, port: 0 }; 2];
        // SAFETY: there is room for two addresses; the handle is open.
        cvt(unsafe { abi::fluxos_tcp_addresses(self.handle()?, &mut addresses) })?;
        Ok(addresses.map(from_abi))
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        // SAFETY: the handle is open.
        if unsafe { abi::fluxos_tcp_is_connecting(self.handle()?) } {
            return Err(STILL_CONNECTING);
        }
        self.addresses().map(|[_, peer]| peer)
    }

    pub fn socket_addr(&self) -> io::Result<SocketAddr> {
        if self.handle().is_err() {
            return Ok(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0).into());
        }
        self.addresses().map(|[own, _]| own)
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let receiving = matches!(how, Shutdown::Read | Shutdown::Both);
        let sending = matches!(how, Shutdown::Write | Shutdown::Both);
        // SAFETY: the handle is open.
        unsafe { abi::fluxos_tcp_shutdown(self.handle()?, receiving, sending) };
        Ok(())
    }

    pub fn duplicate(&self) -> io::Result<TcpStream> {
        Ok(TcpStream(self.0.clone()))
    }

    pub fn set_linger(&self, _: Option<Duration>) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_net_set_linger))
    }

    pub fn linger(&self) -> io::Result<Option<Duration>> {
        Ok(None)
    }

    pub fn set_keepalive(&self, _: bool) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_net_set_keepalive))
    }

    pub fn keepalive(&self) -> io::Result<bool> {
        Ok(false)
    }

    /// FluxOS sends everything at once, whatever the program sets here.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.0.nodelay.store(nodelay, Ordering::Relaxed);
        Ok(())
    }

    pub fn nodelay(&self) -> io::Result<bool> {
        Ok(self.0.nodelay.load(Ordering::Relaxed))
    }

    pub fn set_ttl(&self, _: u32) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_net_set_ttl))
    }

    pub fn ttl(&self) -> io::Result<u32> {
        Ok(abi::IP_TTL)
    }

    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        let Ok(handle) = self.handle() else {
            return Ok(None);
        };
        // SAFETY: the handle is open.
        let error = unsafe { abi::fluxos_tcp_error(handle) };
        Ok(cvt(error)
            .err()
            .filter(|_| !self.0.error_taken.swap(true, Ordering::Relaxed)))
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.0.nonblocking.store(nonblocking, Ordering::Relaxed);
        Ok(())
    }
}

fn duration(timeout: &Atomic<u64>) -> Option<Duration> {
    let timeout = timeout.load(Ordering::Relaxed);
    (timeout != NO_TIMEOUT).then(|| Duration::from_nanos(timeout))
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("TcpStream");
        if let Ok([own, peer]) = self.addresses() {
            debug.field("addr", &own).field("peer", &peer);
        }
        debug.finish()
    }
}

/// What all clones of a listener share.
struct Listening {
    handle: *mut c_void,
    ip: Ipv4Addr,
    nonblocking: Atomic<bool>,
}

// SAFETY: every function of FluxOS that takes the handle can run in any thread, also in
// several at once. `drop` is the last one.
unsafe impl Send for Listening {}
unsafe impl Sync for Listening {}

impl Drop for Listening {
    fn drop(&mut self) {
        // SAFETY: nobody uses the handle after this.
        unsafe { abi::fluxos_tcp_listener_close(self.handle) }
    }
}

pub struct TcpListener(Arc<Listening>);

impl TcpListener {
    pub fn bind<A: ToSocketAddrs>(address: A) -> io::Result<TcpListener> {
        super::each_addr(address, |address| {
            let address = ipv4(address)?;
            let ip = *address.ip();
            let own = own_address();
            // Without a network, `fluxos_tcp_listen` says so.
            if !own.is_unspecified() && !ip.is_unspecified() && ip != own {
                return Err(if ip.is_loopback() {
                    NO_LOOPBACK_LISTENER
                } else {
                    NOT_OUR_ADDRESS
                });
            }
            let mut handle = ptr::null_mut();
            // SAFETY: `handle` can be written.
            cvt(unsafe { abi::fluxos_tcp_listen(address.port(), &mut handle) })?;
            Ok(TcpListener(Arc::new(Listening {
                handle,
                ip,
                nonblocking: AtomicBool::new(false),
            })))
        })
    }

    /// For `os::fluxos::net`. It is valid while this listener is.
    pub fn handle(&self) -> io::Result<*mut c_void> {
        Ok(self.0.handle)
    }

    /// For `os::fluxos::net`.
    pub fn nonblocking(&self) -> bool {
        self.0.nonblocking.load(Ordering::Relaxed)
    }

    pub fn socket_addr(&self) -> io::Result<SocketAddr> {
        // SAFETY: the handle is open.
        let port = cvt(unsafe { abi::fluxos_tcp_listener_port(self.0.handle) })?;
        Ok(SocketAddrV4::new(self.0.ip, port as u16).into())
    }

    pub fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let timeout = if self.nonblocking() { 0 } else { NO_TIMEOUT };
        let mut handle = ptr::null_mut();
        // SAFETY: the handle of the listener is open; the other one can be written.
        cvt(unsafe { abi::fluxos_tcp_accept(self.0.handle, timeout, &mut handle) })?;
        let stream = TcpStream::new(handle);
        let peer = stream.peer_addr()?;
        Ok((stream, peer))
    }

    pub fn duplicate(&self) -> io::Result<TcpListener> {
        Ok(TcpListener(self.0.clone()))
    }

    pub fn set_ttl(&self, _: u32) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_net_set_ttl))
    }

    pub fn ttl(&self) -> io::Result<u32> {
        Ok(abi::IP_TTL)
    }

    pub fn set_only_v6(&self, _: bool) -> io::Result<()> {
        Err(unsupported_operation!(fluxos_unsupported_net_set_only_v6))
    }

    pub fn only_v6(&self) -> io::Result<bool> {
        Ok(false)
    }

    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        Ok(None)
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.0.nonblocking.store(nonblocking, Ordering::Relaxed);
        Ok(())
    }
}

impl fmt::Debug for TcpListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("TcpListener");
        if let Ok(address) = self.socket_addr() {
            debug.field("addr", &address);
        }
        debug.finish()
    }
}
