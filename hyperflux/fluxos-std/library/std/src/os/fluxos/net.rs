//! Waiting for many connections with one thread.
//!
//! This is for libraries that run many tasks on few threads, such as `mio`. Programs
//! normally use one of those, or a thread for each connection.
//!
//! A [`Poller`] reports what is new: that a connection has become ready, not that it still
//! is. So after an event, use the connection until it returns `ErrorKind::WouldBlock`.
//! Only then, the next event comes. This is how `epoll` works on Linux with `EPOLLET`.
//! When a read does not fill the buffer, it is not necessary to read again. When a write
//! does not take all data, it is necessary to try the rest.

use crate::ffi::c_void;
use crate::net::{SocketAddr, TcpListener, TcpStream};
use crate::sys::abi::{self, NO_TIMEOUT};
use crate::sys::{AsInner, FromInner, cvt, net as sys};
use crate::time::Duration;
use crate::{fmt, io};

mod sealed {
    #[stable(feature = "rust1", since = "1.0.0")]
    pub trait Sealed {}
}
use sealed::Sealed;

/// Waits for many connections and listeners at once.
///
/// It also works in a VM without a network. Then only a [`Waker`] can end a wait.
#[stable(feature = "rust1", since = "1.0.0")]
pub struct Poller {
    handle: *mut c_void,
}

// SAFETY: every function of FluxOS that takes the handle can run in any thread, also in
// several at once. `drop` is the last one.
#[stable(feature = "rust1", since = "1.0.0")]
unsafe impl Send for Poller {}
#[stable(feature = "rust1", since = "1.0.0")]
unsafe impl Sync for Poller {}

impl Poller {
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn new() -> io::Result<Poller> {
        Ok(Poller {
            handle: abi::fluxos_poller_new(),
        })
    }

    /// Waits until something is new, or for at most `timeout`, and stores it at the start
    /// of `events`. Returns how many there are. What does not fit stays for the next call.
    /// A timeout of 0 returns at once.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn wait(&self, events: &mut [Event], timeout: Option<Duration>) -> io::Result<usize> {
        let timeout = timeout.map_or(NO_TIMEOUT, |timeout| {
            u64::try_from(timeout.as_nanos()).unwrap_or(NO_TIMEOUT)
        });
        // SAFETY: the handle is open, and an `Event` is a `PollEvent`.
        Ok(unsafe {
            abi::fluxos_poller_wait(
                self.handle,
                events.as_mut_ptr().cast(),
                events.len(),
                timeout,
            )
        })
    }

    /// Creates something with which other threads can end a wait.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn waker(&self, token: usize) -> io::Result<Waker> {
        // SAFETY: the handle is open.
        let handle = unsafe { abi::fluxos_waker_new(self.handle, token) };
        Ok(Waker { handle })
    }
}

#[stable(feature = "rust1", since = "1.0.0")]
impl Drop for Poller {
    fn drop(&mut self) {
        // SAFETY: nobody uses the handle after this.
        unsafe { abi::fluxos_poller_close(self.handle) }
    }
}

#[stable(feature = "rust1", since = "1.0.0")]
impl fmt::Debug for Poller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Poller").finish_non_exhaustive()
    }
}

/// Ends a wait of the [`Poller`] that created it. Dropping it takes back what the poller
/// has not reported yet.
#[stable(feature = "rust1", since = "1.0.0")]
pub struct Waker {
    handle: *mut c_void,
}

// SAFETY: as for `Poller`.
#[stable(feature = "rust1", since = "1.0.0")]
unsafe impl Send for Waker {}
#[stable(feature = "rust1", since = "1.0.0")]
unsafe impl Sync for Waker {}

impl Waker {
    /// Makes the poller report a readable event with the token of this waker. If nobody
    /// waits at the moment, the next wait returns it. Calls before that count as one.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn wake(&self) -> io::Result<()> {
        // SAFETY: the handle is open.
        unsafe { abi::fluxos_waker_wake(self.handle) };
        Ok(())
    }
}

#[stable(feature = "rust1", since = "1.0.0")]
impl Drop for Waker {
    fn drop(&mut self) {
        // SAFETY: nobody uses the handle after this.
        unsafe { abi::fluxos_waker_close(self.handle) }
    }
}

#[stable(feature = "rust1", since = "1.0.0")]
impl fmt::Debug for Waker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Waker").finish_non_exhaustive()
    }
}

/// What a [`Poller`] reports. The default is an event with token 0 that says nothing.
#[stable(feature = "rust1", since = "1.0.0")]
#[derive(Clone, Copy, Default)]
#[repr(transparent)]
pub struct Event(abi::PollEvent);

impl Event {
    /// The token with which the connection, listener or waker was registered.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn token(&self) -> usize {
        self.0.token
    }

    /// There is something to read or to accept, or reading returns the end or an error.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn is_readable(&self) -> bool {
        self.0.flags & abi::POLL_READABLE != 0
    }

    /// There is room to write, or writing returns an error. For a new connection, it means
    /// that connecting has succeeded or failed: `take_error` says which.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn is_writable(&self) -> bool {
        self.0.flags & abi::POLL_WRITABLE != 0
    }

    /// After what has arrived already, reading returns the end or an error.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn is_read_closed(&self) -> bool {
        self.0.flags & abi::POLL_READ_CLOSED != 0
    }

    /// The connection has ended in both directions.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn is_write_closed(&self) -> bool {
        self.0.flags & abi::POLL_WRITE_CLOSED != 0
    }

    /// An error has ended the connection.
    #[stable(feature = "rust1", since = "1.0.0")]
    pub fn is_error(&self) -> bool {
        self.0.flags & abi::POLL_ERROR != 0
    }
}

#[stable(feature = "rust1", since = "1.0.0")]
impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Event")
            .field("token", &self.token())
            .field("readable", &self.is_readable())
            .field("writable", &self.is_writable())
            .field("read_closed", &self.is_read_closed())
            .field("write_closed", &self.is_write_closed())
            .field("error", &self.is_error())
            .finish()
    }
}

/// What a [`Poller`] can wait for.
///
/// All clones of a stream or listener share one registration. It ends when the last clone
/// is dropped.
#[stable(feature = "rust1", since = "1.0.0")]
pub trait Pollable: Sealed {
    /// Reports to `poller`, with `token`, when this becomes readable or writable, whichever
    /// is asked for. Also reports what is ready now. Call `set_nonblocking(true)` too: a
    /// registration does not change whether calls wait.
    ///
    /// Fails with `ErrorKind::AlreadyExists` if this is registered, also with another
    /// poller.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn register(
        &self,
        poller: &Poller,
        token: usize,
        readable: bool,
        writable: bool,
    ) -> io::Result<()>;

    /// Changes what [`register`](Self::register) has set, and reports again what is ready
    /// now.
    ///
    /// Fails with `ErrorKind::NotFound` if this is not registered with `poller`.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn reregister(
        &self,
        poller: &Poller,
        token: usize,
        readable: bool,
        writable: bool,
    ) -> io::Result<()>;

    /// Ends the registration. A wait that starts after this does not report its token.
    ///
    /// Fails with `ErrorKind::NotFound` if this is not registered with `poller`.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn deregister(&self, poller: &Poller) -> io::Result<()>;

    /// What `set_nonblocking` has set.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn nonblocking(&self) -> bool;
}

fn interest(readable: bool, writable: bool) -> u8 {
    let mut interest = 0;
    if readable {
        interest |= abi::POLL_READABLE;
    }
    if writable {
        interest |= abi::POLL_WRITABLE;
    }
    interest
}

macro_rules! pollable {
    ($source:ty, $register:ident, $reregister:ident, $deregister:ident) => {
        #[stable(feature = "rust1", since = "1.0.0")]
        impl Sealed for $source {}

        #[stable(feature = "rust1", since = "1.0.0")]
        impl Pollable for $source {
            fn register(
                &self,
                poller: &Poller,
                token: usize,
                readable: bool,
                writable: bool,
            ) -> io::Result<()> {
                let (source, interest) = (self.as_inner().handle()?, interest(readable, writable));
                // SAFETY: both handles are open.
                cvt(unsafe { abi::$register(source, poller.handle, token, interest) })?;
                Ok(())
            }

            fn reregister(
                &self,
                poller: &Poller,
                token: usize,
                readable: bool,
                writable: bool,
            ) -> io::Result<()> {
                let (source, interest) = (self.as_inner().handle()?, interest(readable, writable));
                // SAFETY: both handles are open.
                cvt(unsafe { abi::$reregister(source, poller.handle, token, interest) })?;
                Ok(())
            }

            fn deregister(&self, poller: &Poller) -> io::Result<()> {
                // SAFETY: both handles are open.
                cvt(unsafe { abi::$deregister(self.as_inner().handle()?, poller.handle) })?;
                Ok(())
            }

            fn nonblocking(&self) -> bool {
                self.as_inner().nonblocking()
            }
        }
    };
}

pollable!(
    TcpStream,
    fluxos_tcp_register,
    fluxos_tcp_reregister,
    fluxos_tcp_deregister
);
pollable!(
    TcpListener,
    fluxos_tcp_listener_register,
    fluxos_tcp_listener_reregister,
    fluxos_tcp_listener_deregister
);

/// Connecting in steps.
#[stable(feature = "rust1", since = "1.0.0")]
pub trait TcpStreamExt: Sealed {
    /// Creates a stream that is not connected. Until [`start_connect`](Self::start_connect),
    /// calls that need the other end fail with `ErrorKind::NotConnected`.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn unconnected() -> TcpStream;

    /// Starts to connect, and returns before the other end answers, also if the stream is
    /// not nonblocking. It can be registered with a [`Poller`] only after this.
    ///
    /// The poller reports it as writable when connecting has succeeded or failed, and
    /// `take_error` says which. Until then, `peer_addr` fails with
    /// `ErrorKind::NotConnected`.
    #[stable(feature = "rust1", since = "1.0.0")]
    fn start_connect(&self, address: &SocketAddr) -> io::Result<()>;
}

#[stable(feature = "rust1", since = "1.0.0")]
impl TcpStreamExt for TcpStream {
    fn unconnected() -> TcpStream {
        TcpStream::from_inner(sys::TcpStream::unconnected())
    }

    fn start_connect(&self, address: &SocketAddr) -> io::Result<()> {
        self.as_inner().start_connect(address)
    }
}
