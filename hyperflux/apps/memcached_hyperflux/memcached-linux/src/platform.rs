use std::io::{Read, Write};
use std::mem::MaybeUninit;
use std::net::TcpStream;
use std::os::fd::AsRawFd;
use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::{SystemTime, UNIX_EPOCH};

use memcached_server::{Platform, StoreMutex, Stream};

pub struct Linux;

impl Platform for Linux {
    type Mutex<T: Send> = StdMutex<T>;

    /// Wall-clock nanoseconds, the clock of the kernel's packet times.
    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |time| time.as_nanos() as u64)
    }
}

pub struct StdMutex<T>(Mutex<T>);

impl<T> StoreMutex<T> for StdMutex<T> {
    type Guard<'a>
        = MutexGuard<'a, T>
    where
        Self: 'a;

    fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        match self.0.try_lock() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }
}

/// Where the time at which a request reached the system comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RxReady {
    /// The time at which the kernel made the data readable. Only correct with the
    /// guest kernel of the benchmarks, which records that time in the socket.
    Kernel,
    /// The time at which `read` returned.
    Read,
}

impl RxReady {
    /// The time for the data that was just read from `stream`.
    pub fn of(self, stream: &TcpStream) -> u64 {
        match self {
            Self::Kernel => kernel_rx_ready(stream).unwrap_or_else(Linux::now),
            Self::Read => Linux::now(),
        }
    }
}

fn kernel_rx_ready(stream: &TcpStream) -> Option<u64> {
    const SIOCGSTAMPNS: libc::Ioctl = 0x8907;
    let mut time = MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: on success the kernel fills in the timespec that it is given.
    let time = unsafe {
        if libc::ioctl(stream.as_raw_fd(), SIOCGSTAMPNS, time.as_mut_ptr()) != 0 {
            return None;
        }
        time.assume_init()
    };
    Some(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
}

/// A connection with a thread of its own.
pub struct Connection {
    pub stream: TcpStream,
    pub rx_ready: RxReady,
}

impl Stream for Connection {
    fn recv(&mut self, buf: &mut [u8]) -> usize {
        loop {
            match self.stream.read(buf) {
                Ok(len) => return len,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return 0,
            }
        }
    }

    fn rx_ready(&mut self) -> u64 {
        self.rx_ready.of(&self.stream)
    }

    fn send_all(&mut self, buf: &[u8]) -> bool {
        self.stream.write_all(buf).is_ok()
    }
}
