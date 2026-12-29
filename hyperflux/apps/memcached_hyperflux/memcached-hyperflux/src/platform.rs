use hyperflux_fluxos::fluxos::experimental::{net as net_timing, read_tsc_serialized};
use hyperflux_fluxos::net::TcpStream;
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::sync::{Mutex, MutexGuard};
use memcached_server::{Platform, StoreMutex, Stream};

pub struct FluxOs;

impl Platform for FluxOs {
    type Mutex<T: Send> = FluxMutex<T>;

    fn now() -> u64 {
        read_tsc_serialized()
    }
}

pub struct FluxMutex<T>(Mutex<T>);

impl<T> StoreMutex<T> for FluxMutex<T> {
    type Guard<'a>
        = MutexGuard<'a, T>
    where
        Self: 'a;

    fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock()
    }

    fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        self.0.try_lock()
    }
}

pub struct Connection(pub TcpStream);

impl Stream for Connection {
    fn recv(&mut self, buf: &mut [u8]) -> usize {
        match self.0.recv(buf) {
            Ok(len) => len,
            Err(e) => {
                serial_println!("memcached_hyperflux: recv failed: {:?}", e);
                0
            }
        }
    }

    // FluxOS keeps the arrival time of the first packet since the last call. Taken
    // before `recv`, it could leave behind the time of a packet that `recv` also
    // returned, and the next request would get that time.
    fn rx_ready(&mut self) -> u64 {
        net_timing::take_rx_ready_tsc(&self.0).unwrap_or(0)
    }

    fn send_all(&mut self, mut buf: &[u8]) -> bool {
        while !buf.is_empty() {
            match self.0.send(buf) {
                Ok(0) => return false,
                Ok(len) => buf = &buf[len..],
                Err(e) => {
                    serial_println!("memcached_hyperflux: send failed: {:?}", e);
                    return false;
                }
            }
        }
        true
    }
}
