//! A fixed number of worker threads, each with an epoll set, as in upstream
//! memcached. A connection stays with the worker that it was given to.

use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::{Arc, Mutex};
use std::thread;

use memcached_server::{Progress, Session};

use crate::platform::Linux;
use crate::{OpenConnection, Server};

const EVENTS_PER_WAIT: usize = 256;

pub struct Workers {
    workers: Vec<Arc<Worker>>,
    next: usize,
}

struct Worker {
    epoll: OwnedFd,
    /// Readable while `inbox` may have new connections.
    wake: OwnedFd,
    inbox: Mutex<Vec<Connection>>,
}

struct Connection {
    stream: TcpStream,
    session: Session<Linux>,
    progress: Progress,
    waits_for: Wait,
    _open: OpenConnection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    Input,
    Output,
}

impl Workers {
    pub fn start(count: usize, server: &Arc<Server>) -> io::Result<Self> {
        let mut workers = Vec::with_capacity(count);
        for _ in 0..count {
            let worker = Arc::new(Worker::new()?);
            let (own, server) = (Arc::clone(&worker), Arc::clone(server));
            thread::Builder::new().spawn(move || own.run(&server))?;
            workers.push(worker);
        }
        Ok(Self { workers, next: 0 })
    }

    /// Gives the connection to the next worker in turn.
    pub fn serve(
        &mut self,
        stream: TcpStream,
        server: &Server,
        open: OpenConnection,
    ) -> io::Result<()> {
        stream.set_nonblocking(true)?;
        let worker = &self.workers[self.next];
        self.next = (self.next + 1) % self.workers.len();
        worker.inbox.lock().unwrap().push(Connection {
            stream,
            session: Session::new(server.timing),
            progress: Progress::NeedInput,
            waits_for: Wait::Input,
            _open: open,
        });
        worker.wake()
    }
}

impl Worker {
    fn new() -> io::Result<Self> {
        // SAFETY: both calls return a new descriptor that nothing else owns.
        let (epoll, wake) = unsafe {
            (
                OwnedFd::from_raw_fd(check(libc::epoll_create1(libc::EPOLL_CLOEXEC))?),
                OwnedFd::from_raw_fd(check(libc::eventfd(
                    0,
                    libc::EFD_CLOEXEC | libc::EFD_NONBLOCK,
                ))?),
            )
        };
        let worker = Self {
            epoll,
            wake,
            inbox: Mutex::new(Vec::new()),
        };
        worker.watch(libc::EPOLL_CTL_ADD, worker.wake.as_raw_fd(), Wait::Input)?;
        Ok(worker)
    }

    fn wake(&self) -> io::Result<()> {
        // SAFETY: the descriptor is open for as long as the worker exists.
        check(unsafe { libc::eventfd_write(self.wake.as_raw_fd(), 1) }).map(drop)
    }

    fn watch(&self, operation: i32, fd: RawFd, wait: Wait) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: match wait {
                Wait::Input => libc::EPOLLIN,
                Wait::Output => libc::EPOLLOUT,
            } as u32,
            u64: fd as u64,
        };
        // SAFETY: the kernel only reads the event, during the call.
        check(unsafe { libc::epoll_ctl(self.epoll.as_raw_fd(), operation, fd, &mut event) })
            .map(drop)
    }

    fn run(&self, server: &Server) {
        // The index is the descriptor. The kernel uses the lowest free number, so
        // this stays as short as the number of open files.
        let mut connections: Vec<Option<Connection>> = Vec::new();
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; EVENTS_PER_WAIT];
        loop {
            // SAFETY: the kernel writes at most as many events as the array holds.
            let ready = check(unsafe {
                libc::epoll_wait(
                    self.epoll.as_raw_fd(),
                    events.as_mut_ptr(),
                    events.len() as i32,
                    -1,
                )
            });
            let ready = match ready {
                Ok(ready) => ready as usize,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    eprintln!("memcached-linux: epoll_wait failed: {e}");
                    std::process::exit(1);
                }
            };
            for event in &events[..ready] {
                let fd = event.u64 as usize;
                if fd == self.wake.as_raw_fd() as usize {
                    self.take_new(&mut connections);
                    continue;
                }
                let Some(slot) = connections.get_mut(fd) else {
                    continue;
                };
                let Some(connection) = slot else {
                    continue;
                };
                let before = connection.waits_for;
                let keep = match connection.advance(server) {
                    Some(wait) if wait == before => true,
                    Some(wait) => {
                        connection.waits_for = wait;
                        self.watch(libc::EPOLL_CTL_MOD, fd as RawFd, wait).is_ok()
                    }
                    None => false,
                };
                if !keep {
                    // Closing the descriptor also removes it from the epoll set.
                    *slot = None;
                }
            }
        }
    }

    fn take_new(&self, connections: &mut Vec<Option<Connection>>) {
        let mut count = 0;
        // SAFETY: the kernel writes the counter. Reset it before taking the inbox:
        // a connection that arrives in between causes another wakeup.
        unsafe { libc::eventfd_read(self.wake.as_raw_fd(), &mut count) };
        for connection in self.inbox.lock().unwrap().drain(..) {
            let fd = connection.stream.as_raw_fd();
            if let Err(e) = self.watch(libc::EPOLL_CTL_ADD, fd, Wait::Input) {
                eprintln!("memcached-linux: closed a connection without a worker: {e}");
                continue;
            }
            let slot = fd as usize;
            if connections.len() <= slot {
                connections.resize_with(slot + 1, || None);
            }
            connections[slot] = Some(connection);
        }
    }
}

impl Connection {
    /// Sends pending replies, then does at most one read, so that one busy client
    /// cannot hold up the others. Returns what to wait for next, or `None` if the
    /// connection is done.
    fn advance(&mut self, server: &Server) -> Option<Wait> {
        let mut has_read = false;
        loop {
            loop {
                let output = self.session.output();
                if output.is_empty() {
                    break;
                }
                match self.stream.write(output) {
                    Ok(0) => return None,
                    Ok(len) => self.session.sent(len),
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return Some(Wait::Output),
                    Err(_) => return None,
                }
            }
            match self.progress {
                Progress::Close => return None,
                Progress::OutputFull => {}
                Progress::NeedInput if has_read => return Some(Wait::Input),
                Progress::NeedInput => {
                    match self.stream.read(self.session.recv_space()) {
                        Ok(0) => return None,
                        Ok(len) => {
                            let rx_ready = if server.timing {
                                server.rx_ready.of(&self.stream)
                            } else {
                                0
                            };
                            self.session.received(len, rx_ready);
                        }
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => return Some(Wait::Input),
                        Err(_) => return None,
                    }
                    has_read = true;
                }
            }
            self.progress = self.session.process(&server.store);
        }
    }
}

fn check(result: i32) -> io::Result<i32> {
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}
