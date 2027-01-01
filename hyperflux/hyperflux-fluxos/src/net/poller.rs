//! One thread waits for many connections.
//!
//! Each registered connection or listener has a [`Registration`]. When it becomes ready,
//! the code that wakes the threads which wait for it also calls [`PollSlot::notify`]. That
//! puts the registration on the ready list of its poller, at most once. So waiting costs
//! work for each ready connection and not for each open one.
//!
//! Like `epoll` with `EPOLLET`, this reports only what is new. After an event, the program
//! uses the connection until it is told to try again later. Registering reports what is
//! ready already.

use super::*;

pub const POLL_READABLE: u8 = 1 << 0;
pub const POLL_WRITABLE: u8 = 1 << 1;
/// The peer sends nothing more. Comes with other flags only.
pub const POLL_READ_CLOSED: u8 = 1 << 2;
/// The connection has ended. Comes with other flags only.
pub const POLL_WRITE_CLOSED: u8 = 1 << 3;
/// [`TcpStream::error`] says why the connection has ended. Comes with other flags only.
pub const POLL_ERROR: u8 = 1 << 4;
/// In `Registration::pending`: the registration is on the ready list.
const QUEUED: u8 = 1 << 7;

/// Something that happened to the connection, listener or waker with this token.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct PollEvent {
    pub token: usize,
    /// `POLL_*`.
    pub flags: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PollError {
    /// A connection or listener can have one registration.
    AlreadyRegistered,
    /// It has no registration with this poller.
    NotRegistered,
}

/// Waits for many connections and listeners at once. It also works in a VM without a
/// network, where only its wakers can end a wait.
pub struct Poller {
    shared: Arc<Shared>,
}

struct Shared {
    ready: SpinLock<ReadyList>,
    /// Signalled after something was put on the list.
    filled: PacketWaitEvent,
}

#[derive(Default)]
struct ReadyList {
    registrations: VecDeque<Arc<Registration>>,
    /// The poller is gone.
    closed: bool,
}

struct Registration {
    poller: Arc<Shared>,
    /// What to ask whether it has ended. Listeners and wakers have nothing.
    connection: Option<TcpConnHandle>,
    /// `None` once it is deregistered. No event may have this token then: programs use
    /// addresses as tokens and free what is there.
    token: SpinLock<Option<usize>>,
    /// `POLL_READABLE` and `POLL_WRITABLE`, if the program wants to know of them.
    interest: AtomicU8,
    /// What to report, and `QUEUED`.
    pending: AtomicU8,
}

impl Registration {
    fn new(
        poller: &Poller,
        connection: Option<TcpConnHandle>,
        token: usize,
        interest: u8,
    ) -> Arc<Self> {
        Arc::new(Self {
            poller: Arc::clone(&poller.shared),
            connection,
            token: SpinLock::new(Some(token)),
            interest: AtomicU8::new(interest),
            pending: AtomicU8::new(0),
        })
    }

    fn notify(self: &Arc<Self>, flags: u8) {
        let flags = flags & self.interest.load(Ordering::SeqCst);
        if flags == 0 || self.pending.fetch_or(flags | QUEUED, Ordering::SeqCst) & QUEUED != 0 {
            // If it is on the list, the poller has not looked at the flags yet.
            return;
        }
        {
            let mut ready = self.poller.ready.lock();
            if ready.closed {
                return;
            }
            ready.registrations.push_back(Arc::clone(self));
        }
        self.poller.filled.signal();
    }

    /// What to report, after taking the registration from the list.
    fn take_event(&self) -> Option<PollEvent> {
        let (token, mut flags) = {
            let token = self.token.lock();
            let pending = self.pending.swap(0, Ordering::SeqCst);
            (*token, pending & self.interest.load(Ordering::SeqCst))
        };
        let token = token?;
        if flags == 0 {
            return None;
        }
        if let Some(connection) = &self.connection {
            flags |= FluxTcpStack::end_of(connection);
        }
        Some(PollEvent { token, flags })
    }

    fn cancel(&self) {
        *self.token.lock() = None;
    }
}

impl Default for Poller {
    fn default() -> Self {
        Self::new()
    }
}

impl Poller {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(Shared {
                ready: SpinLock::new(ReadyList::default()),
                filled: PacketWaitEvent::new(),
            }),
        }
    }

    /// Waits until something is new, or for at most `timeout`, and stores it in `events`.
    /// Returns how many there are. What does not fit stays for the next call.
    ///
    /// Each call first handles the packets that have arrived for this vCPU, which saves a
    /// switch to the thread that otherwise does it.
    pub fn wait(&self, events: &mut [PollEvent], timeout: Option<Duration>) -> usize {
        packet_progress_before_poll();
        let count = self.take_events(events);
        if count != 0 || events.is_empty() || timeout == Some(Duration::ZERO) {
            return count;
        }

        let deadline = timeout.and_then(deadline_after);
        // Tell the host that a thread waits for packets, as calls that block do. Then look
        // for them once more.
        let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX);
        loop {
            let observed = self.shared.filled.snapshot();
            packet_progress_before_poll();
            let count = self.take_events(events);
            if count != 0 || has_passed(deadline) {
                return count;
            }
            self.shared.filled.wait_for_change(observed, deadline);
        }
    }

    fn take_events(&self, events: &mut [PollEvent]) -> usize {
        let mut count = 0;
        while count < events.len() {
            let next = self.shared.ready.lock().registrations.pop_front();
            let Some(registration) = next else {
                break;
            };
            if let Some(event) = registration.take_event() {
                events[count] = event;
                count += 1;
            }
        }
        count
    }

    /// Lets other threads end a wait.
    pub fn waker(&self, token: usize) -> PollWaker {
        PollWaker {
            registration: Registration::new(self, None, token, POLL_READABLE),
        }
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        // The registrations point back to what the poller shares with them.
        let registrations = {
            let mut ready = self.shared.ready.lock();
            ready.closed = true;
            core::mem::take(&mut ready.registrations)
        };
        drop(registrations);
    }
}

/// Dropping it cancels what it has not reported yet.
pub struct PollWaker {
    registration: Arc<Registration>,
}

impl PollWaker {
    /// The poller reports `POLL_READABLE` with the token of this waker, once for all calls
    /// since it last did.
    pub fn wake(&self) {
        self.registration.notify(POLL_READABLE);
    }
}

impl Drop for PollWaker {
    fn drop(&mut self) {
        self.registration.cancel();
    }
}

/// Where a connection or listener keeps its registration.
pub(super) struct PollSlot {
    /// Whether there is one, to find out without the lock. Written under the lock.
    registered: AtomicBool,
    /// A sender was told to try again later, although the connection can have been ready
    /// again by then. See `after_send`.
    turned_away: AtomicBool,
    registration: SpinLock<Option<Arc<Registration>>>,
}

impl PollSlot {
    pub(super) const fn new() -> Self {
        Self {
            registered: AtomicBool::new(false),
            turned_away: AtomicBool::new(false),
            registration: SpinLock::new(None),
        }
    }

    /// Call it after the connection or listener has become ready. Whoever registers looks
    /// at its state after setting `registered`, so one of the two sees the other.
    #[inline]
    pub(super) fn notify(&self, flags: u8) {
        if self.registered.load(Ordering::SeqCst) {
            self.notify_registered(flags);
        }
    }

    #[cold]
    #[inline(never)]
    fn notify_registered(&self, flags: u8) {
        if flags & POLL_WRITABLE != 0 {
            self.turned_away.store(false, Ordering::SeqCst);
        }
        let registration = self.registration.lock().clone();
        if let Some(registration) = registration {
            registration.notify(flags);
        }
    }

    /// Call it after each attempt to send. While one thread sends, the connection turns
    /// others away, and no packet tells them when to try again.
    #[inline]
    pub(super) fn after_send(&self, sent: bool, can_send: impl FnOnce() -> bool) {
        if !self.registered.load(Ordering::SeqCst) {
            return;
        }
        if !sent {
            self.turned_away.store(true, Ordering::SeqCst);
        }
        if self.turned_away.load(Ordering::SeqCst) && can_send() {
            self.notify_registered(POLL_WRITABLE);
        }
    }

    /// `ready` returns what is ready now.
    fn register(
        &self,
        registration: Arc<Registration>,
        ready: impl FnOnce() -> u8,
    ) -> Result<(), PollError> {
        {
            let mut slot = self.registration.lock();
            // One whose poller is gone does not count.
            if slot
                .as_ref()
                .is_some_and(|old| !old.poller.ready.lock().closed)
            {
                return Err(PollError::AlreadyRegistered);
            }
            *slot = Some(registration);
            self.registered.store(true, Ordering::SeqCst);
        }
        self.notify_registered(ready());
        Ok(())
    }

    fn reregister(
        &self,
        poller: &Poller,
        token: usize,
        interest: u8,
        ready: impl FnOnce() -> u8,
    ) -> Result<(), PollError> {
        {
            let slot = self.registration.lock();
            let registration = slot
                .as_ref()
                .filter(|registration| Arc::ptr_eq(&registration.poller, &poller.shared))
                .ok_or(PollError::NotRegistered)?;
            *registration.token.lock() = Some(token);
            registration.interest.store(interest, Ordering::SeqCst);
        }
        self.notify_registered(ready());
        Ok(())
    }

    fn deregister(&self, poller: &Poller) -> Result<(), PollError> {
        let registration = {
            let mut slot = self.registration.lock();
            if !slot
                .as_ref()
                .is_some_and(|registration| Arc::ptr_eq(&registration.poller, &poller.shared))
            {
                return Err(PollError::NotRegistered);
            }
            self.registered.store(false, Ordering::SeqCst);
            slot.take()
        };
        if let Some(registration) = registration {
            registration.cancel();
        }
        Ok(())
    }

    /// Call it when the program closes the connection or listener.
    pub(super) fn close(&self) {
        let registration = {
            let mut slot = self.registration.lock();
            self.registered.store(false, Ordering::SeqCst);
            slot.take()
        };
        if let Some(registration) = registration {
            registration.cancel();
        }
    }
}

/// Handles what has arrived on the lanes of this vCPU. Packets on other lanes wake or
/// interrupt the vCPU that handles them.
fn packet_progress_before_poll() {
    let vcpu_id = crate::sched::get_vcpu_id();
    if packet_softirq_source_mask_for_lane(vcpu_id) != 0 {
        run_packet_softirq(PacketSoftirqReason::ExternalIoBlocked, vcpu_id);
    }
}

fn poll_flags_of_stream(handle: &PacketStreamHandle) -> u8 {
    packet_runtime().map_or(0, |runtime| {
        runtime.shards[handle.shard_id].poll_flags(handle)
    })
}

impl PacketShard {
    /// What is ready now.
    fn poll_flags(&self, handle: &PacketStreamHandle) -> u8 {
        self.stack
            .with_ready_state_for_handle(&handle.conn, |ready| {
                let mut flags = 0;
                if ready.rx {
                    flags |= POLL_READABLE;
                }
                // The lane wakes the senders that it turned away.
                if ready.closed || ready.tx && !self.waits_for_tx_lane(handle.local_id) {
                    flags |= POLL_WRITABLE;
                }
                flags
            })
    }
}

impl TcpStream {
    /// Reports to `poller` when the connection becomes ready for what `interest` names,
    /// `POLL_READABLE` or `POLL_WRITABLE` or both. Also reports what is ready now. Closing
    /// the connection ends this.
    pub fn register(&self, poller: &Poller, token: usize, interest: u8) -> Result<(), PollError> {
        let connection = Some(self.handle.conn.clone());
        self.handle.waiters.poll.register(
            Registration::new(poller, connection, token, interest),
            || poll_flags_of_stream(&self.handle),
        )
    }

    /// Changes the token and the interest. Reports again what is ready now.
    pub fn reregister(&self, poller: &Poller, token: usize, interest: u8) -> Result<(), PollError> {
        self.handle
            .waiters
            .poll
            .reregister(poller, token, interest, || {
                poll_flags_of_stream(&self.handle)
            })
    }

    /// A wait that starts after this reports nothing for the connection.
    pub fn deregister(&self, poller: &Poller) -> Result<(), PollError> {
        self.handle.waiters.poll.deregister(poller)
    }
}

impl TcpListener {
    /// Like [`TcpStream::register`], with `POLL_READABLE` when there is a connection to
    /// accept.
    pub fn register(&self, poller: &Poller, token: usize, interest: u8) -> Result<(), PollError> {
        self.poll_slot()?
            .poll
            .register(Registration::new(poller, None, token, interest), || {
                self.poll_flags()
            })
    }

    /// Like [`TcpStream::reregister`].
    pub fn reregister(&self, poller: &Poller, token: usize, interest: u8) -> Result<(), PollError> {
        self.poll_slot()?
            .poll
            .reregister(poller, token, interest, || self.poll_flags())
    }

    /// Like [`TcpStream::deregister`].
    pub fn deregister(&self, poller: &Poller) -> Result<(), PollError> {
        self.poll_slot()?.poll.deregister(poller)
    }

    fn poll_slot(&self) -> Result<Arc<PacketListenerWaiters>, PollError> {
        // An open listener always has them.
        packet_listener_waiters(self.listener_id).map_err(|_| PollError::NotRegistered)
    }

    fn poll_flags(&self) -> u8 {
        let accepts =
            packet_runtime().is_ok_and(|runtime| runtime.listener_has_accepted(self.listener_id));
        if accepts { POLL_READABLE } else { 0 }
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{
        drain_tx_ring_as_host, tcp_ipv4_data_test_frame, try_send_byte, with_sending_streams,
    };
    use super::*;

    const BOTH: u8 = POLL_READABLE | POLL_WRITABLE;

    fn register(
        poller: &Poller,
        shard: &PacketShard,
        stream: &PacketStreamHandle,
        token: usize,
        interest: u8,
    ) {
        stream
            .waiters
            .poll
            .register(
                Registration::new(poller, Some(stream.conn.clone()), token, interest),
                || shard.poll_flags(stream),
            )
            .expect("register");
    }

    fn events(poller: &Poller) -> Vec<(usize, u8)> {
        let mut events = [PollEvent::default(); 8];
        let count = poller.take_events(&mut events);
        events[..count].iter().map(|e| (e.token, e.flags)).collect()
    }

    /// A frame from the client of stream `index`, whose own data starts at `offset`.
    fn receive(shard: &PacketShard, index: u16, offset: u32, ack: u32, flags: u16, data: &[u8]) {
        let mut frame = tcp_ipv4_data_test_frame(1001 + offset, ack, flags, data);
        frame[34..36].copy_from_slice(&(2000 + index).to_be_bytes());
        let mut signals = PacketDeferredSignals::default();
        let (_, progress) = shard.stack.process_frame_progress(&frame, packet_now_us());
        shard.signal_tcp_progress(progress, &mut signals);
        signals.fire();
    }

    /// What the client acknowledges when it has received everything that was sent.
    fn next_ack(shard: &PacketShard, stream: &PacketStreamHandle) -> u32 {
        shard.stack.send_next_for_test(&stream.conn)
    }

    fn read(shard: &PacketShard, stream: &PacketStreamHandle) -> Option<usize> {
        shard
            .stack
            .try_recv_handle(&stream.conn, &mut [0; 64], packet_now_us())
            .expect("receive")
    }

    #[test]
    fn a_connection_is_reported_when_it_becomes_ready() {
        with_sending_streams(1, 2, |shard, streams| {
            let poller = Poller::new();
            register(&poller, shard, &streams[0], 7, BOTH);
            // It can send from the start. Nothing else is registered.
            assert_eq!(events(&poller), [(7, POLL_WRITABLE)]);
            let ack = next_ack(shard, &streams[0]);
            receive(shard, 1, 0, next_ack(shard, &streams[1]), 0x18, b"other");
            assert_eq!(events(&poller), []);

            receive(shard, 0, 0, ack, 0x18, b"one");
            receive(shard, 0, 3, ack, 0x18, b"two");
            assert_eq!(events(&poller), [(7, POLL_READABLE)]);
            assert_eq!(read(shard, &streams[0]), Some(6));
            assert_eq!(read(shard, &streams[0]), None);
            receive(shard, 0, 6, ack, 0x18, b"three");
            assert_eq!(events(&poller), [(7, POLL_READABLE)]);

            // The end is news although the data is still there.
            receive(shard, 0, 11, ack, 0x11, b"");
            assert_eq!(events(&poller), [(7, POLL_READABLE | POLL_READ_CLOSED)]);
            assert_eq!(read(shard, &streams[0]), Some(5));
            assert_eq!(read(shard, &streams[0]), Some(0));
        });
    }

    #[test]
    fn a_reset_is_reported_to_readers_and_writers() {
        with_sending_streams(1, 2, |shard, streams| {
            let poller = Poller::new();
            let closed = POLL_READ_CLOSED | POLL_WRITE_CLOSED | POLL_ERROR;
            for (index, interest) in [(0, POLL_READABLE), (1, POLL_WRITABLE)] {
                let stream = &streams[index];
                register(&poller, shard, stream, index, interest);
                let _ = events(&poller);
                receive(shard, index as u16, 0, next_ack(shard, stream), 0x14, b"");
                assert_eq!(events(&poller), [(index, interest | closed)]);
            }
        });
    }

    #[test]
    fn registering_reports_what_is_ready_already() {
        with_sending_streams(1, 1, |shard, streams| {
            let stream = &streams[0];
            let poller = Poller::new();
            receive(shard, 0, 0, next_ack(shard, stream), 0x18, b"data");
            register(&poller, shard, stream, 1, POLL_READABLE);
            assert_eq!(events(&poller), [(1, POLL_READABLE)]);

            let slot = &stream.waiters.poll;
            let ready = || shard.poll_flags(stream);
            slot.reregister(&poller, 2, POLL_WRITABLE, ready).unwrap();
            assert_eq!(events(&poller), [(2, POLL_WRITABLE)]);
            slot.reregister(&poller, 3, BOTH, ready).unwrap();
            assert_eq!(events(&poller), [(3, BOTH)]);
        });
    }

    #[test]
    fn a_sender_that_the_lane_turned_away_is_reported_when_there_is_room() {
        with_sending_streams(1, 2, |shard, streams| {
            let poller = Poller::new();
            while try_send_byte(shard, &streams[0]).is_some() {}
            assert_eq!(try_send_byte(shard, &streams[1]), None);
            // The connection could send, but the lane cannot.
            register(&poller, shard, &streams[1], 5, BOTH);
            shard.poll_report().signals.fire();
            assert_eq!(events(&poller), []);

            drain_tx_ring_as_host();
            shard.poll_report().signals.fire();
            assert_eq!(events(&poller), [(5, POLL_WRITABLE)]);
        });
    }

    #[test]
    fn a_sender_that_another_one_was_in_the_way_of_is_reported_after_it() {
        with_sending_streams(1, 1, |shard, streams| {
            let poller = Poller::new();
            let slot = &streams[0].waiters.poll;
            register(&poller, shard, &streams[0], 5, BOTH);
            let _ = events(&poller);

            slot.after_send(true, || true);
            slot.after_send(false, || false);
            assert_eq!(events(&poller), []);
            // The other sender is done.
            slot.after_send(true, || true);
            assert_eq!(events(&poller), [(5, POLL_WRITABLE)]);
            slot.after_send(true, || true);
            assert_eq!(events(&poller), []);
            // The other one finished before this one was remembered.
            slot.after_send(false, || true);
            assert_eq!(events(&poller), [(5, POLL_WRITABLE)]);
        });
    }

    #[test]
    fn nothing_is_reported_after_deregistering() {
        with_sending_streams(1, 3, |shard, streams| {
            let poller = Poller::new();
            let other = Poller::new();
            for (token, stream) in streams.iter().enumerate() {
                register(&poller, shard, stream, token, BOTH);
            }
            let slot = &streams[0].waiters.poll;
            assert_eq!(slot.deregister(&other), Err(PollError::NotRegistered));
            slot.deregister(&poller).unwrap();
            assert_eq!(slot.deregister(&poller), Err(PollError::NotRegistered));
            streams[1].waiters.poll.close();
            // Both were on the list already.
            assert_eq!(events(&poller), [(2, POLL_WRITABLE)]);
            receive(shard, 0, 0, next_ack(shard, &streams[0]), 0x18, b"data");
            assert_eq!(events(&poller), []);

            register(&other, shard, &streams[0], 9, POLL_READABLE);
            assert_eq!(events(&other), [(9, POLL_READABLE)]);
            let again = Registration::new(&poller, None, 1, BOTH);
            assert_eq!(
                slot.register(again, || BOTH),
                Err(PollError::AlreadyRegistered)
            );
            // Another poller can take over from one that is gone.
            drop(other);
            register(&poller, shard, &streams[0], 4, POLL_READABLE);
            assert_eq!(events(&poller), [(4, POLL_READABLE)]);
        });
    }

    #[test]
    fn events_that_do_not_fit_stay_in_their_order() {
        let poller = Poller::new();
        let wakers: Vec<_> = (0..5).map(|token| poller.waker(token)).collect();
        for waker in wakers.iter().chain(&wakers) {
            waker.wake();
        }
        let mut first = [PollEvent::default(); 2];
        assert_eq!(poller.take_events(&mut first), 2);
        assert_eq!(first.map(|event| event.token), [0, 1]);
        // It goes to the end of the list, and a dropped one leaves it.
        wakers[0].wake();
        let mut wakers = wakers.into_iter();
        let kept = [wakers.next(), wakers.next(), wakers.next()];
        drop(wakers);
        assert_eq!(events(&poller), [(2, POLL_READABLE), (0, POLL_READABLE)]);
        drop(kept);
    }

    #[test]
    fn a_dropped_poller_frees_its_registrations() {
        let poller = Poller::new();
        let shared = Arc::downgrade(&poller.shared);
        let waker = poller.waker(1);
        waker.wake();
        drop(poller);
        waker.wake();
        drop(waker);
        assert!(shared.upgrade().is_none());
    }
}
