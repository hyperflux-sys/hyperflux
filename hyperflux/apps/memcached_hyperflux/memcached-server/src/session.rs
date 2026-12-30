use alloc::vec;
use alloc::vec::Vec;
use core::marker::PhantomData;

use memcached_common::protocol::{
    GET_FLAGS_EXTRAS_LEN, HEADER_LEN, Opcode, RESPONSE_TIMING_EXTRAS_LEN,
    RESPONSE_TIMING_REPLY_START, Request, RequestHeader, ResponseTiming, Status, append_response,
    parse_request,
};

use crate::store::ITEM_SIZE_MAX;
use crate::{Platform, Store, StoreGet};

/// The receive buffer of a connection, unless one request needs a larger one.
const RX_BUFFER_BYTES: usize = 4096;
/// `process` stops at this much unsent output, so that a client that sends
/// without reading cannot make the server hold unlimited replies.
const TX_LIMIT_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Progress {
    /// Every complete request is answered. Receive more.
    NeedInput,
    /// Send the output, then call `process` again before receiving.
    OutputFull,
    /// Send the output, then close the connection.
    Close,
}

/// One connection: received bytes go in, reply bytes come out. It does no I/O, so
/// a thread that blocks and an event loop can both drive it.
pub struct Session<P> {
    /// Received bytes that are not processed yet are `rx[start..end]`.
    rx: Vec<u8>,
    start: usize,
    end: usize,
    /// How many bytes from `start` the next request needs, as far as is known.
    need: usize,
    /// Bytes still to discard of a request that is too large.
    skip: usize,
    rx_ready: u64,
    tx: Vec<u8>,
    tx_sent: usize,
    timing: bool,
    /// Where in `tx` the timing extras are that still lack the reply time.
    unstamped: Vec<usize>,
    platform: PhantomData<fn() -> P>,
}

impl<P: Platform> Session<P> {
    /// With `timing`, replies carry the times at which the server handled the
    /// request. Without it, the session never reads the clock.
    pub fn new(timing: bool) -> Self {
        Self {
            rx: vec![0; RX_BUFFER_BYTES],
            start: 0,
            end: 0,
            need: HEADER_LEN,
            skip: 0,
            rx_ready: 0,
            tx: Vec::new(),
            tx_sent: 0,
            timing,
            unstamped: Vec::new(),
            platform: PhantomData,
        }
    }

    /// Where to put the next received bytes. Never empty.
    pub fn recv_space(&mut self) -> &mut [u8] {
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
            if self.rx.len() > RX_BUFFER_BYTES && self.need <= RX_BUFFER_BYTES {
                self.rx = vec![0; RX_BUFFER_BYTES];
            }
        }
        if self.start + self.need > self.rx.len() {
            self.rx.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
            if self.need > self.rx.len() {
                self.rx.resize(self.need, 0);
            }
        }
        &mut self.rx[self.end..]
    }

    /// Takes the first `len` bytes of `recv_space`. `rx_ready` is when they
    /// reached this system, or 0 if that is not known.
    pub fn received(&mut self, len: usize, rx_ready: u64) {
        self.end += len;
        assert!(self.end <= self.rx.len());
        self.rx_ready = rx_ready;
    }

    /// Answers the complete requests received so far.
    pub fn process(&mut self, store: &Store<P>) -> Progress {
        loop {
            let skipped = self.skip.min(self.end - self.start);
            self.start += skipped;
            self.skip -= skipped;

            if self.tx.len() - self.tx_sent >= TX_LIMIT_BYTES {
                return Progress::OutputFull;
            }

            let input = &self.rx[self.start..self.end];
            if input.len() < HEADER_LEN {
                self.need = HEADER_LEN;
                return Progress::NeedInput;
            }
            let Ok(header) = RequestHeader::decode(input) else {
                return Progress::Close;
            };
            let body_len = header.total_body_len as usize;
            if body_len > ITEM_SIZE_MAX {
                self.start += HEADER_LEN;
                self.skip = body_len;
                self.need = HEADER_LEN;
                self.reply_untimed(header, Status::ValueTooLarge);
                continue;
            }
            let request_len = HEADER_LEN + body_len;
            if input.len() < request_len {
                self.need = request_len;
                return Progress::NeedInput;
            }

            let body = self.start + HEADER_LEN..self.start + request_len;
            self.start = body.end;
            let recv_done = self.now();
            let Ok(request) = parse_request(header, &self.rx[body]) else {
                self.reply_untimed(header, Status::InvalidArguments);
                continue;
            };
            let exec_start = self.now();
            let mut hit = None;
            let status = match request {
                Request::Get { key } => match store.get(key) {
                    StoreGet::Hit { flags, value } => {
                        hit = Some((flags, value));
                        Status::NoError
                    }
                    StoreGet::Miss => Status::KeyNotFound,
                },
                Request::Set {
                    key,
                    value,
                    flags,
                    expiration,
                } => store.set(key, value, flags, expiration),
                Request::Delete { key } => store.delete(key),
                Request::Noop | Request::Quit => Status::NoError,
                Request::Unknown => Status::UnknownCommand,
            };
            let times = ResponseTiming {
                rx_ready_tsc: self.rx_ready,
                recv_done_tsc: recv_done,
                exec_start_tsc: exec_start,
                exec_end_tsc: self.now(),
                reply_start_tsc: 0,
            };
            self.reply(
                header,
                status,
                hit.as_ref().map(|(f, v)| (*f, &v[..])),
                times,
            );
            if header.opcode == Opcode::Quit as u8 {
                return Progress::Close;
            }
        }
    }

    /// The replies to send now.
    pub fn output(&mut self) -> &[u8] {
        if !self.unstamped.is_empty() {
            let reply_start = P::now().to_be_bytes();
            for timing in self.unstamped.drain(..) {
                let at = timing + RESPONSE_TIMING_REPLY_START;
                self.tx[at..at + reply_start.len()].copy_from_slice(&reply_start);
            }
        }
        &self.tx[self.tx_sent..]
    }

    /// Drops the first `len` bytes of `output`, which are sent.
    pub fn sent(&mut self, len: usize) {
        self.tx_sent += len;
        assert!(self.tx_sent <= self.tx.len());
        if self.tx_sent < self.tx.len() {
            return;
        }
        self.tx_sent = 0;
        if self.tx.capacity() > 2 * TX_LIMIT_BYTES {
            self.tx = Vec::new();
        } else {
            self.tx.clear();
        }
    }

    fn now(&self) -> u64 {
        if self.timing { P::now() } else { 0 }
    }

    fn reply_untimed(&mut self, header: RequestHeader, status: Status) {
        append_response(
            &mut self.tx,
            header.opcode,
            status,
            header.opaque,
            &[],
            &[],
            &[],
        );
    }

    fn reply(
        &mut self,
        header: RequestHeader,
        status: Status,
        hit: Option<(u32, &[u8])>,
        times: ResponseTiming,
    ) {
        let mut extras = [0u8; GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_LEN];
        let mut extras_len = 0;
        let mut value: &[u8] = &[];
        if let Some((flags, hit_value)) = hit {
            extras[..GET_FLAGS_EXTRAS_LEN].copy_from_slice(&flags.to_be_bytes());
            extras_len = GET_FLAGS_EXTRAS_LEN;
            value = hit_value;
        }
        if self.timing {
            times.encode(&mut extras[extras_len..]);
            self.unstamped.push(self.tx.len() + HEADER_LEN + extras_len);
            extras_len += RESPONSE_TIMING_EXTRAS_LEN;
        }
        append_response(
            &mut self.tx,
            header.opcode,
            status,
            header.opaque,
            &extras[..extras_len],
            &[],
            value,
        );
    }
}

#[cfg(test)]
mod tests {
    use memcached_common::protocol::{
        ResponseHeader, build_delete_request, build_get_request, build_noop_request,
        build_quit_request, build_request, build_set_request, response_timing_from_body,
    };

    use super::*;
    use crate::testing::{TestPlatform, clock_reads};

    fn store() -> Store<TestPlatform> {
        Store::new(8 * 1024 * 1024, 8, 4)
    }

    /// Gives `input` to the session in pieces of `piece` bytes at most and sends
    /// `piece` bytes at a time. Returns all output and whether the session closed.
    fn drive(
        session: &mut Session<TestPlatform>,
        store: &Store<TestPlatform>,
        mut input: &[u8],
        piece: usize,
    ) -> (Vec<u8>, bool) {
        let mut output = Vec::new();
        while !input.is_empty() {
            let space = session.recv_space();
            let len = input.len().min(space.len()).min(piece);
            assert!(len > 0, "no space to receive");
            space[..len].copy_from_slice(&input[..len]);
            input = &input[len..];
            session.received(len, 5);
            loop {
                let progress = session.process(store);
                loop {
                    let pending = session.output();
                    if pending.is_empty() {
                        break;
                    }
                    let len = pending.len().min(piece);
                    output.extend_from_slice(&pending[..len]);
                    session.sent(len);
                }
                match progress {
                    Progress::NeedInput => break,
                    Progress::OutputFull => {}
                    Progress::Close => return (output, true),
                }
            }
        }
        (output, false)
    }

    fn responses(mut bytes: &[u8]) -> Vec<(ResponseHeader, Vec<u8>)> {
        let mut out = Vec::new();
        while !bytes.is_empty() {
            let header = ResponseHeader::decode(bytes).unwrap();
            let end = HEADER_LEN + header.total_body_len as usize;
            out.push((header, bytes[HEADER_LEN..end].to_vec()));
            bytes = &bytes[end..];
        }
        out
    }

    fn statuses(bytes: &[u8]) -> Vec<(u32, Status)> {
        responses(bytes)
            .iter()
            .map(|(header, _)| (header.opaque, header.status))
            .collect()
    }

    #[test]
    fn answers_do_not_depend_on_how_the_bytes_arrive() {
        let large = vec![3u8; 3 * RX_BUFFER_BYTES];
        let mut unknown = build_noop_request(8);
        unknown[1] = 0x55;
        let input = [
            build_get_request(1, b"key"),
            build_set_request(2, b"key", b"value", 0xfeed),
            build_get_request(3, b"key"),
            build_set_request(4, b"large", &large, 0),
            build_get_request(5, b"large"),
            build_delete_request(6, b"key"),
            build_get_request(7, b"key"),
            unknown,
            build_noop_request(9),
        ]
        .concat();

        for piece in [1, 7, HEADER_LEN, 100, RX_BUFFER_BYTES, usize::MAX] {
            let (output, closed) = drive(&mut Session::new(false), &store(), &input, piece);
            assert!(!closed);
            assert_eq!(
                statuses(&output),
                [
                    (1, Status::KeyNotFound),
                    (2, Status::NoError),
                    (3, Status::NoError),
                    (4, Status::NoError),
                    (5, Status::NoError),
                    (6, Status::NoError),
                    (7, Status::KeyNotFound),
                    (8, Status::UnknownCommand),
                    (9, Status::NoError),
                ],
                "pieces of {piece} bytes"
            );
            let responses = responses(&output);
            assert_eq!(
                responses[2].1,
                [&0xfeedu32.to_be_bytes()[..], b"value"].concat()
            );
            assert_eq!(responses[4].1[GET_FLAGS_EXTRAS_LEN..], large);
        }
    }

    #[test]
    fn replies_to_buffered_requests_leave_together() {
        let store = store();
        let mut session = Session::<TestPlatform>::new(false);
        let input = [build_noop_request(1), build_noop_request(2)].concat();
        session.recv_space()[..input.len()].copy_from_slice(&input);
        session.received(input.len(), 0);
        assert_eq!(session.process(&store), Progress::NeedInput);
        assert_eq!(session.output().len(), 2 * HEADER_LEN);
    }

    #[test]
    fn replies_carry_times_only_if_asked() {
        let input = [
            build_set_request(1, b"key", b"value", 7),
            build_get_request(2, b"key"),
            build_get_request(3, b"missing"),
        ]
        .concat();

        let (output, _) = drive(&mut Session::new(true), &store(), &input, usize::MAX);
        let timed = responses(&output);
        assert_eq!(timed.len(), 3);
        let mut previous_end = 0;
        let mut reply_starts = Vec::new();
        for (header, body) in &timed {
            let times = response_timing_from_body(*header, body).unwrap();
            assert_eq!(times.rx_ready_tsc, 5);
            assert!(previous_end < times.recv_done_tsc);
            assert!(times.recv_done_tsc < times.exec_start_tsc);
            assert!(times.exec_start_tsc < times.exec_end_tsc);
            previous_end = times.exec_end_tsc;
            reply_starts.push(times.reply_start_tsc);
        }
        // One send carries all three, after the last of them is done.
        assert!(previous_end < reply_starts[0]);
        assert!(reply_starts.iter().all(|time| *time == reply_starts[0]));
        assert!(timed[1].1.ends_with(b"value"));

        let before = clock_reads();
        let (output, _) = drive(&mut Session::new(false), &store(), &input, usize::MAX);
        assert_eq!(clock_reads(), before);
        let extras: Vec<u8> = responses(&output)
            .iter()
            .map(|(h, _)| h.extras_len)
            .collect();
        assert_eq!(extras, [0, GET_FLAGS_EXTRAS_LEN as u8, 0]);
    }

    #[test]
    fn a_bad_request_does_not_end_the_connection() {
        let bad = build_request(Opcode::Set, 1, &[], b"key", b"no extras");
        let input = [bad, build_noop_request(2)].concat();
        let (output, closed) = drive(&mut Session::new(true), &store(), &input, usize::MAX);
        assert!(!closed);
        assert_eq!(
            statuses(&output),
            [(1, Status::InvalidArguments), (2, Status::NoError)]
        );
    }

    #[test]
    fn a_request_that_is_too_large_is_refused_and_skipped() {
        let value = vec![0u8; ITEM_SIZE_MAX];
        let input = [
            build_set_request(1, b"key", &value, 0),
            build_get_request(2, b"key"),
        ]
        .concat();
        let mut session = Session::new(false);
        let (output, closed) = drive(&mut session, &store(), &input, 10_000);
        assert!(!closed);
        assert_eq!(
            statuses(&output),
            [(1, Status::ValueTooLarge), (2, Status::KeyNotFound)]
        );
        assert_eq!(session.rx.len(), RX_BUFFER_BYTES);
    }

    #[test]
    fn earlier_replies_are_sent_before_the_connection_closes() {
        let input = [build_noop_request(1), vec![0u8; HEADER_LEN]].concat();
        let (output, closed) = drive(&mut Session::new(false), &store(), &input, usize::MAX);
        assert!(closed);
        assert_eq!(statuses(&output), [(1, Status::NoError)]);

        let input = [build_quit_request(1), build_noop_request(2)].concat();
        let (output, closed) = drive(&mut Session::new(false), &store(), &input, usize::MAX);
        assert!(closed);
        assert_eq!(statuses(&output), [(1, Status::NoError)]);
    }

    #[test]
    fn unsent_output_is_limited() {
        let store = store();
        let value = vec![1u8; TX_LIMIT_BYTES / 2];
        assert_eq!(store.set(b"key", &value, 0, 0), Status::NoError);
        let mut session = Session::<TestPlatform>::new(false);
        let input = build_get_request(1, b"key").repeat(3);
        session.recv_space()[..input.len()].copy_from_slice(&input);
        session.received(input.len(), 0);

        assert_eq!(session.process(&store), Progress::OutputFull);
        let len = session.output().len();
        assert_eq!(responses(session.output()).len(), 2);
        session.sent(len - 1);
        assert_eq!(session.output().len(), 1);
        session.sent(1);
        assert_eq!(session.process(&store), Progress::NeedInput);
        assert_eq!(responses(session.output()).len(), 1);
    }

    #[test]
    fn a_large_request_does_not_keep_its_buffer() {
        let store = store();
        let mut session = Session::<TestPlatform>::new(false);
        let value = vec![1u8; 10 * RX_BUFFER_BYTES];
        drive(
            &mut session,
            &store,
            &build_set_request(1, b"key", &value, 0),
            usize::MAX,
        );
        assert!(session.rx.len() > RX_BUFFER_BYTES);
        assert_eq!(session.recv_space().len(), RX_BUFFER_BYTES);
    }
}
