use crate::{Platform, Progress, Session, Store};

/// A connection whose calls block the calling thread.
pub trait Stream {
    /// Waits for data. Returns 0 if the connection is closed or broken.
    fn recv(&mut self, buf: &mut [u8]) -> usize;

    /// When the data of the last `recv` reached this system, or 0 if that is not
    /// known. Called once after each `recv`, and only if replies carry times.
    fn rx_ready(&mut self) -> u64;

    /// Sends all of `buf`. Returns false if the connection is closed or broken.
    fn send_all(&mut self, buf: &[u8]) -> bool;
}

/// Serves one connection on the calling thread until it closes.
pub fn serve<P: Platform>(store: &Store<P>, stream: &mut impl Stream, timing: bool) {
    let mut session = Session::<P>::new(timing);
    loop {
        let len = stream.recv(session.recv_space());
        if len == 0 {
            return;
        }
        let rx_ready = if timing { stream.rx_ready() } else { 0 };
        session.received(len, rx_ready);
        loop {
            let progress = session.process(store);
            let output = session.output();
            let len = output.len();
            if len > 0 && !stream.send_all(output) {
                return;
            }
            session.sent(len);
            match progress {
                Progress::NeedInput => break,
                Progress::OutputFull => {}
                Progress::Close => return,
            }
        }
    }
}
