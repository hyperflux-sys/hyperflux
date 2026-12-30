use crate::io;
use crate::sys::pal::abi;

/// Always at its end: a VM has no standard input.
pub struct Stdin;
/// The console of the VM.
pub struct Stdout;
pub type Stderr = Stdout;

impl Stdin {
    pub const fn new() -> Stdin {
        Stdin
    }
}

impl io::Read for Stdin {
    fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}

impl Stdout {
    pub const fn new() -> Stdout {
        Stdout
    }
}

impl io::Write for Stdout {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // SAFETY: the slice can be read.
        unsafe { abi::fluxos_console_write(bytes.as_ptr(), bytes.len()) };
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub const STDIN_BUF_SIZE: usize = 0;

pub fn is_ebadf(_: &io::Error) -> bool {
    false
}

/// Puts a panic message after `PANIC: `, where the host looks for it.
pub struct PanicOutput {
    started: bool,
}

impl io::Write for PanicOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut message = bytes;
        if !self.started {
            self.started = true;
            Stdout.write_all(b"\nPANIC: ")?;
            // `std` starts the message on a new line.
            message = bytes.strip_prefix(b"\n").unwrap_or(bytes);
        }
        Stdout.write_all(message)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub fn panic_output() -> Option<impl io::Write> {
    Some(PanicOutput { started: false })
}
