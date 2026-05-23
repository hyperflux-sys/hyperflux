use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream};
#[cfg(unix)]
use std::os::fd::FromRawFd;
use std::time::{Duration, Instant};

use memcached_common::protocol::ResponseTiming;
use memcached_common::protocol::{
    HEADER_LEN, Opcode, ResponseHeader, Status, build_delete_request, build_get_request,
    build_noop_request, build_quit_request, build_set_request, response_timing_from_body,
};
use memcached_common::workload::{Operation, OperationKind, key_for_id, value_for_key};

const CONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(50);
const RESPONSE_FRAME_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct ClientResponse {
    pub status: Status,
    pub flags: u32,
    pub value: Vec<u8>,
    pub opaque: u32,
    pub server_timing: Option<ResponseTiming>,
}

pub struct MemcachedClient {
    stream: TcpStream,
}

impl MemcachedClient {
    pub fn connect(addr: &str, timeout: Duration) -> std::io::Result<Self> {
        Self::connect_with_local_port(addr, timeout, None)
    }

    pub fn connect_with_local_port(
        addr: &str,
        timeout: Duration,
        local_port: Option<u16>,
    ) -> std::io::Result<Self> {
        if let Some(local_port) = local_port {
            let deadline = Instant::now() + timeout;
            loop {
                match connect_bound_local_port(addr, local_port) {
                    Ok(client) => return Ok(client),
                    Err(e) if Instant::now() < deadline => {
                        if e.kind() != std::io::ErrorKind::TimedOut
                            && e.kind() != std::io::ErrorKind::ConnectionRefused
                        {
                            std::thread::sleep(CONNECT_RETRY_INTERVAL);
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        let deadline = Instant::now() + timeout;
        let socket: SocketAddr = addr.parse().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid memcached address {addr}: {e}"),
            )
        })?;
        loop {
            match TcpStream::connect_timeout(&socket, CONNECT_RETRY_INTERVAL.min(timeout)) {
                Ok(stream) => {
                    stream.set_nodelay(true).ok();
                    return Ok(Self { stream });
                }
                Err(e) if Instant::now() < deadline => {
                    if e.kind() != std::io::ErrorKind::TimedOut
                        && e.kind() != std::io::ErrorKind::ConnectionRefused
                    {
                        std::thread::sleep(CONNECT_RETRY_INTERVAL);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub fn get(&mut self, opaque: u32, key: &[u8]) -> std::io::Result<ClientResponse> {
        self.round_trip(&build_get_request(opaque, key))
    }

    pub fn set(
        &mut self,
        opaque: u32,
        key: &[u8],
        value: &[u8],
        flags: u32,
    ) -> std::io::Result<ClientResponse> {
        self.round_trip(&build_set_request(opaque, key, value, flags))
    }

    pub fn delete(&mut self, opaque: u32, key: &[u8]) -> std::io::Result<ClientResponse> {
        self.round_trip(&build_delete_request(opaque, key))
    }

    pub fn noop(&mut self, opaque: u32) -> std::io::Result<ClientResponse> {
        self.round_trip(&build_noop_request(opaque))
    }

    pub fn quit(&mut self, opaque: u32) -> std::io::Result<ClientResponse> {
        self.round_trip(&build_quit_request(opaque))
    }

    pub fn send_operation(
        &mut self,
        op: &Operation,
        value_bytes: usize,
        seed: u64,
    ) -> std::io::Result<()> {
        let request = operation_request(op, value_bytes, seed);
        self.stream.write_all(&request)
    }

    pub fn read_response(&mut self) -> std::io::Result<ClientResponse> {
        read_response_from(&mut self.stream)
    }

    pub fn try_clone_stream(&self) -> std::io::Result<TcpStream> {
        self.stream.try_clone()
    }

    pub fn execute_operation(
        &mut self,
        op: &Operation,
        value_bytes: usize,
        seed: u64,
    ) -> std::io::Result<ClientResponse> {
        self.send_operation(op, value_bytes, seed)?;
        self.read_response()
    }

    fn round_trip(&mut self, request: &[u8]) -> std::io::Result<ClientResponse> {
        self.stream.write_all(request)?;
        self.read_response()
    }
}

#[cfg(unix)]
fn connect_bound_local_port(addr: &str, local_port: u16) -> std::io::Result<MemcachedClient> {
    let socket: SocketAddr = addr.parse().map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid memcached address {addr}: {e}"),
        )
    })?;
    let SocketAddr::V4(remote) = socket else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "bound local ports are currently supported only for IPv4 endpoints",
        ));
    };
    let stream = unix_connect_bound_ipv4(remote, local_port)?;
    stream.set_nodelay(true).ok();
    Ok(MemcachedClient { stream })
}

#[cfg(not(unix))]
fn connect_bound_local_port(_addr: &str, _local_port: u16) -> std::io::Result<MemcachedClient> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "bound local ports require a Unix-like target",
    ))
}

#[cfg(unix)]
fn unix_connect_bound_ipv4(remote: SocketAddrV4, local_port: u16) -> std::io::Result<TcpStream> {
    use std::ffi::c_void;
    use std::mem;
    use std::os::raw::{c_int, c_uint};

    const AF_INET: c_int = 2;
    const SOCK_STREAM: c_int = 1;
    const IPPROTO_TCP: c_int = 6;
    const SOL_SOCKET: c_int = 1;
    const SO_REUSEADDR: c_int = 2;

    #[repr(C)]
    struct InAddr {
        s_addr: u32,
    }

    #[repr(C)]
    struct SockAddrIn {
        sin_family: u16,
        sin_port: u16,
        sin_addr: InAddr,
        sin_zero: [u8; 8],
    }

    unsafe extern "C" {
        fn socket(domain: c_int, ty: c_int, protocol: c_int) -> c_int;
        fn setsockopt(
            sockfd: c_int,
            level: c_int,
            optname: c_int,
            optval: *const c_void,
            optlen: c_uint,
        ) -> c_int;
        fn bind(sockfd: c_int, addr: *const c_void, addrlen: c_uint) -> c_int;
        fn connect(sockfd: c_int, addr: *const c_void, addrlen: c_uint) -> c_int;
        fn close(fd: c_int) -> c_int;
    }

    fn sockaddr(addr: Ipv4Addr, port: u16) -> SockAddrIn {
        SockAddrIn {
            sin_family: AF_INET as u16,
            sin_port: port.to_be(),
            sin_addr: InAddr {
                s_addr: u32::from_ne_bytes(addr.octets()),
            },
            sin_zero: [0; 8],
        }
    }

    let fd = unsafe { socket(AF_INET, SOCK_STREAM, IPPROTO_TCP) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }

    let reuse: c_int = 1;
    let reuse_len = mem::size_of::<c_int>() as c_uint;
    let _ = unsafe {
        setsockopt(
            fd,
            SOL_SOCKET,
            SO_REUSEADDR,
            &reuse as *const c_int as *const c_void,
            reuse_len,
        )
    };

    let local = sockaddr(Ipv4Addr::UNSPECIFIED, local_port);
    let addr_len = mem::size_of::<SockAddrIn>() as c_uint;
    if unsafe { bind(fd, &local as *const SockAddrIn as *const c_void, addr_len) } != 0 {
        let error = std::io::Error::last_os_error();
        unsafe {
            close(fd);
        }
        return Err(error);
    }

    let remote = sockaddr(*remote.ip(), remote.port());
    if unsafe { connect(fd, &remote as *const SockAddrIn as *const c_void, addr_len) } != 0 {
        let error = std::io::Error::last_os_error();
        unsafe {
            close(fd);
        }
        return Err(error);
    }

    Ok(unsafe { TcpStream::from_raw_fd(fd) })
}

pub fn read_response_from(stream: &mut TcpStream) -> std::io::Result<ClientResponse> {
    let mut header_bytes = [0u8; HEADER_LEN];
    read_exact_retry_timeouts(
        stream,
        &mut header_bytes,
        RESPONSE_FRAME_TIMEOUT,
        ResponseReadContext::header(),
    )?;
    let header = ResponseHeader::decode(&header_bytes).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid memcached response header: {e:?}; bytes={header_bytes:02x?}"),
        )
    })?;
    let mut body = vec![0u8; header.total_body_len as usize];
    read_exact_retry_timeouts(
        stream,
        &mut body,
        RESPONSE_FRAME_TIMEOUT,
        ResponseReadContext::body(header),
    )?;

    let extras_len = header.extras_len as usize;
    let flags = if header.opcode == Opcode::Get as u8
        && header.status == Status::NoError
        && extras_len >= 4
        && body.len() >= 4
    {
        u32::from_be_bytes([body[0], body[1], body[2], body[3]])
    } else {
        0
    };
    let server_timing = response_timing_from_body(header, &body);
    let value = if body.len() >= extras_len {
        body[extras_len..].to_vec()
    } else {
        Vec::new()
    };

    Ok(ClientResponse {
        status: header.status,
        flags,
        value,
        opaque: header.opaque,
        server_timing,
    })
}

#[derive(Clone, Copy)]
struct ResponseReadContext {
    part: &'static str,
    header: Option<ResponseHeader>,
}

impl ResponseReadContext {
    fn header() -> Self {
        Self {
            part: "header",
            header: None,
        }
    }

    fn body(header: ResponseHeader) -> Self {
        Self {
            part: "body",
            header: Some(header),
        }
    }

    fn describe(self, bytes_read: usize, remaining: usize, timeout: Duration) -> String {
        let timeout_s = timeout.as_secs_f64();
        match self.header {
            Some(header) => format!(
                "memcached response {} opaque={} opcode=0x{:02x} status={:?} total_body_len={} bytes_read={} remaining={} frame_timeout_s={timeout_s:.3}",
                self.part,
                header.opaque,
                header.opcode,
                header.status,
                header.total_body_len,
                bytes_read,
                remaining,
            ),
            None => format!(
                "memcached response {} bytes_read={} remaining={} frame_timeout_s={timeout_s:.3}",
                self.part, bytes_read, remaining,
            ),
        }
    }
}

fn read_exact_retry_timeouts(
    stream: &mut TcpStream,
    mut buf: &mut [u8],
    frame_timeout: Duration,
    context: ResponseReadContext,
) -> std::io::Result<()> {
    let deadline = Instant::now() + frame_timeout;
    let original_len = buf.len();
    while !buf.is_empty() {
        match stream.read(buf) {
            Ok(0) => {
                let bytes_read = original_len.saturating_sub(buf.len());
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "connection closed while reading {}",
                        context.describe(bytes_read, buf.len(), frame_timeout)
                    ),
                ));
            }
            Ok(n) => {
                let tmp = buf;
                buf = &mut tmp[n..];
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                if Instant::now() >= deadline {
                    let bytes_read = original_len.saturating_sub(buf.len());
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            "timed out assembling {}",
                            context.describe(bytes_read, buf.len(), frame_timeout)
                        ),
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn operation_request(op: &Operation, value_bytes: usize, seed: u64) -> Vec<u8> {
    let key = key_for_id(op.key_id);
    let opaque = op.request_id as u32;
    match op.kind {
        OperationKind::Get => build_get_request(opaque, &key),
        OperationKind::Set => {
            let value = value_for_key(op.key_id, value_bytes, seed);
            build_set_request(opaque, &key, &value, 0)
        }
        OperationKind::Noop => build_noop_request(opaque),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    use memcached_common::protocol::{
        ResponseTiming, build_get_hit_prefix, build_timed_get_response,
    };

    #[test]
    fn read_response_retries_timeout_after_partial_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let prefix = build_get_hit_prefix(99, 0xfeed_beef, 5);
            stream.write_all(&prefix).unwrap();
            thread::sleep(Duration::from_millis(30));
            stream.write_all(b"value").unwrap();
        });

        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let rsp = read_response_from(&mut stream).unwrap();

        assert_eq!(rsp.status, Status::NoError);
        assert_eq!(rsp.flags, 0xfeed_beef);
        assert_eq!(rsp.opaque, 99);
        assert_eq!(rsp.value, b"value");
        assert_eq!(rsp.server_timing, None);
        server.join().unwrap();
    }

    #[test]
    fn read_response_parses_hyperflux_timing_extras() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let timing = ResponseTiming {
            rx_ready_tsc: 5,
            recv_done_tsc: 10,
            exec_start_tsc: 20,
            exec_end_tsc: 30,
            reply_start_tsc: 40,
        };
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let response =
                build_timed_get_response(Status::NoError, 77, 0x0102_0304, b"value", timing);
            stream.write_all(&response).unwrap();
        });

        let mut stream = TcpStream::connect(addr).unwrap();
        let rsp = read_response_from(&mut stream).unwrap();

        assert_eq!(rsp.status, Status::NoError);
        assert_eq!(rsp.flags, 0x0102_0304);
        assert_eq!(rsp.opaque, 77);
        assert_eq!(rsp.value, b"value");
        assert_eq!(rsp.server_timing, Some(timing));
        server.join().unwrap();
    }
}
