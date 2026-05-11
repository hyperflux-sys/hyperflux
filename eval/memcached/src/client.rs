use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use memcached_common::protocol::{
    HEADER_LEN, Opcode, ResponseHeader, Status, build_delete_request, build_get_request,
    build_noop_request, build_quit_request, build_set_request,
};
use memcached_common::workload::{Operation, OperationKind, key_for_id, value_for_key};

const CONNECT_RETRY_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Debug)]
pub struct ClientResponse {
    pub status: Status,
    pub flags: u32,
    pub value: Vec<u8>,
    pub opaque: u32,
}

pub struct MemcachedClient {
    stream: TcpStream,
}

impl MemcachedClient {
    pub fn connect(addr: &str, timeout: Duration) -> std::io::Result<Self> {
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

pub fn read_response_from(stream: &mut TcpStream) -> std::io::Result<ClientResponse> {
    let mut header_bytes = [0u8; HEADER_LEN];
    stream.read_exact(&mut header_bytes)?;
    let header = ResponseHeader::decode(&header_bytes).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid memcached response header: {e:?}"),
        )
    })?;
    let mut body = vec![0u8; header.total_body_len as usize];
    stream.read_exact(&mut body)?;

    let extras_len = header.extras_len as usize;
    let flags = if header.opcode == Opcode::Get as u8
        && header.status == Status::NoError
        && extras_len == 4
        && body.len() >= 4
    {
        u32::from_be_bytes([body[0], body[1], body[2], body[3]])
    } else {
        0
    };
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
    })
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
    }
}
