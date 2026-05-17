#![no_std]
#![no_main]

use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, thread};

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 22), 9093);
const STOP_DRAIN_OPCODE: u8 = 0x01;
const DRAIN_ACK_OPCODE: u8 = 0x02;
const DRAIN_MAGIC: [u8; 8] = *b"SELFLOOP";
const DRAIN_SCHEMA_VERSION: u32 = 2;
const QUERY_KIND_Q1: u32 = 1;
const DRAIN_RECORD_BYTES: usize = 32;

fn connect_with_retries() -> TcpStream {
    for _ in 0..800 {
        match TcpStream::connect(SERVER_ADDR) {
            Ok(stream) => return stream,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("tpch_packet_drain_client: connect failed");
}

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("drain client send");
        assert!(written > 0, "drain client send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, buf: &mut [u8]) {
    let mut received = 0;
    while received < buf.len() {
        let n = stream
            .recv(&mut buf[received..])
            .expect("drain client recv");
        assert!(n > 0, "drain server closed early");
        received += n;
    }
}

fn le_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().unwrap())
}

fn le_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().unwrap())
}

fn main() {
    serial_println!("tpch_packet_drain_client: starting");
    let stream = connect_with_retries();
    send_all(&stream, &[STOP_DRAIN_OPCODE]);

    let mut header = [0u8; 32];
    recv_exact(&stream, &mut header);
    assert_eq!(&header[0..8], &DRAIN_MAGIC);
    let schema_version = le_u32(&header[8..12]);
    let query_kind = le_u32(&header[12..16]);
    let record_count = le_u32(&header[16..20]);
    let total_wall_tsc = le_u64(&header[24..32]);
    assert_eq!(schema_version, DRAIN_SCHEMA_VERSION);
    assert_eq!(query_kind, QUERY_KIND_Q1);
    assert!(record_count > 0, "drain returned no records");
    assert!(total_wall_tsc > 0, "drain total_wall_tsc must be set");

    let mut record = [0u8; DRAIN_RECORD_BYTES];
    let mut previous_seq = None;
    for _ in 0..record_count {
        recv_exact(&stream, &mut record);
        let seq = le_u32(&record[0..4]);
        if let Some(prev) = previous_seq {
            assert!(seq > prev, "drain record sequence did not increase");
        }
        previous_seq = Some(seq);
        let submit_tsc = le_u64(&record[8..16]);
        let exec_start_tsc = le_u64(&record[16..24]);
        let exec_end_tsc = le_u64(&record[24..32]);
        assert!(submit_tsc > 0, "drain record submit_tsc missing");
        assert!(
            exec_start_tsc >= submit_tsc,
            "drain record exec_start_tsc went backwards"
        );
        assert!(
            exec_end_tsc > exec_start_tsc,
            "drain record made no measured progress"
        );
    }

    send_all(&stream, &[DRAIN_ACK_OPCODE]);
    stream.close();
    serial_println!(
        "tpch_packet_drain_client: success records={} total_wall_tsc={}",
        record_count,
        total_wall_tsc
    );
}
