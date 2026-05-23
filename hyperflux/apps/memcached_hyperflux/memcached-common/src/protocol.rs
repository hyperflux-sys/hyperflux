use alloc::vec::Vec;

pub const HEADER_LEN: usize = 24;
pub const REQUEST_MAGIC: u8 = 0x80;
pub const RESPONSE_MAGIC: u8 = 0x81;
pub const GET_FLAGS_EXTRAS_LEN: usize = 4;
pub const RESPONSE_TIMING_EXTRAS_V1_LEN: usize = 32;
pub const RESPONSE_TIMING_EXTRAS_LEN: usize = 40;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Opcode {
    Get = 0x00,
    Set = 0x01,
    Delete = 0x04,
    Quit = 0x07,
    Noop = 0x0a,
}

impl Opcode {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0x00 => Some(Self::Get),
            0x01 => Some(Self::Set),
            0x04 => Some(Self::Delete),
            0x07 => Some(Self::Quit),
            0x0a => Some(Self::Noop),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u16)]
pub enum Status {
    NoError = 0x0000,
    KeyNotFound = 0x0001,
    KeyExists = 0x0002,
    ValueTooLarge = 0x0003,
    InvalidArguments = 0x0004,
    ItemNotStored = 0x0005,
    UnknownCommand = 0x0081,
    OutOfMemory = 0x0082,
}

impl Status {
    pub fn from_u16(v: u16) -> Option<Self> {
        match v {
            0x0000 => Some(Self::NoError),
            0x0001 => Some(Self::KeyNotFound),
            0x0002 => Some(Self::KeyExists),
            0x0003 => Some(Self::ValueTooLarge),
            0x0004 => Some(Self::InvalidArguments),
            0x0005 => Some(Self::ItemNotStored),
            0x0081 => Some(Self::UnknownCommand),
            0x0082 => Some(Self::OutOfMemory),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoError => "success",
            Self::KeyNotFound => "not_found",
            Self::KeyExists => "exists",
            Self::ValueTooLarge => "value_too_large",
            Self::InvalidArguments => "invalid",
            Self::ItemNotStored => "not_stored",
            Self::UnknownCommand => "unknown_command",
            Self::OutOfMemory => "oom",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    ShortHeader,
    BadMagic,
    BodyLengthMismatch,
    InvalidExtras,
    InvalidKeyLength,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestHeader {
    pub opcode: u8,
    pub key_len: u16,
    pub extras_len: u8,
    pub data_type: u8,
    pub vbucket: u16,
    pub total_body_len: u32,
    pub opaque: u32,
    pub cas: u64,
}

impl RequestHeader {
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        if bytes.len() < HEADER_LEN {
            return Err(ProtocolError::ShortHeader);
        }
        if bytes[0] != REQUEST_MAGIC {
            return Err(ProtocolError::BadMagic);
        }
        Ok(Self {
            opcode: bytes[1],
            key_len: u16::from_be_bytes([bytes[2], bytes[3]]),
            extras_len: bytes[4],
            data_type: bytes[5],
            vbucket: u16::from_be_bytes([bytes[6], bytes[7]]),
            total_body_len: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            opaque: u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            cas: u64::from_be_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseHeader {
    pub opcode: u8,
    pub key_len: u16,
    pub extras_len: u8,
    pub data_type: u8,
    pub status: Status,
    pub total_body_len: u32,
    pub opaque: u32,
    pub cas: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResponseTiming {
    pub rx_ready_tsc: u64,
    pub recv_done_tsc: u64,
    pub exec_start_tsc: u64,
    pub exec_end_tsc: u64,
    pub reply_start_tsc: u64,
}

impl ResponseTiming {
    pub fn encode(self, out: &mut [u8]) {
        assert!(out.len() >= RESPONSE_TIMING_EXTRAS_LEN);
        out[0..8].copy_from_slice(&self.recv_done_tsc.to_be_bytes());
        out[8..16].copy_from_slice(&self.exec_start_tsc.to_be_bytes());
        out[16..24].copy_from_slice(&self.exec_end_tsc.to_be_bytes());
        out[24..32].copy_from_slice(&self.reply_start_tsc.to_be_bytes());
        out[32..40].copy_from_slice(&self.rx_ready_tsc.to_be_bytes());
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < RESPONSE_TIMING_EXTRAS_V1_LEN {
            return None;
        }
        Some(Self {
            recv_done_tsc: u64::from_be_bytes(bytes[0..8].try_into().ok()?),
            exec_start_tsc: u64::from_be_bytes(bytes[8..16].try_into().ok()?),
            exec_end_tsc: u64::from_be_bytes(bytes[16..24].try_into().ok()?),
            reply_start_tsc: u64::from_be_bytes(bytes[24..32].try_into().ok()?),
            rx_ready_tsc: if bytes.len() >= RESPONSE_TIMING_EXTRAS_LEN {
                u64::from_be_bytes(bytes[32..40].try_into().ok()?)
            } else {
                0
            },
        })
    }
}

impl ResponseHeader {
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        if bytes.len() < HEADER_LEN {
            return Err(ProtocolError::ShortHeader);
        }
        if bytes[0] != RESPONSE_MAGIC {
            return Err(ProtocolError::BadMagic);
        }
        let status_raw = u16::from_be_bytes([bytes[6], bytes[7]]);
        Ok(Self {
            opcode: bytes[1],
            key_len: u16::from_be_bytes([bytes[2], bytes[3]]),
            extras_len: bytes[4],
            data_type: bytes[5],
            status: Status::from_u16(status_raw).unwrap_or(Status::InvalidArguments),
            total_body_len: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            opaque: u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            cas: u64::from_be_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request<'a> {
    Get {
        key: &'a [u8],
    },
    Set {
        key: &'a [u8],
        value: &'a [u8],
        flags: u32,
        expiration: u32,
    },
    Delete {
        key: &'a [u8],
    },
    Noop,
    Quit,
    Unknown,
}

pub fn parse_request<'a>(
    header: RequestHeader,
    body: &'a [u8],
) -> Result<Request<'a>, ProtocolError> {
    if body.len() != header.total_body_len as usize {
        return Err(ProtocolError::BodyLengthMismatch);
    }
    if header.data_type != 0 {
        return Err(ProtocolError::InvalidExtras);
    }
    let extras_len = header.extras_len as usize;
    let key_len = header.key_len as usize;
    if extras_len + key_len > body.len() {
        return Err(ProtocolError::InvalidKeyLength);
    }
    let extras = &body[..extras_len];
    let key = &body[extras_len..extras_len + key_len];
    let value = &body[extras_len + key_len..];

    match Opcode::from_u8(header.opcode) {
        Some(Opcode::Get) => {
            if header.cas != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            if extras_len != 0 || key.is_empty() || !value.is_empty() {
                return Err(ProtocolError::InvalidExtras);
            }
            Ok(Request::Get { key })
        }
        Some(Opcode::Set) => {
            if header.cas != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            if extras_len != 8 || key.is_empty() {
                return Err(ProtocolError::InvalidExtras);
            }
            let flags = u32::from_be_bytes([extras[0], extras[1], extras[2], extras[3]]);
            let expiration = u32::from_be_bytes([extras[4], extras[5], extras[6], extras[7]]);
            Ok(Request::Set {
                key,
                value,
                flags,
                expiration,
            })
        }
        Some(Opcode::Delete) => {
            if header.cas != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            if extras_len != 0 || key.is_empty() || !value.is_empty() {
                return Err(ProtocolError::InvalidExtras);
            }
            Ok(Request::Delete { key })
        }
        Some(Opcode::Noop) => {
            if header.cas != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            if header.total_body_len != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            Ok(Request::Noop)
        }
        Some(Opcode::Quit) => {
            if header.cas != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            if header.total_body_len != 0 {
                return Err(ProtocolError::InvalidExtras);
            }
            Ok(Request::Quit)
        }
        None => Ok(Request::Unknown),
    }
}

pub fn build_request(
    opcode: Opcode,
    opaque: u32,
    extras: &[u8],
    key: &[u8],
    value: &[u8],
) -> Vec<u8> {
    let total = extras.len() + key.len() + value.len();
    assert!(key.len() <= u16::MAX as usize);
    assert!(extras.len() <= u8::MAX as usize);
    let mut out = Vec::with_capacity(HEADER_LEN + total);
    out.push(REQUEST_MAGIC);
    out.push(opcode as u8);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.push(extras.len() as u8);
    out.push(0);
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&opaque.to_be_bytes());
    out.extend_from_slice(&0u64.to_be_bytes());
    out.extend_from_slice(extras);
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    out
}

pub fn build_get_request(opaque: u32, key: &[u8]) -> Vec<u8> {
    build_request(Opcode::Get, opaque, &[], key, &[])
}

pub fn build_delete_request(opaque: u32, key: &[u8]) -> Vec<u8> {
    build_request(Opcode::Delete, opaque, &[], key, &[])
}

pub fn build_set_request(opaque: u32, key: &[u8], value: &[u8], flags: u32) -> Vec<u8> {
    let mut extras = [0u8; 8];
    extras[0..4].copy_from_slice(&flags.to_be_bytes());
    extras[4..8].copy_from_slice(&0u32.to_be_bytes());
    build_request(Opcode::Set, opaque, &extras, key, value)
}

pub fn build_noop_request(opaque: u32) -> Vec<u8> {
    build_request(Opcode::Noop, opaque, &[], &[], &[])
}

pub fn build_quit_request(opaque: u32) -> Vec<u8> {
    build_request(Opcode::Quit, opaque, &[], &[], &[])
}

pub fn build_response(
    opcode: u8,
    status: Status,
    opaque: u32,
    extras: &[u8],
    key: &[u8],
    value: &[u8],
) -> Vec<u8> {
    let total = extras.len() + key.len() + value.len();
    let mut out = Vec::with_capacity(HEADER_LEN + total);
    out.push(RESPONSE_MAGIC);
    out.push(opcode);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.push(extras.len() as u8);
    out.push(0);
    out.extend_from_slice(&(status as u16).to_be_bytes());
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&opaque.to_be_bytes());
    out.extend_from_slice(&0u64.to_be_bytes());
    out.extend_from_slice(extras);
    out.extend_from_slice(key);
    out.extend_from_slice(value);
    out
}

pub fn build_get_response(status: Status, opaque: u32, flags: u32, value: &[u8]) -> Vec<u8> {
    if status == Status::NoError {
        build_response(
            Opcode::Get as u8,
            status,
            opaque,
            &flags.to_be_bytes(),
            &[],
            value,
        )
    } else {
        build_response(Opcode::Get as u8, status, opaque, &[], &[], &[])
    }
}

pub fn build_timed_response(
    opcode: u8,
    status: Status,
    opaque: u32,
    timing: ResponseTiming,
) -> Vec<u8> {
    let mut extras = [0u8; RESPONSE_TIMING_EXTRAS_LEN];
    timing.encode(&mut extras);
    build_response(opcode, status, opaque, &extras, &[], &[])
}

pub fn build_timed_get_response(
    status: Status,
    opaque: u32,
    flags: u32,
    value: &[u8],
    timing: ResponseTiming,
) -> Vec<u8> {
    if status == Status::NoError {
        let mut extras = [0u8; GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_LEN];
        extras[0..GET_FLAGS_EXTRAS_LEN].copy_from_slice(&flags.to_be_bytes());
        timing.encode(&mut extras[GET_FLAGS_EXTRAS_LEN..]);
        build_response(Opcode::Get as u8, status, opaque, &extras, &[], value)
    } else {
        build_timed_response(Opcode::Get as u8, status, opaque, timing)
    }
}

fn response_timing_extra_offset_and_len(header: ResponseHeader) -> Option<(usize, usize)> {
    let status = header.status;
    let extras_len = header.extras_len as usize;
    if header.opcode == Opcode::Get as u8
        && status == Status::NoError
        && (extras_len == GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_V1_LEN
            || extras_len == GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_LEN)
    {
        return Some((GET_FLAGS_EXTRAS_LEN, extras_len - GET_FLAGS_EXTRAS_LEN));
    }
    if extras_len == RESPONSE_TIMING_EXTRAS_V1_LEN || extras_len == RESPONSE_TIMING_EXTRAS_LEN {
        return Some((0, extras_len));
    }
    None
}

pub fn response_timing_extra_offset(header: ResponseHeader) -> Option<usize> {
    response_timing_extra_offset_and_len(header).map(|(offset, _)| offset)
}

pub fn response_timing_from_body(header: ResponseHeader, body: &[u8]) -> Option<ResponseTiming> {
    let (offset, len) = response_timing_extra_offset_and_len(header)?;
    ResponseTiming::decode(body.get(offset..offset + len)?)
}

pub fn overwrite_response_timing(response: &mut [u8], timing: ResponseTiming) -> bool {
    if response.len() < HEADER_LEN {
        return false;
    }
    let Ok(header) = ResponseHeader::decode(&response[..HEADER_LEN]) else {
        return false;
    };
    let Some((offset, len)) = response_timing_extra_offset_and_len(header) else {
        return false;
    };
    let start = HEADER_LEN + offset;
    let end = start + len;
    let Some(slice) = response.get_mut(start..end) else {
        return false;
    };
    if len >= RESPONSE_TIMING_EXTRAS_LEN {
        timing.encode(slice);
    } else {
        slice[0..8].copy_from_slice(&timing.recv_done_tsc.to_be_bytes());
        slice[8..16].copy_from_slice(&timing.exec_start_tsc.to_be_bytes());
        slice[16..24].copy_from_slice(&timing.exec_end_tsc.to_be_bytes());
        slice[24..32].copy_from_slice(&timing.reply_start_tsc.to_be_bytes());
    }
    true
}

pub fn build_get_hit_prefix(opaque: u32, flags: u32, value_len: usize) -> [u8; HEADER_LEN + 4] {
    let total = 4usize
        .checked_add(value_len)
        .expect("GET value length overflow");
    assert!(total <= u32::MAX as usize);

    let mut out = [0u8; HEADER_LEN + 4];
    out[0] = RESPONSE_MAGIC;
    out[1] = Opcode::Get as u8;
    out[2..4].copy_from_slice(&0u16.to_be_bytes());
    out[4] = 4;
    out[5] = 0;
    out[6..8].copy_from_slice(&(Status::NoError as u16).to_be_bytes());
    out[8..12].copy_from_slice(&(total as u32).to_be_bytes());
    out[12..16].copy_from_slice(&opaque.to_be_bytes());
    out[16..24].copy_from_slice(&0u64.to_be_bytes());
    out[24..28].copy_from_slice(&flags.to_be_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_set_request() {
        let req = build_set_request(7, b"hello", b"world", 0xfeed);
        let header = RequestHeader::decode(&req[..HEADER_LEN]).unwrap();
        assert_eq!(header.opcode, Opcode::Set as u8);
        assert_eq!(header.key_len, 5);
        assert_eq!(header.extras_len, 8);
        let parsed = parse_request(header, &req[HEADER_LEN..]).unwrap();
        match parsed {
            Request::Set {
                key, value, flags, ..
            } => {
                assert_eq!(key, b"hello");
                assert_eq!(value, b"world");
                assert_eq!(flags, 0xfeed);
            }
            _ => panic!("expected set"),
        }
    }

    #[test]
    fn rejects_bad_magic() {
        let mut req = build_get_request(1, b"k");
        req[0] = 0;
        assert_eq!(
            RequestHeader::decode(&req[..HEADER_LEN]).unwrap_err(),
            ProtocolError::BadMagic
        );
    }

    #[test]
    fn response_status_round_trips() {
        let rsp = build_response(Opcode::Noop as u8, Status::NoError, 9, &[], &[], &[]);
        let header = ResponseHeader::decode(&rsp[..HEADER_LEN]).unwrap();
        assert_eq!(header.status, Status::NoError);
        assert_eq!(header.opaque, 9);
    }

    #[test]
    fn get_hit_prefix_encodes_header_and_flags() {
        let prefix = build_get_hit_prefix(0x1122_3344, 0xfeed_beef, 256);
        let header = ResponseHeader::decode(&prefix[..HEADER_LEN]).unwrap();
        assert_eq!(header.opcode, Opcode::Get as u8);
        assert_eq!(header.key_len, 0);
        assert_eq!(header.extras_len, 4);
        assert_eq!(header.status, Status::NoError);
        assert_eq!(header.total_body_len, 260);
        assert_eq!(header.opaque, 0x1122_3344);
        assert_eq!(&prefix[HEADER_LEN..], &0xfeed_beefu32.to_be_bytes());
    }

    #[test]
    fn get_miss_response_stays_empty_body() {
        let rsp = build_get_response(Status::KeyNotFound, 7, 0, &[]);
        let header = ResponseHeader::decode(&rsp[..HEADER_LEN]).unwrap();
        assert_eq!(header.status, Status::KeyNotFound);
        assert_eq!(header.extras_len, 0);
        assert_eq!(header.total_body_len, 0);
        assert_eq!(rsp.len(), HEADER_LEN);
    }

    #[test]
    fn timed_get_hit_preserves_value_offset_and_decodes_timing() {
        let timing = ResponseTiming {
            rx_ready_tsc: 5,
            recv_done_tsc: 10,
            exec_start_tsc: 20,
            exec_end_tsc: 30,
            reply_start_tsc: 40,
        };
        let rsp = build_timed_get_response(Status::NoError, 7, 0xfeed_beef, b"value", timing);
        let header = ResponseHeader::decode(&rsp[..HEADER_LEN]).unwrap();
        assert_eq!(
            header.extras_len as usize,
            GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_LEN
        );
        assert_eq!(
            header.total_body_len as usize,
            GET_FLAGS_EXTRAS_LEN + RESPONSE_TIMING_EXTRAS_LEN + b"value".len()
        );
        assert_eq!(
            &rsp[HEADER_LEN..HEADER_LEN + 4],
            &0xfeed_beefu32.to_be_bytes()
        );
        assert_eq!(
            response_timing_from_body(header, &rsp[HEADER_LEN..]).unwrap(),
            timing
        );
        assert_eq!(&rsp[HEADER_LEN + header.extras_len as usize..], b"value");
    }

    #[test]
    fn timed_response_can_be_patched_before_send() {
        let initial = ResponseTiming {
            rx_ready_tsc: 1,
            recv_done_tsc: 1,
            exec_start_tsc: 2,
            exec_end_tsc: 3,
            reply_start_tsc: 0,
        };
        let patched = ResponseTiming {
            reply_start_tsc: 4,
            ..initial
        };
        let mut rsp = build_timed_response(Opcode::Set as u8, Status::NoError, 9, initial);
        assert!(overwrite_response_timing(&mut rsp, patched));
        let header = ResponseHeader::decode(&rsp[..HEADER_LEN]).unwrap();
        assert_eq!(
            response_timing_from_body(header, &rsp[HEADER_LEN..]).unwrap(),
            patched
        );
    }

    #[test]
    fn legacy_timing_extras_decode_without_rx_ready_timestamp() {
        let mut body = [0u8; RESPONSE_TIMING_EXTRAS_V1_LEN];
        body[0..8].copy_from_slice(&10u64.to_be_bytes());
        body[8..16].copy_from_slice(&20u64.to_be_bytes());
        body[16..24].copy_from_slice(&30u64.to_be_bytes());
        body[24..32].copy_from_slice(&40u64.to_be_bytes());
        let header = ResponseHeader {
            opcode: Opcode::Set as u8,
            key_len: 0,
            extras_len: RESPONSE_TIMING_EXTRAS_V1_LEN as u8,
            data_type: 0,
            status: Status::NoError,
            total_body_len: RESPONSE_TIMING_EXTRAS_V1_LEN as u32,
            opaque: 7,
            cas: 0,
        };

        assert_eq!(
            response_timing_from_body(header, &body),
            Some(ResponseTiming {
                rx_ready_tsc: 0,
                recv_done_tsc: 10,
                exec_start_tsc: 20,
                exec_end_tsc: 30,
                reply_start_tsc: 40,
            })
        );
    }

    #[test]
    fn rejects_mismatched_body_length() {
        let req = build_get_request(1, b"k");
        let header = RequestHeader::decode(&req[..HEADER_LEN]).unwrap();
        assert_eq!(
            parse_request(header, &[]).unwrap_err(),
            ProtocolError::BodyLengthMismatch
        );
    }

    #[test]
    fn rejects_nonzero_cas_for_supported_ops() {
        let mut req = build_get_request(1, b"k");
        req[23] = 1;
        let header = RequestHeader::decode(&req[..HEADER_LEN]).unwrap();
        assert_eq!(
            parse_request(header, &req[HEADER_LEN..]).unwrap_err(),
            ProtocolError::InvalidExtras
        );
    }

    #[test]
    fn maps_unknown_opcode_to_unknown_request() {
        let mut req = build_get_request(1, b"k");
        req[1] = 0xff;
        let header = RequestHeader::decode(&req[..HEADER_LEN]).unwrap();
        assert_eq!(
            parse_request(header, &req[HEADER_LEN..]).unwrap(),
            Request::Unknown
        );
    }
}
