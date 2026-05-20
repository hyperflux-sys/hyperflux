#![no_std]

extern crate alloc;

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::str;

pub const DEFAULT_PORT: u16 = 8080;
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;
pub const DEFAULT_COMPUTE_ITERS: u32 = 32_000;
pub const DEFAULT_MAX_HEADER_BYTES: usize = 8192;
pub const MAX_COMPUTE_ITERS: u32 = 50_000_000;

pub const PLAINTEXT_BODY: &[u8] = b"Hello, World!\n";
pub const JSON_BODY: &[u8] = br#"{"message":"Hello, World!"}"#;
pub const HEALTH_BODY: &[u8] = b"ok\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    pub port: u16,
    pub max_connections: usize,
    pub default_compute_iters: u32,
    pub max_header_bytes: usize,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            default_compute_iters: DEFAULT_COMPUTE_ITERS,
            max_header_bytes: DEFAULT_MAX_HEADER_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endpoint {
    Plaintext,
    Json,
    Compute { iters: u32 },
    Health,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedRequest {
    pub endpoint: Endpoint,
    pub keep_alive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestError {
    Incomplete,
    InvalidUtf8,
    InvalidRequestLine,
    UnsupportedMethod,
    NotFound,
}

impl RequestError {
    pub const fn status(self) -> HttpStatus {
        match self {
            Self::NotFound => HttpStatus::NotFound,
            Self::UnsupportedMethod | Self::InvalidRequestLine | Self::InvalidUtf8 => {
                HttpStatus::BadRequest
            }
            Self::Incomplete => HttpStatus::BadRequest,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpStatus {
    Ok,
    BadRequest,
    NotFound,
}

impl HttpStatus {
    pub const fn code(self) -> u16 {
        match self {
            Self::Ok => 200,
            Self::BadRequest => 400,
            Self::NotFound => 404,
        }
    }

    pub const fn reason(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::BadRequest => "Bad Request",
            Self::NotFound => "Not Found",
        }
    }
}

pub fn parse_run_cfg(bytes: &[u8]) -> Result<RunConfig, &'static str> {
    let text = str::from_utf8(bytes).map_err(|_| "run.cfg is not utf-8")?;
    let mut cfg = RunConfig::default();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err("run.cfg line must be key=value");
        };
        let key = key.trim();
        let value = value.trim();
        match key {
            "port" => cfg.port = parse_u16(value).ok_or("invalid port")?,
            "max_connections" => {
                cfg.max_connections = parse_usize(value).ok_or("invalid max_connections")?
            }
            "default_compute_iters" => {
                cfg.default_compute_iters =
                    clamp_iters(parse_u32(value).ok_or("invalid default_compute_iters")?)
            }
            "max_header_bytes" => {
                cfg.max_header_bytes = parse_usize(value).ok_or("invalid max_header_bytes")?
            }
            _ => return Err("unknown run.cfg key"),
        }
    }
    if cfg.port == 0 {
        return Err("port must be > 0");
    }
    if cfg.max_connections == 0 {
        return Err("max_connections must be > 0");
    }
    if cfg.default_compute_iters == 0 {
        return Err("default_compute_iters must be > 0");
    }
    if cfg.max_header_bytes < 64 {
        return Err("max_header_bytes must be >= 64");
    }
    Ok(cfg)
}

pub fn find_header_end(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| p + 4)
}

pub fn parse_request(header: &[u8], cfg: RunConfig) -> Result<ParsedRequest, RequestError> {
    if find_header_end(header).is_none() {
        return Err(RequestError::Incomplete);
    }
    let text = str::from_utf8(header).map_err(|_| RequestError::InvalidUtf8)?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().ok_or(RequestError::InvalidRequestLine)?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().ok_or(RequestError::InvalidRequestLine)?;
    let target = parts.next().ok_or(RequestError::InvalidRequestLine)?;
    let version = parts.next().ok_or(RequestError::InvalidRequestLine)?;
    if parts.next().is_some() || !version.starts_with("HTTP/1.") {
        return Err(RequestError::InvalidRequestLine);
    }
    if method != "GET" {
        return Err(RequestError::UnsupportedMethod);
    }

    let keep_alive = !has_connection_close(text);
    let endpoint = route_target(target, cfg).ok_or(RequestError::NotFound)?;
    Ok(ParsedRequest {
        endpoint,
        keep_alive,
    })
}

pub fn build_response(endpoint: Endpoint, keep_alive: bool) -> Vec<u8> {
    let mut out = Vec::new();
    build_response_into(endpoint, keep_alive, &mut out);
    out
}

pub fn build_response_into(endpoint: Endpoint, keep_alive: bool, out: &mut Vec<u8>) {
    out.clear();
    match endpoint {
        Endpoint::Plaintext => {
            build_static_response_into(
                HttpStatus::Ok,
                "text/plain",
                PLAINTEXT_BODY,
                keep_alive,
                out,
            );
        }
        Endpoint::Json => {
            build_static_response_into(
                HttpStatus::Ok,
                "application/json",
                JSON_BODY,
                keep_alive,
                out,
            );
        }
        Endpoint::Health => {
            build_static_response_into(HttpStatus::Ok, "text/plain", HEALTH_BODY, false, out);
        }
        Endpoint::Compute { iters } => {
            let result = compute_kernel(iters);
            let body_len = b"{\"result\":".len()
                + decimal_len_u64(result)
                + b",\"iters\":".len()
                + decimal_len_u64(iters as u64)
                + b"}".len();
            append_response_header(
                out,
                HttpStatus::Ok,
                "application/json",
                body_len,
                keep_alive,
            )
            .expect("Vec write cannot fail");
            out.extend_from_slice(b"{\"result\":");
            append_decimal_u64(out, result);
            out.extend_from_slice(b",\"iters\":");
            append_decimal_u64(out, iters as u64);
            out.extend_from_slice(b"}");
        }
    }
}

pub fn build_error_response(status: HttpStatus, keep_alive: bool) -> Vec<u8> {
    let mut out = Vec::new();
    build_error_response_into(status, keep_alive, &mut out);
    out
}

pub fn build_error_response_into(status: HttpStatus, keep_alive: bool, out: &mut Vec<u8>) {
    out.clear();
    let body = match status {
        HttpStatus::BadRequest => b"bad request\n".as_slice(),
        HttpStatus::NotFound => b"not found\n".as_slice(),
        HttpStatus::Ok => b"ok\n".as_slice(),
    };
    build_static_response_into(status, "text/plain", body, keep_alive, out);
}

#[inline(never)]
pub fn compute_kernel(iters: u32) -> u64 {
    let mut a = 0x9e37_79b9_7f4a_7c15u64;
    let mut b = 0xbf58_476d_1ce4_e5b9u64;
    for i in 0..iters {
        a = a.rotate_left(7) ^ b.wrapping_add(i as u64);
        b = b.rotate_right(3).wrapping_mul(0x94d0_49bb_1331_11ebu64) ^ a;
    }
    a ^ b
}

fn build_static_response_into(
    status: HttpStatus,
    content_type: &str,
    body: &[u8],
    keep_alive: bool,
    out: &mut Vec<u8>,
) {
    append_response_header(out, status, content_type, body.len(), keep_alive)
        .expect("Vec write cannot fail");
    out.extend_from_slice(body);
}

fn append_response_header(
    out: &mut Vec<u8>,
    status: HttpStatus,
    content_type: &str,
    content_len: usize,
    keep_alive: bool,
) -> core::fmt::Result {
    use core::fmt::Write;

    let connection = if keep_alive { "keep-alive" } else { "close" };
    write!(
        VecWriter(out),
        "HTTP/1.1 {} {}\r\nServer: hyperflux-webserver\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: {}\r\n\r\n",
        status.code(),
        status.reason(),
        content_type,
        content_len,
        connection
    )
}

struct VecWriter<'a>(&'a mut Vec<u8>);

impl core::fmt::Write for VecWriter<'_> {
    fn write_str(&mut self, s: &str) -> core::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

fn decimal_len_u64(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 10 {
        value /= 10;
        len += 1;
    }
    len
}

fn append_decimal_u64(out: &mut Vec<u8>, mut value: u64) {
    let mut buf = [0u8; 20];
    let mut idx = buf.len();
    loop {
        idx -= 1;
        buf[idx] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[idx..]);
}

fn route_target(target: &str, cfg: RunConfig) -> Option<Endpoint> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path {
        "/" | "/plaintext" => Some(Endpoint::Plaintext),
        "/json" => Some(Endpoint::Json),
        "/healthz" => Some(Endpoint::Health),
        "/compute" => Some(Endpoint::Compute {
            iters: parse_iters_query(query).unwrap_or(cfg.default_compute_iters),
        }),
        _ => None,
    }
}

fn parse_iters_query(query: &str) -> Option<u32> {
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=')?;
        if key == "iters" {
            return parse_u32(value).map(clamp_iters).filter(|v| *v > 0);
        }
    }
    None
}

const fn clamp_iters(value: u32) -> u32 {
    if value > MAX_COMPUTE_ITERS {
        MAX_COMPUTE_ITERS
    } else {
        value
    }
}

fn has_connection_close(text: &str) -> bool {
    text.lines().any(|line| {
        let Some((key, value)) = line.split_once(':') else {
            return false;
        };
        eq_ignore_ascii_case(key.trim(), "connection")
            && value
                .split(',')
                .any(|token| eq_ignore_ascii_case(token.trim(), "close"))
    })
}

fn eq_ignore_ascii_case(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .all(|(x, y)| x.eq_ignore_ascii_case(&y))
}

fn parse_u16(value: &str) -> Option<u16> {
    let parsed = parse_u32(value)?;
    (parsed <= u16::MAX as u32).then_some(parsed as u16)
}

fn parse_u32(value: &str) -> Option<u32> {
    let mut out = 0u32;
    if value.is_empty() {
        return None;
    }
    for b in value.bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        out = out.checked_mul(10)?.checked_add((b - b'0') as u32)?;
    }
    Some(out)
}

fn parse_usize(value: &str) -> Option<usize> {
    let mut out = 0usize;
    if value.is_empty() {
        return None;
    }
    for b in value.bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        out = out.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    Some(out)
}

pub fn route_name(endpoint: Endpoint) -> &'static str {
    match endpoint {
        Endpoint::Plaintext => "plaintext",
        Endpoint::Json => "json",
        Endpoint::Compute { .. } => "compute",
        Endpoint::Health => "healthz",
    }
}

pub fn endpoint_path(endpoint: Endpoint) -> String {
    match endpoint {
        Endpoint::Plaintext => "/plaintext".to_string(),
        Endpoint::Json => "/json".to_string(),
        Endpoint::Health => "/healthz".to_string(),
        Endpoint::Compute { iters } => format!("/compute?iters={}", iters),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_routes_and_keep_alive() {
        let req = b"GET /compute?iters=123 HTTP/1.1\r\nHost: x\r\n\r\n";
        let parsed = parse_request(req, RunConfig::default()).unwrap();
        assert_eq!(
            parsed,
            ParsedRequest {
                endpoint: Endpoint::Compute { iters: 123 },
                keep_alive: true
            }
        );
    }

    #[test]
    fn defaults_compute_iters_when_query_absent() {
        let cfg = RunConfig {
            default_compute_iters: 77,
            ..RunConfig::default()
        };
        let req = b"GET /compute HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
        let parsed = parse_request(req, cfg).unwrap();
        assert_eq!(parsed.endpoint, Endpoint::Compute { iters: 77 });
        assert!(!parsed.keep_alive);
    }

    #[test]
    fn parses_run_cfg() {
        let cfg = parse_run_cfg(
            b"# webserver\nport=8081\nmax_connections=9\ndefault_compute_iters=42\nmax_header_bytes=4096\n",
        )
        .unwrap();
        assert_eq!(cfg.port, 8081);
        assert_eq!(cfg.max_connections, 9);
        assert_eq!(cfg.default_compute_iters, 42);
        assert_eq!(cfg.max_header_bytes, 4096);
    }

    #[test]
    fn builds_plaintext_response() {
        let rsp = build_response(Endpoint::Plaintext, true);
        let text = core::str::from_utf8(&rsp).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.contains("Content-Length: 14\r\n"));
        assert!(text.ends_with("Hello, World!\n"));
    }

    #[test]
    fn build_response_into_matches_allocating_api() {
        let endpoints = [
            Endpoint::Plaintext,
            Endpoint::Json,
            Endpoint::Health,
            Endpoint::Compute { iters: 123 },
        ];
        let mut out = Vec::new();
        for endpoint in endpoints {
            build_response_into(endpoint, true, &mut out);
            assert_eq!(out, build_response(endpoint, true));
        }
    }
}
