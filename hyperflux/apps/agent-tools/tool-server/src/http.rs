//! As much of HTTP/1.1 as an agent needs to post messages.

use std::io::{self, Read, Write};

const MAX_HEAD: usize = 16 << 10;
const MAX_HEADERS: usize = 64;
const MAX_BODY: usize = 1 << 20;

pub struct Request<'a> {
    pub method: &'a str,
    pub path: &'a str,
    headers: &'a [httparse::Header<'a>],
    pub body: &'a [u8],
}

impl<'a> Request<'a> {
    pub fn header(&self, name: &str) -> Option<&'a [u8]> {
        find_header(self.headers, name)
    }

    #[cfg(test)]
    pub fn new(
        method: &'a str,
        path: &'a str,
        headers: &'a [httparse::Header<'a>],
        body: &'a [u8],
    ) -> Self {
        Self {
            method,
            path,
            headers,
            body,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    /// JSON, or nothing.
    pub body: String,
}

impl Response {
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            body: String::new(),
        }
    }

    fn send(&self, stream: &mut impl Write, keep_open: bool) -> io::Result<()> {
        let reason = match self.status {
            200 => "OK",
            202 => "Accepted",
            400 => "Bad Request",
            403 => "Forbidden",
            404 => "Not Found",
            405 => "Method Not Allowed",
            411 => "Length Required",
            413 => "Content Too Large",
            431 => "Request Header Fields Too Large",
            _ => "Error",
        };
        let mut head = format!("HTTP/1.1 {} {reason}\r\n", self.status);
        if !self.body.is_empty() {
            head += "Content-Type: application/json\r\n";
        }
        if self.status == 405 {
            head += "Allow: POST\r\n";
        }
        if !keep_open {
            head += "Connection: close\r\n";
        }
        // One write, so that a short answer is one packet.
        let message = format!(
            "{head}Content-Length: {}\r\n\r\n{}",
            self.body.len(),
            self.body
        );
        stream.write_all(message.as_bytes())
    }
}

/// Answers the requests of one connection, one after the other, until the client
/// closes it or sends something that is not a request.
pub fn serve_connection(
    stream: &mut (impl Read + Write),
    answer: impl Fn(&Request) -> Response,
) -> io::Result<()> {
    let mut received = Vec::new();
    loop {
        let used = match serve_request(stream, &mut received, &answer)? {
            Next::Request { used } => used,
            Next::Close => return Ok(()),
            Next::Refuse(status) => return Response::empty(status).send(stream, false),
        };
        received.drain(..used);
    }
}

enum Next {
    /// The request took this many of the received bytes.
    Request {
        used: usize,
    },
    Close,
    Refuse(u16),
}

fn serve_request(
    stream: &mut (impl Read + Write),
    received: &mut Vec<u8>,
    answer: &impl Fn(&Request) -> Response,
) -> io::Result<Next> {
    let (body_start, body_len) = loop {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut head = httparse::Request::new(&mut headers);
        match head.parse(received) {
            Ok(httparse::Status::Complete(body_start)) => match body_len(head.headers) {
                Ok(body_len) => {
                    let waits = find_header(head.headers, "Expect").is_some();
                    if waits && received.len() < body_start + body_len {
                        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
                    }
                    break (body_start, body_len);
                }
                Err(status) => return Ok(Next::Refuse(status)),
            },
            Ok(httparse::Status::Partial) if received.len() > MAX_HEAD => {
                return Ok(Next::Refuse(431));
            }
            Ok(httparse::Status::Partial) => {}
            Err(httparse::Error::TooManyHeaders) => return Ok(Next::Refuse(431)),
            Err(_) => return Ok(Next::Refuse(400)),
        }
        if !receive(stream, received)? {
            return Ok(Next::Close);
        }
    };
    let used = body_start + body_len;
    while received.len() < used {
        if !receive(stream, received)? {
            return Ok(Next::Close);
        }
    }

    // Again, because more of the request may have moved the first part.
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut head = httparse::Request::new(&mut headers);
    let _ = head.parse(received);
    let request = Request {
        method: head.method.unwrap_or_default(),
        path: head.path.unwrap_or_default(),
        headers: head.headers,
        body: &received[body_start..used],
    };
    let connection = request.header("Connection").unwrap_or_default();
    let keep_open = head.version == Some(1) && !connection.eq_ignore_ascii_case(b"close");
    answer(&request).send(stream, keep_open)?;
    Ok(if keep_open {
        Next::Request { used }
    } else {
        Next::Close
    })
}

/// Adds what the client sends next. Returns false if it closed the connection.
fn receive(stream: &mut impl Read, received: &mut Vec<u8>) -> io::Result<bool> {
    let mut block = [0; 16 << 10];
    let len = stream.read(&mut block)?;
    received.extend_from_slice(&block[..len]);
    Ok(len > 0)
}

/// The length of the body, or the status that refuses the request.
fn body_len(headers: &[httparse::Header]) -> Result<usize, u16> {
    if find_header(headers, "Transfer-Encoding").is_some() {
        return Err(411);
    }
    let mut lengths = headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("Content-Length"));
    let Some(length) = lengths.next() else {
        return Ok(0);
    };
    let digits = length.value;
    if lengths.next().is_some() || digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return Err(400);
    }
    let length = str::from_utf8(digits)
        .ok()
        .and_then(|text| text.parse().ok());
    length.filter(|length| *length <= MAX_BODY).ok_or(413)
}

fn find_header<'a>(headers: &[httparse::Header<'a>], name: &str) -> Option<&'a [u8]> {
    headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case(name))
        .map(|header| header.value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A client that sends some blocks and then closes the connection.
    struct Client {
        blocks: Vec<Vec<u8>>,
        answers: Vec<u8>,
    }

    impl Read for Client {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.blocks.is_empty() {
                return Ok(0);
            }
            let block = &mut self.blocks[0];
            let len = block.len().min(buffer.len());
            buffer[..len].copy_from_slice(&block[..len]);
            block.drain(..len);
            if block.is_empty() {
                self.blocks.remove(0);
            }
            Ok(len)
        }
    }

    impl Write for Client {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.answers.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Answers each request with its method, path and body.
    fn answers_to_blocks(blocks: Vec<Vec<u8>>) -> String {
        let mut client = Client {
            blocks,
            answers: Vec::new(),
        };
        let echo = |request: &Request| Response {
            status: 200,
            body: format!(
                "{} {} {}",
                request.method,
                request.path,
                str::from_utf8(request.body).unwrap()
            ),
        };
        serve_connection(&mut client, echo).unwrap();
        String::from_utf8(client.answers).unwrap()
    }

    fn answers(requests: &str) -> String {
        answers_to_blocks(vec![requests.into()])
    }

    fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn answers_every_request_of_a_connection() {
        let first = "POST /a HTTP/1.1\r\nHost: x\r\ncontent-length: 5\r\n\r\nhello";
        let second = "GET /b HTTP/1.1\r\nHost: x\r\n\r\n";
        let expected = ok("POST /a hello") + &ok("GET /b ");
        let both = format!("{first}{second}");
        assert_eq!(answers(&both), expected);

        // However the network splits them.
        for at in 1..both.len() {
            let (start, end) = both.split_at(at);
            let blocks = vec![start.into(), end.into()];
            assert_eq!(answers_to_blocks(blocks), expected);
        }
        let bytes = both.bytes().map(|byte| vec![byte]).collect();
        assert_eq!(answers_to_blocks(bytes), expected);
    }

    #[test]
    fn closes_the_connection_when_asked_to() {
        let request = "GET / HTTP/1.1\r\nConnection: close\r\n\r\n";
        let answer = answers(&request.repeat(2));
        assert_eq!(answer.matches("HTTP/1.1 200").count(), 1);
        assert!(answer.contains("Connection: close\r\n"));
        let old = answers("GET / HTTP/1.0\r\n\r\n");
        assert!(old.contains("Connection: close\r\n"));
    }

    #[test]
    fn says_that_a_waiting_client_can_send_the_body() {
        let head = "POST / HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n";
        let answer = answers_to_blocks(vec![head.into(), "ok".into()]);
        assert_eq!(
            answer,
            "HTTP/1.1 100 Continue\r\n\r\n".to_owned() + &ok("POST / ok")
        );
    }

    #[test]
    fn refuses_what_it_does_not_understand() {
        let status = |request: &str| answers(request)[9..12].to_owned();
        assert_eq!(status("hello\r\n\r\n"), "400");
        let with = |header: &str| status(&format!("POST / HTTP/1.1\r\n{header}\r\n\r\n"));
        assert_eq!(with("Transfer-Encoding: chunked"), "411");
        assert_eq!(with("Content-Length: -1"), "400");
        assert_eq!(with("Content-Length: +1"), "400");
        assert_eq!(with("Content-Length: 1\r\nContent-Length: 2"), "400");
        assert_eq!(with("Content-Length: 1048577"), "413");
        assert_eq!(with("Content-Length: 99999999999999999999999"), "413");
        assert_eq!(with("A: x\r\n".repeat(65).trim_end()), "431");
        let endless = format!("POST / HTTP/1.1\r\nA: {}", "x".repeat(40_000));
        assert_eq!(status(&endless), "431");
    }

    #[test]
    fn accepts_that_the_client_leaves() {
        assert_eq!(answers(""), "");
        assert_eq!(answers("POST / HT"), "");
        assert_eq!(
            answers("POST / HTTP/1.1\r\nContent-Length: 9\r\n\r\nhalf"),
            ""
        );
    }
}
