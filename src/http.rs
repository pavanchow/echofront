//! A minimal HTTP/1.1 request and response model plus a small parser. This is
//! deliberately just enough to route on: methods, path, headers and an optional
//! body. It is not a hardened server parser.

use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Put,
    Delete,
    Patch,
    Head,
    Options,
    Other(String),
}

impl Method {
    pub fn parse(s: &str) -> Method {
        match s {
            "GET" => Method::Get,
            "POST" => Method::Post,
            "PUT" => Method::Put,
            "DELETE" => Method::Delete,
            "PATCH" => Method::Patch,
            "HEAD" => Method::Head,
            "OPTIONS" => Method::Options,
            other => Method::Other(other.to_string()),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Method::Get => "GET",
            Method::Post => "POST",
            Method::Put => "PUT",
            Method::Delete => "DELETE",
            Method::Patch => "PATCH",
            Method::Head => "HEAD",
            Method::Options => "OPTIONS",
            Method::Other(s) => s,
        }
    }

    /// Whether it is safe to retry this method on a different upstream without
    /// changing observable state. Only idempotent methods qualify.
    pub fn is_idempotent(&self) -> bool {
        matches!(
            self,
            Method::Get | Method::Head | Method::Put | Method::Delete | Method::Options
        )
    }
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            version: "HTTP/1.1".to_string(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    pub fn get(path: impl Into<String>) -> Self {
        Request::new(Method::Get, path)
    }

    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    #[must_use]
    pub fn with_body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    /// Case insensitive header lookup, first match wins.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn host(&self) -> Option<&str> {
        self.header("Host")
    }

    /// The health probe request the active health checker sends.
    pub fn probe() -> Self {
        Request::new(Method::Head, "/healthz")
    }

    /// Serialize to wire bytes: request line, headers, blank line, body. This is
    /// what a real upstream adapter writes to its socket.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.headers.len() * 16 + self.body.len());
        out.extend_from_slice(self.method.as_str().as_bytes());
        out.push(b' ');
        out.extend_from_slice(self.path.as_bytes());
        out.push(b' ');
        out.extend_from_slice(self.version.as_bytes());
        out.extend_from_slice(b"\r\n");
        for (name, value) in &self.headers {
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(value.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        if self.header("content-length").is_none() && !self.body.is_empty() {
            out.extend_from_slice(b"Content-Length: ");
            out.extend_from_slice(self.body.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&self.body);
        out
    }

    /// Parse a raw HTTP/1.1 request. Headers are split on the first colon and
    /// trimmed. The body is everything after the blank line.
    ///
    /// # Errors
    ///
    /// Returns `ParseError::Empty` for an empty or blank request and
    /// `ParseError::MalformedRequestLine` or `ParseError::MalformedHeader` when
    /// the request line or a header line cannot be split.
    pub fn parse(raw: &str) -> Result<Request, ParseError> {
        let (head, body) = match raw.split_once("\r\n\r\n") {
            Some((h, b)) => (h, b),
            None => match raw.split_once("\n\n") {
                Some((h, b)) => (h, b),
                None => (raw, ""),
            },
        };

        let mut lines = head.split('\n').map(|l| l.trim_end_matches('\r'));
        let request_line = lines.next().ok_or(ParseError::Empty)?;
        if request_line.trim().is_empty() {
            return Err(ParseError::Empty);
        }
        let mut parts = request_line.split_whitespace();
        let method = parts.next().ok_or(ParseError::MalformedRequestLine)?;
        let path = parts.next().ok_or(ParseError::MalformedRequestLine)?;
        let version = parts.next().unwrap_or("HTTP/1.1");

        let mut headers = Vec::new();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let (name, value) = line
                .split_once(':')
                .ok_or_else(|| ParseError::MalformedHeader(line.to_string()))?;
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }

        Ok(Request {
            method: Method::parse(method),
            path: path.to_string(),
            version: version.to_string(),
            headers,
            body: body.as_bytes().to_vec(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub reason: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16) -> Self {
        Self {
            status,
            reason: reason_phrase(status).to_string(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }

    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Case insensitive header lookup, first match wins.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Serialize to wire bytes: status line, headers, blank line, body. A
    /// `Content-Length` header is added when the body is non empty and the
    /// caller did not set one, so a relayed response frames correctly.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(48 + self.headers.len() * 16 + self.body.len());
        out.extend_from_slice(b"HTTP/1.1 ");
        out.extend_from_slice(self.status.to_string().as_bytes());
        out.push(b' ');
        out.extend_from_slice(self.reason.as_bytes());
        out.extend_from_slice(b"\r\n");
        for (name, value) in &self.headers {
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(value.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        if self.header("content-length").is_none() && !self.body.is_empty() {
            out.extend_from_slice(b"Content-Length: ");
            out.extend_from_slice(self.body.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&self.body);
        out
    }

    pub fn is_success(&self) -> bool {
        (200..400).contains(&self.status)
    }

    pub fn is_server_error(&self) -> bool {
        self.status >= 500
    }
}

pub fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Unknown",
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    MalformedRequestLine,
    MalformedHeader(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Empty => write!(f, "empty request"),
            ParseError::MalformedRequestLine => write!(f, "malformed request line"),
            ParseError::MalformedHeader(l) => write!(f, "malformed header: {l}"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Extract the status code from the start of a raw HTTP response. Returns None
/// when the bytes do not open with a well formed `HTTP/x.y NNN` status line.
/// Only the status line is inspected, so this is safe to call on a partial
/// buffer as soon as one line is available.
pub fn parse_response_status(raw: &[u8]) -> Option<u16> {
    let line_end = raw.iter().position(|&b| b == b'\n')?;
    let line = std::str::from_utf8(&raw[..line_end]).ok()?;
    let line = line.trim_end_matches('\r');
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse::<u16>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_request_line_and_headers() {
        let raw = "GET /api/users?id=3 HTTP/1.1\r\nHost: api.example.com\r\nAccept: */*\r\n\r\n";
        let req = Request::parse(raw).unwrap();
        assert_eq!(req.method, Method::Get);
        assert_eq!(req.path, "/api/users?id=3");
        assert_eq!(req.version, "HTTP/1.1");
        assert_eq!(req.host(), Some("api.example.com"));
        assert_eq!(req.header("accept"), Some("*/*"));
    }

    #[test]
    fn parses_body() {
        let raw = "POST /submit HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello";
        let req = Request::parse(raw).unwrap();
        assert_eq!(req.method, Method::Post);
        assert_eq!(req.body, b"hello");
    }

    #[test]
    fn tolerates_lf_only() {
        let raw = "GET / HTTP/1.1\nHost: h\n\n";
        let req = Request::parse(raw).unwrap();
        assert_eq!(req.path, "/");
        assert_eq!(req.host(), Some("h"));
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(Request::parse("").unwrap_err(), ParseError::Empty);
    }

    #[test]
    fn idempotency() {
        assert!(Method::Get.is_idempotent());
        assert!(!Method::Post.is_idempotent());
    }

    #[test]
    fn response_classification() {
        assert!(Response::new(200).is_success());
        assert!(!Response::new(500).is_success());
        assert!(Response::new(503).is_server_error());
    }

    #[test]
    fn request_serializes_to_wire_bytes() {
        let req = Request::new(Method::Post, "/submit?x=1")
            .with_header("Host", "h")
            .with_header("Content-Length", "5")
            .with_body(b"hello".to_vec());
        let raw = String::from_utf8(req.serialize()).unwrap();
        assert_eq!(
            raw,
            "POST /submit?x=1 HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhello"
        );
        // Round trip: the parser reads back what the serializer wrote.
        let parsed = Request::parse(&raw).unwrap();
        assert_eq!(parsed.method, Method::Post);
        assert_eq!(parsed.path, "/submit?x=1");
        assert_eq!(parsed.body, b"hello");
    }

    #[test]
    fn request_serialize_adds_content_length_when_missing() {
        let req = Request::new(Method::Post, "/s").with_body(vec![b'x'; 7]);
        let raw = String::from_utf8(req.serialize()).unwrap();
        assert!(raw.contains("Content-Length: 7\r\n"), "raw: {raw}");
    }

    #[test]
    fn response_serializes_with_status_and_body() {
        let resp = Response::new(201)
            .with_header("X-Node", "a")
            .with_body(b"made".to_vec());
        let raw = String::from_utf8(resp.serialize()).unwrap();
        assert_eq!(raw, "HTTP/1.1 201 Created\r\nX-Node: a\r\nContent-Length: 4\r\n\r\nmade");
    }

    #[test]
    fn parse_response_status_reads_status_line() {
        let raw = b"HTTP/1.1 200 OK\r\nX: y\r\n\r\nbody";
        assert_eq!(parse_response_status(raw), Some(200));
        assert_eq!(parse_response_status(b"HTTP/1.0 503 Service Unavailable\r\n"), Some(503));
        assert_eq!(parse_response_status(b"HTTP/1.1 4"), None);
        assert_eq!(parse_response_status(b"GARBAGE\r\n"), None);
        assert_eq!(parse_response_status(b""), None);
    }
}
