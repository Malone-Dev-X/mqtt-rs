//! HTTP/1.1 request line, header, and bearer-token parsing.

use tokio::io::{AsyncRead, AsyncReadExt};

const MAX_HEADER_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::ops) enum Method {
    Get,
    Head,
    Delete,
    Other,
}

#[derive(Debug)]
pub(in crate::ops) struct Request {
    pub(in crate::ops) method: Method,
    pub(in crate::ops) path: String,
    pub(in crate::ops) query: Option<String>,
    pub(in crate::ops) headers: Vec<(String, String)>,
}

pub(super) fn authorized(request: &Request, token: &[u8]) -> bool {
    let mut values = request
        .headers
        .iter()
        .filter(|(name, _)| name == "authorization")
        .map(|(_, value)| value.as_str());
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return false;
    }
    let mut parts = value.split_ascii_whitespace();
    let Some(scheme) = parts.next() else {
        return false;
    };
    let Some(provided) = parts.next() else {
        return false;
    };
    if parts.next().is_some() || !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    crate::auth_hash::constant_time_eq(provided.as_bytes(), token)
}

pub(super) async fn read_request<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Request, ()> {
    let mut buffer = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        let read = stream.read(&mut chunk).await.map_err(|_| ())?;
        if read == 0 {
            return Err(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = header_end(&buffer) {
            if end > MAX_HEADER_BYTES {
                return Err(());
            }
            let head = std::str::from_utf8(&buffer[..end - 4]).map_err(|_| ())?;
            return parse_request_head(head);
        }
        if buffer.len() >= MAX_HEADER_BYTES {
            return Err(());
        }
    }
}

fn header_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| position + 4)
}

pub(in crate::ops) fn parse_request_head(head: &str) -> Result<Request, ()> {
    let mut lines = head.split("\r\n");
    let line = lines.next().ok_or(())?;
    let mut parts = line.split_whitespace();
    let method = parts.next().ok_or(())?;
    let target = parts.next().ok_or(())?;
    let version = parts.next().ok_or(())?;
    if parts.next().is_some() || !matches!(version, "HTTP/1.0" | "HTTP/1.1") {
        return Err(());
    }
    if !target.starts_with('/') {
        return Err(());
    }
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_owned(), Some(query.to_owned())),
        None => (target.to_owned(), None),
    };
    let method = match method {
        "GET" => Method::Get,
        "HEAD" => Method::Head,
        "DELETE" => Method::Delete,
        _ => Method::Other,
    };
    let mut headers = Vec::new();
    for header in lines {
        let Some((name, value)) = header.split_once(':') else {
            return Err(());
        };
        if name.is_empty() || !name.bytes().all(is_header_name_char) {
            return Err(());
        }
        if value
            .bytes()
            .any(|byte| byte != b'\t' && !(0x20..=0x7e).contains(&byte))
        {
            return Err(());
        }
        headers.push((
            name.to_ascii_lowercase(),
            value.trim_matches(|ch| ch == ' ' || ch == '\t').to_owned(),
        ));
    }
    Ok(Request {
        method,
        path,
        query,
        headers,
    })
}

fn is_header_name_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}
