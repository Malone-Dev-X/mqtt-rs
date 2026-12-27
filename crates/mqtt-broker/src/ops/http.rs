//! Minimal bounded HTTP/1.1 request parsing, authentication, and response writing for operations.

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::Instrument;

use super::management;
use super::prometheus;
use crate::broker_shared::BrokerShared;
use crate::metrics::SnapshotRecorder;

const MAX_HEADER_BYTES: usize = 8 * 1024;
const METRICS_PATH: &str = "/metrics";
const HEALTH_PATH: &str = "/healthz";
const READY_PATH: &str = "/readyz";
const API_PREFIX: &str = "/api/v1";
const PLAIN_TEXT: &str = "text/plain; charset=utf-8";
const JSON_TEXT: &str = "application/json; charset=utf-8";
const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Method {
    Get,
    Head,
    Delete,
    Other,
}

#[derive(Debug)]
pub(super) struct Request {
    pub(super) method: Method,
    pub(super) path: String,
    pub(super) query: Option<String>,
    pub(super) headers: Vec<(String, String)>,
}

#[derive(Debug)]
pub(super) struct Response {
    pub(super) status: u16,
    pub(super) reason: &'static str,
    pub(super) content_type: &'static str,
    pub(super) body: Vec<u8>,
    pub(super) extra_headers: Vec<(&'static str, String)>,
}

impl Response {
    pub(super) fn json(status: u16, reason: &'static str, value: &serde_json::Value) -> Self {
        Self {
            status,
            reason,
            content_type: JSON_TEXT,
            body: serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec()),
            extra_headers: Vec::new(),
        }
    }

    pub(super) fn error(status: u16, reason: &'static str, code: &str, message: &str) -> Self {
        Self::json(
            status,
            reason,
            &serde_json::json!({"error": code, "message": message}),
        )
    }

    pub(super) fn empty(status: u16, reason: &'static str) -> Self {
        Self {
            status,
            reason,
            content_type: PLAIN_TEXT,
            body: Vec::new(),
            extra_headers: Vec::new(),
        }
    }

    pub(super) fn with_header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.extra_headers.push((name, value.into()));
        self
    }
}

pub(super) async fn handle_connection<S>(
    stream: &mut S,
    shared: &BrokerShared,
    recorder: &SnapshotRecorder,
    auth_token: &Option<Vec<u8>>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let request = match read_request(stream).await {
        Ok(request) => request,
        Err(()) => {
            let _ = write_response(
                stream,
                400,
                "Bad Request",
                PLAIN_TEXT,
                b"bad request\n",
                true,
                &[],
            )
            .await;
            return;
        }
    };
    let span = tracing::info_span!(
        "ops.request",
        method = ?request.method,
        path = %request.path
    );
    handle_request(stream, shared, recorder, auth_token, &request)
        .instrument(span)
        .await;
}

async fn handle_request<S>(
    stream: &mut S,
    shared: &BrokerShared,
    recorder: &SnapshotRecorder,
    auth_token: &Option<Vec<u8>>,
    request: &Request,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let include_body = request.method != Method::Head;

    if let Some(token) = auth_token.as_deref()
        && !authorized(request, token)
    {
        let response = Response::error(
            401,
            "Unauthorized",
            "unauthorized",
            "missing or invalid bearer token",
        )
        .with_header("WWW-Authenticate", "Bearer");
        let _ = write_generic(stream, response, include_body).await;
        return;
    }

    if request.path == API_PREFIX || request.path.starts_with("/api/v1/") {
        if auth_token.is_none() {
            let response = Response::error(
                403,
                "Forbidden",
                "management_disabled",
                "management API is disabled without an operations token",
            );
            let _ = write_generic(stream, response, include_body).await;
            return;
        }
        let response = management::handle(request, shared).await;
        let _ = write_generic(stream, response, include_body).await;
        return;
    }

    if !matches!(
        request.path.as_str(),
        METRICS_PATH | HEALTH_PATH | READY_PATH
    ) {
        let _ = write_response(
            stream,
            404,
            "Not Found",
            PLAIN_TEXT,
            b"not found\n",
            include_body,
            &[],
        )
        .await;
        return;
    }
    if !matches!(request.method, Method::Get | Method::Head) {
        let _ = write_response(
            stream,
            405,
            "Method Not Allowed",
            PLAIN_TEXT,
            b"method not allowed\n",
            include_body,
            &[("Allow", "GET, HEAD")],
        )
        .await;
        return;
    }
    match request.path.as_str() {
        METRICS_PATH => {
            let body = prometheus::render(recorder, shared);
            let _ = write_response(
                stream,
                200,
                "OK",
                PROMETHEUS_TEXT,
                body.as_bytes(),
                include_body,
                &[],
            )
            .await;
        }
        HEALTH_PATH => {
            let _ = write_response(stream, 200, "OK", PLAIN_TEXT, b"ok\n", include_body, &[]).await;
        }
        READY_PATH => {
            if shared.is_shutting_down() {
                let _ = write_response(
                    stream,
                    503,
                    "Service Unavailable",
                    PLAIN_TEXT,
                    b"not ready\n",
                    include_body,
                    &[],
                )
                .await;
            } else {
                let _ =
                    write_response(stream, 200, "OK", PLAIN_TEXT, b"ok\n", include_body, &[]).await;
            }
        }
        _ => {}
    }
}

fn authorized(request: &Request, token: &[u8]) -> bool {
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

async fn read_request<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Request, ()> {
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

pub(super) fn parse_request_head(head: &str) -> Result<Request, ()> {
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

async fn write_generic<S: AsyncWrite + Unpin>(
    stream: &mut S,
    response: Response,
    include_body: bool,
) -> std::io::Result<()> {
    let extra: Vec<(&str, &str)> = response
        .extra_headers
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect();
    write_response(
        stream,
        response.status,
        response.reason,
        response.content_type,
        &response.body,
        include_body,
        &extra,
    )
    .await
}

async fn write_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    include_body: bool,
    extra_headers: &[(&str, &str)],
) -> std::io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await?;
    if include_body && status != 204 {
        stream.write_all(body).await?;
    }
    stream.flush().await
}
