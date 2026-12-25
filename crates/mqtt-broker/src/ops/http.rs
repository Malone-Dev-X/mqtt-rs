//! Minimal bounded HTTP/1.1 request parsing and response writing for operations endpoints.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::prometheus;
use crate::broker_shared::BrokerShared;
use crate::metrics::SnapshotRecorder;

const MAX_HEADER_BYTES: usize = 8 * 1024;
const METRICS_PATH: &str = "/metrics";
const HEALTH_PATH: &str = "/healthz";
const READY_PATH: &str = "/readyz";
const PLAIN_TEXT: &str = "text/plain; charset=utf-8";
const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Method {
    Get,
    Head,
    Other,
}

#[derive(Debug)]
pub(super) struct Request {
    pub(super) method: Method,
    pub(super) path: String,
}

pub(super) async fn handle_connection(
    stream: &mut TcpStream,
    shared: &BrokerShared,
    recorder: &SnapshotRecorder,
) {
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
    let include_body = request.method != Method::Head;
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
    if request.method == Method::Other {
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

async fn read_request(stream: &mut TcpStream) -> Result<Request, ()> {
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
    let line = head.split("\r\n").next().ok_or(())?;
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
    let path = target.split('?').next().unwrap_or(target).to_owned();
    let method = match method {
        "GET" => Method::Get,
        "HEAD" => Method::Head,
        _ => Method::Other,
    };
    Ok(Request { method, path })
}

async fn write_response(
    stream: &mut TcpStream,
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
    if include_body {
        stream.write_all(body).await?;
    }
    stream.flush().await
}
