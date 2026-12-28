//! HTTP/1.1 response model and serialization.

use tokio::io::{AsyncWrite, AsyncWriteExt};

pub(in crate::ops) const PLAIN_TEXT: &str = "text/plain; charset=utf-8";
pub(super) const JSON_TEXT: &str = "application/json; charset=utf-8";
pub(in crate::ops) const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug)]
pub(in crate::ops) struct Response {
    pub(in crate::ops) status: u16,
    pub(in crate::ops) reason: &'static str,
    pub(in crate::ops) content_type: &'static str,
    pub(in crate::ops) body: Vec<u8>,
    pub(in crate::ops) extra_headers: Vec<(&'static str, String)>,
}

impl Response {
    pub(in crate::ops) fn json(
        status: u16,
        reason: &'static str,
        value: &serde_json::Value,
    ) -> Self {
        Self {
            status,
            reason,
            content_type: JSON_TEXT,
            body: serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec()),
            extra_headers: Vec::new(),
        }
    }

    pub(in crate::ops) fn error(
        status: u16,
        reason: &'static str,
        code: &str,
        message: &str,
    ) -> Self {
        Self::json(
            status,
            reason,
            &serde_json::json!({"error": code, "message": message}),
        )
    }

    pub(in crate::ops) fn empty(status: u16, reason: &'static str) -> Self {
        Self {
            status,
            reason,
            content_type: JSON_TEXT,
            body: Vec::new(),
            extra_headers: Vec::new(),
        }
    }

    pub(in crate::ops) fn with_header(
        mut self,
        name: &'static str,
        value: impl Into<String>,
    ) -> Self {
        self.extra_headers.push((name, value.into()));
        self
    }
}
pub(super) async fn write_generic<S: AsyncWrite + Unpin>(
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

pub(super) async fn write_response<S: AsyncWrite + Unpin>(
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
