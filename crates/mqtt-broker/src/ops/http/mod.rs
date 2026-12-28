//! Bounded HTTP/1.1 operations endpoint: connection handling and request dispatch.

mod request;
mod response;

use tokio::io::{AsyncRead, AsyncWrite};
use tracing::Instrument;

use super::management;
use super::prometheus;
use crate::broker_shared::BrokerShared;
use crate::metrics::SnapshotRecorder;

#[cfg(test)]
pub(super) use request::parse_request_head;
pub(super) use request::{Method, Request};
use request::{authorized, read_request};
pub(super) use response::Response;
use response::{PLAIN_TEXT, PROMETHEUS_TEXT, write_generic, write_response};

const METRICS_PATH: &str = "/metrics";
const HEALTH_PATH: &str = "/healthz";
const READY_PATH: &str = "/readyz";
const API_PREFIX: &str = "/api/v1";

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
