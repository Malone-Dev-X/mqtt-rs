//! Authenticated JSON management API for online clients, stored sessions, and retained metadata.

mod handlers;
mod query;

use super::http::{Method, Request, Response};
use crate::broker_shared::BrokerShared;

use handlers::{
    delete_client, delete_retained, delete_session, list_clients, list_retained, list_sessions,
};
use query::{parse_paging, parse_single_topic, percent_decode};

enum Route<'a> {
    Clients,
    Client(&'a str),
    Sessions,
    Session(&'a str),
    Retained,
    NotFound,
}

pub(super) async fn handle(request: &Request, shared: &BrokerShared) -> Response {
    let route = match route(&request.path) {
        Ok(route) => route,
        Err(response) => return response,
    };
    match route {
        Route::Clients => {
            if !matches!(request.method, Method::Get | Method::Head) {
                return method_not_allowed("GET, HEAD");
            }
            match parse_paging(request.query.as_deref()) {
                Ok((limit, offset)) => list_clients(shared, limit, offset),
                Err(response) => response,
            }
        }
        Route::Client(client_id) => {
            if request.method != Method::Delete {
                return method_not_allowed("DELETE");
            }
            if client_id.is_empty() || client_id.contains('/') {
                return bad_request("client id must be a non-empty path segment");
            }
            let Ok(client_id) = percent_decode(client_id) else {
                return bad_request("invalid client id encoding");
            };
            if client_id.is_empty() {
                return bad_request("client id must not be empty");
            }
            delete_client(shared, &client_id)
        }
        Route::Sessions => {
            if !matches!(request.method, Method::Get | Method::Head) {
                return method_not_allowed("GET, HEAD");
            }
            match parse_paging(request.query.as_deref()) {
                Ok((limit, offset)) => list_sessions(shared, limit, offset).await,
                Err(response) => response,
            }
        }
        Route::Session(client_id) => {
            if request.method != Method::Delete {
                return method_not_allowed("DELETE");
            }
            if client_id.is_empty() || client_id.contains('/') {
                return bad_request("client id must be a non-empty path segment");
            }
            let Ok(client_id) = percent_decode(client_id) else {
                return bad_request("invalid client id encoding");
            };
            if client_id.is_empty() {
                return bad_request("client id must not be empty");
            }
            delete_session(shared, &client_id).await
        }
        Route::Retained => match request.method {
            Method::Get | Method::Head => match parse_paging(request.query.as_deref()) {
                Ok((limit, offset)) => list_retained(shared, limit, offset).await,
                Err(response) => response,
            },
            Method::Delete => {
                let topic = match parse_single_topic(request.query.as_deref()) {
                    Ok(topic) => topic,
                    Err(response) => return response,
                };
                delete_retained(shared, &topic).await
            }
            _ => method_not_allowed("GET, HEAD, DELETE"),
        },
        Route::NotFound => Response::error(404, "Not Found", "not_found", "route not found"),
    }
}

fn route(path: &str) -> Result<Route<'_>, Response> {
    if path == "/api/v1/clients" {
        return Ok(Route::Clients);
    }
    if let Some(id) = path.strip_prefix("/api/v1/clients/") {
        return Ok(Route::Client(id));
    }
    if path == "/api/v1/sessions" {
        return Ok(Route::Sessions);
    }
    if let Some(id) = path.strip_prefix("/api/v1/sessions/") {
        return Ok(Route::Session(id));
    }
    if path == "/api/v1/retained" {
        return Ok(Route::Retained);
    }
    Ok(Route::NotFound)
}

fn method_not_allowed(allow: &str) -> Response {
    Response::error(
        405,
        "Method Not Allowed",
        "method_not_allowed",
        "method not allowed for this route",
    )
    .with_header("Allow", allow)
}

fn bad_request(message: &str) -> Response {
    Response::error(400, "Bad Request", "bad_request", message)
}

fn internal_error(error: &crate::BrokerError) -> Response {
    tracing::error!(%error, "management API operation failed");
    Response::error(
        500,
        "Internal Server Error",
        "internal_error",
        "internal operations error",
    )
}
