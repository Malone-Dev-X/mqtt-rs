//! Authenticated JSON management API for online clients, stored sessions, and retained metadata.

use std::collections::HashSet;
use std::time::Instant;

use serde_json::{Value, json};

use super::http::{Method, Request, Response};
use crate::broker_shared::BrokerShared;

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;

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

fn parse_paging(query: Option<&str>) -> Result<(usize, usize), Response> {
    let mut limit = DEFAULT_LIMIT;
    let mut offset = 0usize;
    for (key, value) in parse_query(query)? {
        match key.as_str() {
            "limit" => {
                limit = value
                    .parse::<usize>()
                    .ok()
                    .filter(|value| (1..=MAX_LIMIT).contains(value))
                    .ok_or_else(|| bad_request("limit must be an integer in 1..=1000"))?;
            }
            "offset" => {
                offset = value
                    .parse::<usize>()
                    .ok()
                    .ok_or_else(|| bad_request("offset must be a non-negative integer"))?;
            }
            _ => return Err(bad_request("unknown query parameter")),
        }
    }
    Ok((limit, offset))
}

fn parse_single_topic(query: Option<&str>) -> Result<String, Response> {
    let mut topic = None;
    for (key, value) in parse_query(query)? {
        if key != "topic" || topic.is_some() {
            return Err(bad_request(
                "DELETE /api/v1/retained requires exactly one topic parameter",
            ));
        }
        topic = Some(value);
    }
    let Some(topic) = topic else {
        return Err(bad_request("missing topic parameter"));
    };
    if mqtt_proto::TopicName::new(&topic).is_err() {
        return Err(bad_request("invalid topic name"));
    }
    Ok(topic)
}

fn parse_query(query: Option<&str>) -> Result<Vec<(String, String)>, Response> {
    let Some(query) = query else {
        return Ok(Vec::new());
    };
    if query.is_empty() {
        return Ok(Vec::new());
    }
    let mut pairs = Vec::new();
    let mut seen = HashSet::new();
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return Err(bad_request("query parameters must be key=value pairs"));
        };
        let key = percent_decode(key).map_err(|()| bad_request("invalid query encoding"))?;
        let value = percent_decode(value).map_err(|()| bad_request("invalid query encoding"))?;
        if key.is_empty() || !seen.insert(key.clone()) {
            return Err(bad_request("query parameters must be non-empty and unique"));
        }
        pairs.push((key, value));
    }
    Ok(pairs)
}

fn percent_decode(input: &str) -> Result<String, ()> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let high = *bytes.get(index + 1).ok_or(())?;
                let low = *bytes.get(index + 2).ok_or(())?;
                let byte = (hex_value(high).ok_or(())? << 4) | hex_value(low).ok_or(())?;
                decoded.push(byte);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| ())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn page<T>(mut items: Vec<T>, limit: usize, offset: usize) -> (Vec<T>, usize) {
    let total = items.len();
    let drained: Vec<T> = items.drain(..).skip(offset).take(limit).collect();
    (drained, total)
}

fn envelope(items: Vec<Value>, total: usize, limit: usize, offset: usize) -> Response {
    let body = json!({
        "items": items,
        "total": total,
        "limit": limit,
        "offset": offset,
    });
    Response::json(200, "OK", &body)
}

fn list_clients(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
    let clients = shared.registry.snapshot();
    let (clients, total) = page(clients, limit, offset);
    let items = clients
        .into_iter()
        .map(|(client_id, handle)| {
            json!({
                "client_id": client_id,
                "principal": handle.principal,
                "persistent": handle.persistent,
                "protocol_version": protocol_version(handle.protocol_version()),
            })
        })
        .collect();
    envelope(items, total, limit, offset)
}

fn protocol_version(version: mqtt_proto::ProtocolVersion) -> &'static str {
    match version {
        mqtt_proto::ProtocolVersion::V31 => "3.1",
        mqtt_proto::ProtocolVersion::V311 => "3.1.1",
        mqtt_proto::ProtocolVersion::V5 => "5.0",
        _ => "unknown",
    }
}

fn delete_client(shared: &BrokerShared, client_id: &str) -> Response {
    let Some(handle) = shared.registry.get(client_id) else {
        return Response::error(404, "Not Found", "not_found", "client not found");
    };
    handle.disconnect(mqtt_proto::ReasonCode::AdministrativeAction as u8);
    Response::empty(204, "No Content")
}

async fn list_sessions(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
    let mut sessions = match shared
        .sessions_off_thread(|store| store.list_sessions())
        .await
    {
        Ok(sessions) => sessions,
        Err(error) => return internal_error(&error),
    };
    sessions.sort_by(|a, b| a.client_id.cmp(&b.client_id));
    let (sessions, total) = page(sessions, limit, offset);
    let now = Instant::now();
    let items = sessions
        .into_iter()
        .map(|session| {
            let subscriptions: Vec<String> = session
                .subscriptions
                .iter()
                .map(|request| request.filter.as_str().to_owned())
                .collect();
            let expires = session
                .expiry_at
                .map(|at| at.saturating_duration_since(now).as_secs());
            json!({
                "client_id": session.client_id.clone(),
                "principal": session.principal,
                "clean_start": session.clean_start,
                "subscriptions": subscriptions,
                "online": shared.registry.get(&session.client_id).is_some(),
                "expires_in_seconds": expires,
            })
        })
        .collect();
    envelope(items, total, limit, offset)
}

async fn delete_session(shared: &BrokerShared, client_id: &str) -> Response {
    let Some(_lease) = shared.registry.try_admission(client_id) else {
        return Response::error(
            409,
            "Conflict",
            "session_online",
            "session is online or busy",
        );
    };
    if shared.registry.get(client_id).is_some() {
        return Response::error(409, "Conflict", "session_online", "session is online");
    }
    let load_id = client_id.to_owned();
    let stored = match shared
        .sessions_off_thread(move |store| store.load_session(&load_id))
        .await
    {
        Ok(stored) => stored,
        Err(error) => return internal_error(&error),
    };
    if stored.is_none() {
        return Response::error(404, "Not Found", "not_found", "session not found");
    }
    match crate::actor::ownership::destroy(shared, client_id).await {
        Ok(()) => Response::empty(204, "No Content"),
        Err(error) => internal_error(&error),
    }
}

async fn list_retained(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
    let mut retained = match shared.off.list_retained().await {
        Ok(retained) => retained,
        Err(error) => return internal_error(&error),
    };
    retained.sort_by(|a, b| a.topic.as_str().cmp(b.topic.as_str()));
    let (retained, total) = page(retained, limit, offset);
    let now = Instant::now();
    let items = retained
        .into_iter()
        .map(|message| {
            json!({
                "topic": message.topic.as_str(),
                "qos": message.qos,
                "payload_bytes": message.payload.len(),
                "expires_in_seconds": message.expiry_at.map(|at| at.saturating_duration_since(now).as_secs()),
            })
        })
        .collect();
    envelope(items, total, limit, offset)
}

async fn delete_retained(shared: &BrokerShared, topic: &str) -> Response {
    let Ok(topic_name) = mqtt_proto::TopicName::new(topic) else {
        return bad_request("invalid topic name");
    };
    match shared.off.get_retained(&topic_name).await {
        Ok(Some(_)) => {}
        Ok(None) => {
            return Response::error(404, "Not Found", "not_found", "retained message not found");
        }
        Err(error) => return internal_error(&error),
    }
    match shared.off.set_retained(&topic_name, None).await {
        Ok(()) => Response::empty(204, "No Content"),
        Err(error) => internal_error(&error),
    }
}
