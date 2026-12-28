//! Resource handlers for clients, stored sessions, and retained messages.

use std::time::Instant;

use serde_json::{Value, json};

use super::super::http::Response;
use super::{bad_request, internal_error};
use crate::broker_shared::BrokerShared;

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

pub(super) fn list_clients(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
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

pub(super) fn delete_client(shared: &BrokerShared, client_id: &str) -> Response {
    let Some(handle) = shared.registry.get(client_id) else {
        return Response::error(404, "Not Found", "not_found", "client not found");
    };
    handle.disconnect(mqtt_proto::ReasonCode::AdministrativeAction as u8);
    Response::empty(204, "No Content")
}

pub(super) async fn list_sessions(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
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

pub(super) async fn delete_session(shared: &BrokerShared, client_id: &str) -> Response {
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

pub(super) async fn list_retained(shared: &BrokerShared, limit: usize, offset: usize) -> Response {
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

pub(super) async fn delete_retained(shared: &BrokerShared, topic: &str) -> Response {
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
