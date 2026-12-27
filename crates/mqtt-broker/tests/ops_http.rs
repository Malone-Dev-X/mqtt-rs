#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Real-TCP operations HTTP endpoint behavior and Prometheus output.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;

use mqtt_broker::BrokerConfig;
use mqtt_broker::default_shared;
use mqtt_broker::metrics::SnapshotRecorder;
use mqtt_broker::ops;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Response {
    status: u16,
    headers: String,
    body: String,
}

async fn try_request(addr: SocketAddr, raw: &[u8]) -> Option<Response> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    let _ = stream.write_all(raw).await;
    let mut bytes = Vec::new();
    let _ = stream.read_to_end(&mut bytes).await;
    if bytes.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_str(), ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())?;
    Some(Response {
        status,
        headers: head.to_owned(),
        body: body.to_owned(),
    })
}

async fn request(addr: SocketAddr, raw: &[u8]) -> Response {
    try_request(addr, raw).await.unwrap()
}

async fn get(addr: SocketAddr, path: &str, method: &str) -> Response {
    request(
        addr,
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes(),
    )
    .await
}

async fn spawn_ops(
    recorder: SnapshotRecorder,
) -> (
    SocketAddr,
    std::sync::Arc<mqtt_broker::BrokerShared>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(ops::serve(listener, shared.clone(), recorder));
    (addr, shared, task)
}

#[tokio::test]
async fn ops_http_serves_health_metrics_and_error_statuses() {
    let (addr, shared, task) = spawn_ops(SnapshotRecorder::new()).await;

    let health = get(addr, "/healthz", "GET").await;
    assert_eq!(health.status, 200);
    assert!(
        health
            .headers
            .contains("Content-Type: text/plain; charset=utf-8")
    );
    assert!(health.headers.contains("Content-Length: 3"));
    assert!(health.headers.contains("Connection: close"));
    assert_eq!(health.body, "ok\n");

    let head = get(addr, "/healthz?probe=1", "HEAD").await;
    assert_eq!(head.status, 200);
    assert!(head.headers.contains("Content-Length: 3"));
    assert!(head.body.is_empty());

    let ready = get(addr, "/readyz", "GET").await;
    assert_eq!(ready.status, 200);
    assert_eq!(ready.body, "ok\n");

    let metrics = get(addr, "/metrics", "GET").await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .headers
            .contains("Content-Type: text/plain; version=0.0.4; charset=utf-8")
    );
    assert!(metrics.body.contains("mqtt_sys_connections 0\n"));
    assert!(
        metrics
            .body
            .contains("# TYPE mqtt_sys_messages_received_total counter\n")
    );

    let metrics_head = get(addr, "/metrics", "HEAD").await;
    assert_eq!(metrics_head.status, 200);
    assert!(!metrics_head.headers.contains("Content-Length: 0"));
    assert!(metrics_head.body.is_empty());

    let missing = get(addr, "/missing", "GET").await;
    assert_eq!(missing.status, 404);
    let method = get(addr, "/metrics", "POST").await;
    assert_eq!(method.status, 405);
    assert!(method.headers.contains("Allow: GET, HEAD"));

    let malformed = request(addr, b"GARBAGE\r\n\r\n").await;
    assert_eq!(malformed.status, 400);

    let mut oversized = b"GET /metrics HTTP/1.1\r\nX: ".to_vec();
    oversized.extend(std::iter::repeat_n(b'a', 9000));
    oversized.extend_from_slice(b"\r\n\r\n");
    // Closing with unread bytes can reset the connection on some platforms; either a 400
    // response or a closed connection is acceptable as long as the service stays healthy.
    if let Some(too_large) = try_request(addr, &oversized).await {
        assert_eq!(too_large.status, 400);
    }

    // The service remains available after malformed and oversized requests.
    let after = get(addr, "/healthz", "GET").await;
    assert_eq!(after.status, 200);

    shared.request_shutdown();
    let not_ready = get(addr, "/readyz", "GET").await;
    assert_eq!(not_ready.status, 503);
    assert_eq!(not_ready.body, "not ready\n");
    let still_alive = get(addr, "/healthz", "GET").await;
    assert_eq!(still_alive.status, 200);

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn metrics_endpoint_renders_labelled_series_and_live_sys_counters() {
    let recorder = SnapshotRecorder::new();
    let handle = recorder.clone();
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("mqtt_publish_recv_total", "qos" => "0").increment(2);
        metrics::counter!("mqtt_publish_recv_total", "qos" => "1").increment(3);
        metrics::histogram!("mqtt_route_match_duration_seconds").record(0.5);
    });
    let (addr, shared, task) = spawn_ops(handle).await;
    shared.sys_messages_recv.store(7, Ordering::Relaxed);
    shared.sys_messages_sent.store(8, Ordering::Relaxed);
    shared.sys_bytes_recv.store(9, Ordering::Relaxed);
    shared.sys_bytes_sent.store(10, Ordering::Relaxed);

    let metrics = get(addr, "/metrics?x=1", "GET").await;
    assert_eq!(metrics.status, 200);
    assert!(
        metrics
            .body
            .contains("# TYPE mqtt_publish_recv_total counter\n")
    );
    assert!(
        metrics
            .body
            .contains("mqtt_publish_recv_total{qos=\"0\"} 2\n")
    );
    assert!(
        metrics
            .body
            .contains("mqtt_publish_recv_total{qos=\"1\"} 3\n")
    );
    assert!(
        metrics
            .body
            .contains("# TYPE mqtt_route_match_duration_seconds summary\n")
    );
    assert!(
        metrics
            .body
            .contains("mqtt_route_match_duration_seconds_count 1\n")
    );
    assert!(
        metrics
            .body
            .contains("mqtt_route_match_duration_seconds_sum 0.5\n")
    );
    assert!(
        metrics
            .body
            .contains("mqtt_sys_messages_received_total 7\n")
    );
    assert!(metrics.body.contains("mqtt_sys_messages_sent_total 8\n"));
    assert!(metrics.body.contains("mqtt_sys_bytes_received_total 9\n"));
    assert!(metrics.body.contains("mqtt_sys_bytes_sent_total 10\n"));
    assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 7);
    assert_eq!(shared.sys_messages_sent.load(Ordering::Relaxed), 8);

    task.abort();
    let _ = task.await;
}

use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use mqtt_broker::BrokerShared;
use mqtt_broker::ops::{OpsOptions, OpsTlsConfig, serve_with_options};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Connect, Disconnect, Publish, SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::{Packet, ProtocolVersion, QoS, ReasonCode, TopicFilter, TopicName};
use tokio_util::codec::{FramedRead, FramedWrite};

async fn spawn_ops_options(
    recorder: SnapshotRecorder,
    options: OpsOptions,
) -> (
    SocketAddr,
    Arc<BrokerShared>,
    tokio::task::JoinHandle<Result<(), mqtt_broker::BrokerError>>,
) {
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(serve_with_options(
        listener,
        shared.clone(),
        recorder,
        options,
    ));
    (addr, shared, task)
}

async fn request_with_headers(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Response {
    let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n");
    for (name, value) in headers {
        raw.push_str(&format!("{name}: {value}\r\n"));
    }
    raw.push_str("\r\n");
    request(addr, raw.as_bytes()).await
}

fn auth_header(token: &str) -> String {
    format!("Bearer {token}")
}

#[tokio::test]
async fn ops_auth_token_protects_all_paths_and_disables_management_without_token() {
    let (addr, _shared, task) = spawn_ops_options(
        SnapshotRecorder::new(),
        OpsOptions {
            auth_token: Some("s3cret-token".to_owned()),
            tls: None,
        },
    )
    .await;
    for path in [
        "/healthz",
        "/readyz",
        "/metrics",
        "/api/v1/clients",
        "/missing",
    ] {
        let response = get(addr, path, "GET").await;
        assert_eq!(response.status, 401, "{path}");
        assert!(response.headers.contains("WWW-Authenticate: Bearer"));
        assert!(response.headers.contains("application/json"));
        let body: serde_json::Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(body["error"], "unauthorized");
        assert!(!response.body.contains("s3cret-token"));
    }
    let wrong = request_with_headers(
        addr,
        "GET",
        "/healthz",
        &[("Authorization", "Bearer wrong")],
    )
    .await;
    assert_eq!(wrong.status, 401);
    let malformed =
        request_with_headers(addr, "GET", "/healthz", &[("Authorization", "Basic abc")]).await;
    assert_eq!(malformed.status, 401);
    let duplicate = request(
        addr,
        b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer s3cret-token\r\nAuthorization: Bearer s3cret-token\r\n\r\n",
    )
    .await;
    assert_eq!(duplicate.status, 401);

    let token = auth_header("s3cret-token");
    let health = request_with_headers(addr, "GET", "/healthz", &[("Authorization", &token)]).await;
    assert_eq!(health.status, 200);
    assert_eq!(health.body, "ok\n");
    let metrics = request_with_headers(addr, "GET", "/metrics", &[("Authorization", &token)]).await;
    assert_eq!(metrics.status, 200);
    assert!(metrics.body.contains("mqtt_sys_connections"));
    for path in ["/api/v1/clients", "/api/v1/sessions", "/api/v1/retained"] {
        let response = request_with_headers(addr, "GET", path, &[("Authorization", &token)]).await;
        assert_eq!(response.status, 200, "{path}: {}", response.body);
        let body: serde_json::Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(body["total"], 0);
        assert_eq!(body["limit"], 100);
        assert_eq!(body["offset"], 0);
        assert!(body["items"].as_array().unwrap().is_empty());
    }
    let head = request_with_headers(
        addr,
        "HEAD",
        "/api/v1/clients",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(head.status, 200);
    assert!(head.body.is_empty());
    assert!(head.headers.contains("Content-Length:"));

    let (open_addr, _open_shared, open_task) =
        spawn_ops_options(SnapshotRecorder::new(), OpsOptions::default()).await;
    let disabled = get(open_addr, "/api/v1/clients", "GET").await;
    assert_eq!(disabled.status, 403);
    let body: serde_json::Value = serde_json::from_str(&disabled.body).unwrap();
    assert_eq!(body["error"], "management_disabled");
    let disabled_unknown = get(open_addr, "/api/v1/unknown", "GET").await;
    assert_eq!(disabled_unknown.status, 403);
    let baseline = get(open_addr, "/healthz", "GET").await;
    assert_eq!(baseline.status, 200);
    assert_eq!(baseline.body, "ok\n");
    task.abort();
    let _ = task.await;
    open_task.abort();
    let _ = open_task.await;
}

async fn connect_v5_persistent(
    addr: &str,
    client_id: &str,
    subscribe: Option<&str>,
) -> (
    FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
    FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>,
) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let mut props = Properties::new();
    props.insert(Property::SessionExpiryInterval(3600)).unwrap();
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props,
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let Packet::Connack(ack) = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected connack");
    };
    assert_eq!(ack.reason, ReasonCode::Success);
    if let Some(filter) = subscribe {
        write
            .send(Packet::Subscribe(Subscribe {
                packet_id: mqtt_proto::PacketId(1),
                requests: vec![SubRequest {
                    filter: TopicFilter::new(filter).unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                }],
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let Packet::Suback(suback) = tokio::time::timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            panic!("expected suback");
        };
        assert_eq!(suback.entries[0].reason, ReasonCode::GrantedQoS1);
    }
    (read, write)
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if condition() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition timed out"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn management_api_lists_and_mutates_clients_sessions_and_retained() {
    let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_addr = mqtt_listener.local_addr().unwrap().to_string();
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        retained_max_entries: 1,
        ..BrokerConfig::default()
    })
    .unwrap();
    let accept_shared = shared.clone();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(mqtt_listener, accept_shared).await;
    });
    let ops_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ops_addr = ops_listener.local_addr().unwrap();
    let ops_task = tokio::spawn(serve_with_options(
        ops_listener,
        shared.clone(),
        SnapshotRecorder::new(),
        OpsOptions {
            auth_token: Some("manage-token".to_owned()),
            tls: None,
        },
    ));
    let token = auth_header("manage-token");

    let (mut active_read, mut active_write) =
        connect_v5_persistent(&mqtt_addr, "online-client", Some("ops/queue")).await;
    let (mut offline_read, mut offline_write) =
        connect_v5_persistent(&mqtt_addr, "offline-session", Some("ops/queue")).await;
    offline_write
        .send(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), offline_read.next())
            .await
            .unwrap()
            .is_none()
    );
    let (mut publisher_read, mut publisher_write) =
        connect_v5_persistent(&mqtt_addr, "publisher", None).await;

    publisher_write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("ops/queue").unwrap(),
                bytes::Bytes::from_static(b"queued"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(mqtt_proto::PacketId(7))),
        ))
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), publisher_read.next())
        .await
        .unwrap();
    publisher_write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("retained/topic").unwrap(),
                bytes::Bytes::from_static(b"hello"),
                QoS::AtMostOnce,
            )
            .retain(true),
        ))
        .await
        .unwrap();
    let retained_topic = TopicName::new("retained/topic").unwrap();
    wait_until(|| {
        shared
            .messages
            .next_offline("offline-session")
            .ok()
            .flatten()
            .is_some()
            && shared
                .retained
                .get(&retained_topic)
                .ok()
                .flatten()
                .is_some()
            && shared.registry.get("online-client").is_some()
            && shared.registry.get("offline-session").is_none()
    })
    .await;

    let clients = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/clients?limit=1&offset=0",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(clients.status, 200);
    let body: serde_json::Value = serde_json::from_str(&clients.body).unwrap();
    assert_eq!(body["limit"], 1);
    assert_eq!(body["offset"], 0);
    assert_eq!(body["total"], 2);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    assert_eq!(body["items"][0]["client_id"], "online-client");
    assert_eq!(body["items"][0]["persistent"], true);
    assert_eq!(body["items"][0]["protocol_version"], "5.0");
    let page2 = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/clients?limit=1&offset=1",
        &[("Authorization", &token)],
    )
    .await;
    let body: serde_json::Value = serde_json::from_str(&page2.body).unwrap();
    assert_eq!(body["items"][0]["client_id"], "publisher");
    let beyond = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/clients?offset=99",
        &[("Authorization", &token)],
    )
    .await;
    let body: serde_json::Value = serde_json::from_str(&beyond.body).unwrap();
    assert!(body["items"].as_array().unwrap().is_empty());

    let sessions = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/sessions",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(sessions.status, 200);
    let body: serde_json::Value = serde_json::from_str(&sessions.body).unwrap();
    let items = body["items"].as_array().unwrap();
    let offline = items
        .iter()
        .find(|item| item["client_id"] == "offline-session")
        .unwrap();
    assert_eq!(offline["online"], false);
    assert_eq!(offline["subscriptions"][0], "ops/queue");
    assert!(offline["expires_in_seconds"].is_u64());
    let active = items
        .iter()
        .find(|item| item["client_id"] == "online-client")
        .unwrap();
    assert_eq!(active["online"], true);

    let conflict = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/sessions/online-client",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(conflict.status, 409);
    let body: serde_json::Value = serde_json::from_str(&conflict.body).unwrap();
    assert_eq!(body["error"], "session_online");
    let missing_session = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/sessions/missing",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(missing_session.status, 404);
    let exchange = Publish::new(
        TopicName::new("ops/exchange").unwrap(),
        bytes::Bytes::from_static(b"exchange"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(mqtt_proto::PacketId(99)));
    shared
        .messages
        .put_inbound("offline-session", &exchange)
        .unwrap();
    shared
        .messages
        .put_outbound("offline-session", &exchange)
        .unwrap();
    assert!(
        !shared
            .messages
            .list_inbound("offline-session")
            .unwrap()
            .is_empty()
    );
    assert!(
        !shared
            .messages
            .list_outbound("offline-session")
            .unwrap()
            .is_empty()
    );
    let deleted_session = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/sessions/offline-session",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(deleted_session.status, 204);
    assert!(deleted_session.body.is_empty());
    assert!(deleted_session.headers.contains("application/json"));
    assert!(
        shared
            .sessions
            .load_session("offline-session")
            .unwrap()
            .is_none()
    );
    assert!(
        shared
            .messages
            .next_offline("offline-session")
            .unwrap()
            .is_none()
    );
    assert!(
        shared
            .messages
            .list_inbound("offline-session")
            .unwrap()
            .is_empty()
    );
    assert!(
        shared
            .messages
            .list_outbound("offline-session")
            .unwrap()
            .is_empty()
    );
    assert!(shared.router.client_filters("offline-session").is_empty());

    let retained = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/retained",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(retained.status, 200);
    let body: serde_json::Value = serde_json::from_str(&retained.body).unwrap();
    assert_eq!(body["total"], 1);
    assert_eq!(body["items"][0]["topic"], "retained/topic");
    assert_eq!(body["items"][0]["qos"], 0);
    assert_eq!(body["items"][0]["payload_bytes"], 5);
    assert!(body["items"][0].get("payload").is_none());
    assert!(body["items"][0]["expires_in_seconds"].is_null());
    let deleted_retained = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/retained?topic=retained%2Ftopic",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(deleted_retained.status, 204);
    assert!(deleted_retained.headers.contains("application/json"));
    assert!(shared.retained.get(&retained_topic).unwrap().is_none());
    let missing_retained = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/retained?topic=retained%2Ftopic",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(missing_retained.status, 404);
    publisher_write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("retained/after-delete").unwrap(),
                bytes::Bytes::from_static(b"released"),
                QoS::AtMostOnce,
            )
            .retain(true),
        ))
        .await
        .unwrap();
    let after_delete_topic = TopicName::new("retained/after-delete").unwrap();
    wait_until(|| {
        shared
            .retained
            .get(&after_delete_topic)
            .ok()
            .flatten()
            .is_some()
    })
    .await;

    for (method, path) in [
        ("GET", "/api/v1/clients?limit=0"),
        ("GET", "/api/v1/clients?limit=1001"),
        ("GET", "/api/v1/clients?offset=-1"),
        ("GET", "/api/v1/clients?unknown=1"),
        ("GET", "/api/v1/clients?limit=1&limit=2"),
        ("GET", "/api/v1/retained?unknown=1"),
        ("DELETE", "/api/v1/retained"),
        ("DELETE", "/api/v1/retained?topic=retained%2Ftopic&extra=1"),
        ("DELETE", "/api/v1/retained?topic=%ZZ"),
        ("DELETE", "/api/v1/clients/"),
        ("DELETE", "/api/v1/clients/%ZZ"),
    ] {
        let response =
            request_with_headers(ops_addr, method, path, &[("Authorization", &token)]).await;
        assert_eq!(response.status, 400, "{method} {path}: {}", response.body);
        let body: serde_json::Value = serde_json::from_str(&response.body).unwrap();
        assert_eq!(body["error"], "bad_request");
    }
    let method = request_with_headers(
        ops_addr,
        "POST",
        "/api/v1/clients",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(method.status, 405);
    assert!(method.headers.contains("Allow: GET, HEAD"));
    let retained_method = request_with_headers(
        ops_addr,
        "POST",
        "/api/v1/retained",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(retained_method.status, 405);
    assert!(retained_method.headers.contains("Allow: GET, HEAD, DELETE"));
    let unknown = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/unknown",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(unknown.status, 404);
    let body: serde_json::Value = serde_json::from_str(&unknown.body).unwrap();
    assert_eq!(body["error"], "not_found");

    let disconnect = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/clients/online-client",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(disconnect.status, 204);
    assert!(disconnect.headers.contains("application/json"));
    let reason = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match active_read.next().await {
                Some(Ok(Packet::Publish(_))) => continue,
                Some(Ok(Packet::Disconnect(disconnect))) => break Some(disconnect.reason),
                _ => break None,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(reason, Some(ReasonCode::AdministrativeAction));
    let missing_client = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/clients/missing",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(missing_client.status, 404);

    let (mut slash_read, _slash_write) = connect_v5_persistent(&mqtt_addr, "slash/id", None).await;
    let deleted_slash = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/clients/slash%2Fid",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(deleted_slash.status, 204);
    assert!(deleted_slash.headers.contains("application/json"));
    let slash_reason = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match slash_read.next().await {
                Some(Ok(Packet::Publish(_))) => continue,
                Some(Ok(Packet::Disconnect(disconnect))) => break Some(disconnect.reason),
                _ => break None,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(slash_reason, Some(ReasonCode::AdministrativeAction));
    wait_until(|| {
        shared.registry.get("slash/id").is_none()
            && shared
                .sessions
                .load_session("slash/id")
                .ok()
                .flatten()
                .is_some()
    })
    .await;
    let deleted_slash_session = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/sessions/slash%2Fid",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(deleted_slash_session.status, 204);
    assert!(deleted_slash_session.headers.contains("application/json"));

    let stream = TcpStream::connect(&mqtt_addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut v3_write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    v3_write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "v3-client".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut v3_read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let Packet::Connack(v3_ack) = tokio::time::timeout(Duration::from_secs(2), v3_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    else {
        panic!("expected v3 connack");
    };
    assert_eq!(v3_ack.reason, ReasonCode::Success);
    let deleted_v3 = request_with_headers(
        ops_addr,
        "DELETE",
        "/api/v1/clients/v3-client",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(deleted_v3.status, 204);
    let closed = tokio::time::timeout(Duration::from_secs(2), v3_read.next())
        .await
        .unwrap();
    assert!(matches!(closed, None | Some(Err(_))));

    let _ = tokio::time::timeout(Duration::from_secs(2), active_write.close()).await;
    let _ = publisher_write.close().await;
    ops_task.abort();
    let _ = ops_task.await;
}

struct FailingRetainedStore;

impl mqtt_broker::RetainedStore for FailingRetainedStore {
    fn can_set(
        &self,
        _topic: &TopicName,
        _message: &mqtt_broker::RetainedMessage,
    ) -> mqtt_broker::store::StoreResult<bool> {
        Err(test_store_error())
    }

    fn set(
        &self,
        _topic: &TopicName,
        _message: Option<mqtt_broker::RetainedMessage>,
    ) -> mqtt_broker::store::StoreResult<()> {
        Err(test_store_error())
    }

    fn get(
        &self,
        _topic: &TopicName,
    ) -> mqtt_broker::store::StoreResult<Option<mqtt_broker::RetainedMessage>> {
        Err(test_store_error())
    }

    fn matching(
        &self,
        _filter: &TopicFilter,
    ) -> mqtt_broker::store::StoreResult<Vec<mqtt_broker::RetainedMessage>> {
        Err(test_store_error())
    }

    fn list(&self) -> mqtt_broker::store::StoreResult<Vec<mqtt_broker::RetainedMessage>> {
        Err(test_store_error())
    }

    fn purge_expired_retained(
        &self,
        _now: std::time::Instant,
    ) -> mqtt_broker::store::StoreResult<usize> {
        Err(test_store_error())
    }
}

fn test_store_error() -> mqtt_broker::BrokerError {
    mqtt_broker::BrokerError::Store("super-secret-store-detail".into())
}

#[tokio::test]
async fn management_api_reports_bounded_internal_error() {
    let config = BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = Arc::new(
        BrokerShared::builder(config)
            .router(Arc::new(mqtt_router::Router::new(
                mqtt_router::SharedStrategy::RoundRobin,
            )))
            .retained(Arc::new(FailingRetainedStore))
            .build()
            .unwrap(),
    );
    let ops_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ops_addr = ops_listener.local_addr().unwrap();
    let ops_task = tokio::spawn(serve_with_options(
        ops_listener,
        shared,
        SnapshotRecorder::new(),
        OpsOptions {
            auth_token: Some("error-token".to_owned()),
            tls: None,
        },
    ));
    let token = auth_header("error-token");
    let response = request_with_headers(
        ops_addr,
        "GET",
        "/api/v1/retained",
        &[("Authorization", &token)],
    )
    .await;
    assert_eq!(response.status, 500);
    assert!(response.headers.contains("application/json"));
    let body: serde_json::Value = serde_json::from_str(&response.body).unwrap();
    assert_eq!(body["error"], "internal_error");
    assert!(!response.body.contains("super-secret-store-detail"));
    ops_task.abort();
    let _ = ops_task.await;
}

#[tokio::test]
async fn ops_https_serves_authenticated_requests_with_valid_certificate() {
    use rustls::pki_types::ServerName;
    use rustls::pki_types::pem::PemObject;

    let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs");
    let tls = OpsTlsConfig::from_paths(certs.join("server.crt"), certs.join("server.key")).unwrap();
    assert!(!format!("{tls:?}").contains("PRIVATE KEY"));
    assert!(OpsTlsConfig::from_pem(b"not a cert", b"not a key").is_err());
    let (addr, _shared, task) = spawn_ops_options(
        SnapshotRecorder::new(),
        OpsOptions {
            auth_token: Some("tls-token".to_owned()),
            tls: Some(tls),
        },
    )
    .await;

    let ca = std::fs::read(certs.join("ca.crt")).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&ca) {
        roots.add(cert.unwrap()).unwrap();
    }
    let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(
            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tls-token\r\n\r\n",
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    let mut chunk = [0u8; 512];
    loop {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => response.extend_from_slice(&chunk[..read]),
        }
    }
    let text = String::from_utf8_lossy(&response);
    assert!(text.starts_with("HTTP/1.1 200 OK"), "{text}");
    assert!(text.ends_with("\r\n\r\nok\n"), "{text}");
    task.abort();
    let _ = task.await;
}
