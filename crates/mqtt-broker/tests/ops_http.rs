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
