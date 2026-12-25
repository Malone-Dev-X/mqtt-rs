#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::http::{Method, parse_request_head};
use super::prometheus;
use crate::broker_shared::default_shared;
use crate::config::BrokerConfig;
use crate::metrics::SnapshotRecorder;

#[test]
fn request_line_parsing_accepts_get_head_and_ignores_query() {
    let get = parse_request_head("GET /metrics?collect=1 HTTP/1.1\r\nHost: x").unwrap();
    assert_eq!(get.method, Method::Get);
    assert_eq!(get.path, "/metrics");

    let head = parse_request_head("HEAD /readyz HTTP/1.0\r\nHost: x").unwrap();
    assert_eq!(head.method, Method::Head);
    assert_eq!(head.path, "/readyz");

    let post = parse_request_head("POST /metrics HTTP/1.1").unwrap();
    assert_eq!(post.method, Method::Other);
}

#[test]
fn malformed_request_lines_are_rejected() {
    for line in [
        "",
        "GET",
        "GET /metrics",
        "GET /metrics HTTP/2",
        "GET metrics HTTP/1.1",
        "GET /metrics HTTP/1.1 extra",
    ] {
        assert!(parse_request_head(line).is_err(), "accepted {line:?}");
    }
}

#[test]
fn prometheus_output_includes_recorded_series_and_sys_counters() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    shared
        .sys_messages_recv
        .store(11, std::sync::atomic::Ordering::Relaxed);
    shared
        .sys_messages_sent
        .store(12, std::sync::atomic::Ordering::Relaxed);
    shared
        .sys_bytes_recv
        .store(13, std::sync::atomic::Ordering::Relaxed);
    shared
        .sys_bytes_sent
        .store(14, std::sync::atomic::Ordering::Relaxed);
    let recorder = SnapshotRecorder::new();
    let handle = recorder.clone();
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("mqtt_publish_recv_total", "qos" => "0").increment(2);
    });
    let out = prometheus::render(&handle, &shared);
    assert!(out.contains("mqtt_publish_recv_total{qos=\"0\"} 2\n"));
    assert!(out.contains("# TYPE mqtt_sys_connections gauge\nmqtt_sys_connections 0\n"));
    assert!(out.contains("mqtt_sys_messages_received_total 11\n"));
    assert!(out.contains("mqtt_sys_messages_sent_total 12\n"));
    assert!(out.contains("mqtt_sys_bytes_received_total 13\n"));
    assert!(out.contains("mqtt_sys_bytes_sent_total 14\n"));
}
