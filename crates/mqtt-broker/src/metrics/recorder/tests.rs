#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;

fn record_values(recorder: &SnapshotRecorder) {
    let recorder = recorder.clone();
    metrics::with_local_recorder(&recorder, || {
        let qos0 = metrics::counter!("mqtt_publish_recv_total", "qos" => "0");
        qos0.increment(2);
        qos0.increment(3);
        let qos1 = metrics::counter!("mqtt_publish_recv_total", "qos" => "1");
        qos1.increment(4);
        metrics::counter!("mqtt_publish_enqueued_total").increment(5);
        metrics::gauge!("mqtt_queue_depth").set(42.0);
        let hist = metrics::histogram!("mqtt_route_match_duration_seconds");
        hist.record(0.5);
        hist.record(1.5);
    });
}

#[test]
fn snapshot_reflects_recorded_values_and_keeps_labels_distinct() {
    let recorder = SnapshotRecorder::new();
    record_values(&recorder);

    let snap = recorder.snapshot();
    assert_eq!(snap["mqtt_publish_recv_total{qos=\"0\"}"].counter, 5);
    assert_eq!(snap["mqtt_publish_recv_total{qos=\"1\"}"].counter, 4);
    assert_eq!(snap["mqtt_publish_enqueued_total"].counter, 5);
    assert_eq!(snap["mqtt_queue_depth"].gauge, 42.0);
    assert_eq!(
        snap["mqtt_route_match_duration_seconds"].histogram_records,
        2
    );
    assert_eq!(snap["mqtt_route_match_duration_seconds"].histogram_sum, 2.0);
}

#[test]
fn prometheus_output_has_types_labels_escaping_and_histogram_summary() {
    let recorder = SnapshotRecorder::new();
    let handle = recorder.clone();
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("mqtt_publish_recv_total", "qos" => "0").increment(3);
        metrics::counter!("mqtt_publish_recv_total", "qos" => "1").increment(7);
        metrics::gauge!("mqtt_test_gauge", "label" => "a\"b\\c\nd").set(f64::NAN);
        metrics::gauge!("mqtt_infinite").set(f64::INFINITY);
        metrics::histogram!("mqtt_route_match_duration_seconds").record(0.25);
    });
    let out = handle.render_prometheus();
    assert!(out.contains("# TYPE mqtt_publish_recv_total counter\n"));
    assert!(out.contains("mqtt_publish_recv_total{qos=\"0\"} 3\n"));
    assert!(out.contains("mqtt_publish_recv_total{qos=\"1\"} 7\n"));
    assert!(out.contains("# TYPE mqtt_test_gauge gauge\n"));
    assert!(out.contains("mqtt_test_gauge{label=\"a\\\"b\\\\c\\nd\"} NaN\n"));
    assert!(out.contains("mqtt_infinite +Inf\n"));
    assert!(out.contains("# TYPE mqtt_route_match_duration_seconds summary\n"));
    assert!(out.contains("mqtt_route_match_duration_seconds_count 1\n"));
    assert!(out.contains("mqtt_route_match_duration_seconds_sum 0.25\n"));
    // Families are rendered once in deterministic sorted order.
    assert_eq!(out.matches("# TYPE mqtt_publish_recv_total").count(), 1);
    let qos0 = out.find("qos=\"0\"").unwrap();
    let qos1 = out.find("qos=\"1\"").unwrap();
    assert!(qos0 < qos1);
}

#[test]
fn repeated_registration_reuses_series_for_reordered_labels() {
    let recorder = SnapshotRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("mqtt_repeat_total", "z" => "1", "a" => "2").increment(2);
        metrics::counter!("mqtt_repeat_total", "a" => "2", "z" => "1").increment(3);
    });
    let snapshot = recorder.snapshot();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot["mqtt_repeat_total{a=\"2\",z=\"1\"}"].counter, 5);
}

#[test]
fn fresh_recorder_is_empty() {
    assert!(SnapshotRecorder::new().snapshot().is_empty());
    assert!(SnapshotRecorder::new().render_prometheus().is_empty());
}
