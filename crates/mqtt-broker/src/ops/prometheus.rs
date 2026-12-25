//! Prometheus text rendering for recorded broker metrics and `$SYS` counters.

use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use crate::broker_shared::BrokerShared;
use crate::metrics::SnapshotRecorder;

pub(crate) fn render(recorder: &SnapshotRecorder, shared: &BrokerShared) -> String {
    let mut out = recorder.render_prometheus();
    append_family(
        &mut out,
        "mqtt_sys_connections",
        "gauge",
        &shared.registry.len().to_string(),
    );
    append_family(
        &mut out,
        "mqtt_sys_messages_received_total",
        "counter",
        &shared.sys_messages_recv.load(Ordering::Relaxed).to_string(),
    );
    append_family(
        &mut out,
        "mqtt_sys_messages_sent_total",
        "counter",
        &shared.sys_messages_sent.load(Ordering::Relaxed).to_string(),
    );
    append_family(
        &mut out,
        "mqtt_sys_bytes_received_total",
        "counter",
        &shared.sys_bytes_recv.load(Ordering::Relaxed).to_string(),
    );
    append_family(
        &mut out,
        "mqtt_sys_bytes_sent_total",
        "counter",
        &shared.sys_bytes_sent.load(Ordering::Relaxed).to_string(),
    );
    out
}

fn append_family(out: &mut String, name: &str, kind: &str, value: &str) {
    let _ = writeln!(out, "# TYPE {name} {kind}");
    let _ = writeln!(out, "{name} {value}");
}
