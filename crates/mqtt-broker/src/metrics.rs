//! Broker metrics.

use mqtt_proto::QoS;

use crate::registry::DeliveryRefusal;

mod queue;
mod recorder;
pub(crate) use recorder::MetricSeriesKind;
mod state;
pub(crate) use queue::{QueueCharge, QueueMetrics};
pub(crate) use state::SessionState;

#[cfg(test)]
pub(crate) mod tests;

pub use recorder::{MetricSnapshot, SnapshotRecorder};

/// Increment a counter.
pub(crate) fn incr_counter(name: &'static str, labels: &[(&'static str, String)]) {
    metrics::counter!(name, labels).increment(1);
}

/// Increment by `by` (batch background sweep removals, Message Expiry purge).
pub(crate) fn incr_counter_by(name: &'static str, labels: &[(&'static str, String)], by: u64) {
    if by > 0 {
        metrics::counter!(name, labels).increment(by);
    }
}

/// Count one accepted inbound publication using static QoS labels.
pub(crate) fn publish_received(qos: QoS) {
    match qos {
        QoS::AtMostOnce => metrics::counter!("mqtt_publish_recv_total", "qos" => "0").increment(1),
        QoS::AtLeastOnce => metrics::counter!("mqtt_publish_recv_total", "qos" => "1").increment(1),
        QoS::ExactlyOnce => metrics::counter!("mqtt_publish_recv_total", "qos" => "2").increment(1),
        _ => {}
    }
}

/// Count one successfully written outbound PUBLISH using static QoS labels.
pub(crate) fn publish_sent(qos: QoS) {
    match qos {
        QoS::AtMostOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "0").increment(1),
        QoS::AtLeastOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "1").increment(1),
        QoS::ExactlyOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "2").increment(1),
        _ => {}
    }
}

/// Add accepted inbound payload bytes using a static direction label.
pub(crate) fn bytes_received(bytes: u64) {
    if bytes > 0 {
        metrics::counter!("mqtt_bytes_total", "direction" => "received").increment(bytes);
    }
}

/// Add successfully written payload bytes using a static direction label.
pub(crate) fn bytes_sent(bytes: u64) {
    if bytes > 0 {
        metrics::counter!("mqtt_bytes_total", "direction" => "sent").increment(bytes);
    }
}

pub(crate) fn publish_enqueued() {
    metrics::counter!("mqtt_publish_enqueued_total").increment(1);
}

pub(crate) fn publish_acknowledged() {
    metrics::counter!("mqtt_publish_acknowledged_total").increment(1);
}

pub(crate) fn publish_rejected() {
    metrics::counter!("mqtt_publish_rejected_total").increment(1);
}

pub(crate) fn inbound_persisted() {
    metrics::counter!("mqtt_inbound_persisted_total").increment(1);
}

pub(crate) fn publish_rate_limited(per_conn_ok: bool) {
    if per_conn_ok {
        metrics::counter!("mqtt_publish_rate_limited_total", "scope" => "global").increment(1);
    } else {
        metrics::counter!("mqtt_publish_rate_limited_total", "scope" => "per_conn").increment(1);
    }
}

pub(crate) fn outbound_dropped() {
    metrics::counter!("mqtt_dropped_outbound_total").increment(1);
}

pub(crate) fn outbound_evicted() {
    metrics::counter!("mqtt_outbound_evicted_total").increment(1);
}

pub(crate) fn outbound_refusal(reason: DeliveryRefusal) {
    match reason {
        DeliveryRefusal::ByteLimit => {
            metrics::counter!("mqtt_outbound_refusals_total", "reason" => "byte_limit").increment(1)
        }
        DeliveryRefusal::Full => {
            metrics::counter!("mqtt_outbound_refusals_total", "reason" => "full").increment(1)
        }
        DeliveryRefusal::Closed => {
            metrics::counter!("mqtt_outbound_refusals_total", "reason" => "closed").increment(1)
        }
    }
}

/// Set a gauge.
pub(crate) fn set_gauge(name: &'static str, value: f64) {
    metrics::gauge!(name).set(value);
}
