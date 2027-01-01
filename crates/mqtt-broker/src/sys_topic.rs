//! $SYS/# topics (MQTT 3.1/3.1.1/5.0): broker periodically publishes metrics for `$SYS/#` subscribers.
//!
//! Responsibility: collect and deliver metrics. No I/O or connection management; reuse router + registry delivery.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mqtt_proto::QoS;
use mqtt_proto::packet::Publish;
use mqtt_proto::properties::Properties;
use mqtt_proto::topic::TopicName;
use tokio::time;

use crate::broker_shared::BrokerShared;
use crate::deliver::RoutedPublish;

/// Whether a topic belongs to the broker-owned `$SYS` namespace.
pub(crate) fn is_reserved_topic(topic: &str) -> bool {
    topic.starts_with("$SYS")
}

/// Broker system-topic path constants.
mod paths {
    /// Current active connections.
    pub const CONNECTIONS: &str = "$SYS/broker/connections";
    /// Total received messages.
    pub const MESSAGES_RECEIVED: &str = "$SYS/broker/messages/received";
    /// Total sent messages.
    pub const MESSAGES_SENT: &str = "$SYS/broker/messages/sent";
    /// Total received bytes.
    pub const BYTES_RECEIVED: &str = "$SYS/broker/bytes/received";
    /// Total sent bytes.
    pub const BYTES_SENT: &str = "$SYS/broker/bytes/sent";
}

/// Deliver a system-topic message to all online `$SYS/#` subscribers.
///
/// Use router matching + registry online delivery; no offline queue (system topics are not persisted).
fn publish_sys_topic(shared: &BrokerShared, topic: &str, payload: &[u8]) {
    let topic_name = match TopicName::new(topic) {
        Ok(t) => t,
        Err(_) => return,
    };
    let publish = Publish {
        topic: topic_name,
        packet_id: None,
        qos: QoS::AtMostOnce,
        dup: false,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        props: Properties::new(),
    };

    let recipients = shared.router.recipients(&publish.topic);
    for r in &recipients {
        if let Some(handle) = shared.registry.get(&r.client_id) {
            let rp =
                RoutedPublish::from_publish(&publish, &r.client_id, r.options, r.sub_ids.clone());
            // Reject before a system update can occupy another fitting delivery's queue slot.
            if !handle.fits_outbound(&rp.msg) {
                crate::metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
                continue;
            }
            let _ = handle.try_deliver(rp);
        }
    }
}

/// Collect current system metrics and publish to `$SYS/#`.
///
/// Live connection count from `registry.len()`; message/byte counts from `BrokerShared` atomics.
fn publish_system_topics(shared: &BrokerShared) {
    let connections = shared.registry.len();
    let messages_recv = shared
        .sys_messages_recv
        .load(std::sync::atomic::Ordering::Relaxed);
    let messages_sent = shared
        .sys_messages_sent
        .load(std::sync::atomic::Ordering::Relaxed);
    let bytes_recv = shared
        .sys_bytes_recv
        .load(std::sync::atomic::Ordering::Relaxed);
    let bytes_sent = shared
        .sys_bytes_sent
        .load(std::sync::atomic::Ordering::Relaxed);

    publish_sys_topic(
        shared,
        paths::CONNECTIONS,
        connections.to_string().as_bytes(),
    );
    publish_sys_topic(
        shared,
        paths::MESSAGES_RECEIVED,
        messages_recv.to_string().as_bytes(),
    );
    publish_sys_topic(
        shared,
        paths::MESSAGES_SENT,
        messages_sent.to_string().as_bytes(),
    );
    publish_sys_topic(
        shared,
        paths::BYTES_RECEIVED,
        bytes_recv.to_string().as_bytes(),
    );
    publish_sys_topic(shared, paths::BYTES_SENT, bytes_sent.to_string().as_bytes());
}

/// Background system-topic publish loop.
///
/// Collect and publish `$SYS/#` metrics every `interval`.
/// Spawned by broker users alongside accept_loop, like `expiry_sweep_loop`.
pub async fn system_topic_loop(shared: Arc<BrokerShared>, interval: Duration) {
    let mut ticker = time::interval(interval);
    loop {
        ticker.tick().await;
        publish_system_topics(&shared);
    }
}

#[cfg(test)]
mod tests;
