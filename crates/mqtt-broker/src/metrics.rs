//! Broker metrics.

use metrics::describe_counter;
use metrics::describe_gauge;
use metrics::describe_histogram;
use mqtt_proto::qos::QoS;

use crate::registry::DeliveryRefusal;

mod queue;
pub mod recorder;
mod state;
pub(crate) use queue::{QueueCharge, QueueMetrics};
pub(crate) use state::SessionState;

#[cfg(test)]
pub(crate) mod tests;

pub use recorder::{MetricSnapshot, SnapshotRecorder};

/// Initialize metric descriptions (idempotent).
pub fn init_descriptors() {
    describe_gauge!("mqtt_active_connections", "当前活跃连接数");
    describe_gauge!(
        "mqtt_persistent_sessions",
        "最近一次成功存储枚举的持久会话记录数"
    );
    describe_gauge!("mqtt_inflight", "活跃 Session 入站及出站 QoS 交换数");
    describe_gauge!("mqtt_queue_depth", "在线连接投递队列条数");
    describe_gauge!("mqtt_queue_bytes", "在线连接投递队列计费字节数");
    describe_gauge!("mqtt_session_queue_depth", "活跃 Session 等待发送的条数");
    describe_gauge!(
        "mqtt_session_buffered_bytes",
        "活跃 Session 持有的出站计费字节数"
    );
    describe_histogram!("mqtt_route_match_duration_seconds", "路由匹配延迟直方图");
    describe_counter!(
        "mqtt_publish_recv_total",
        "通过发布 ACL 的应用消息数，含 Will"
    );
    describe_counter!(
        "mqtt_publish_enqueued_total",
        "成功进入在线连接投递队列的次数"
    );
    describe_counter!(
        "mqtt_publish_sent_total",
        "成功完成传输写出的 PUBLISH 次数，含重放"
    );
    describe_counter!(
        "mqtt_publish_acknowledged_total",
        "QoS1/2 出站交换成功确认数"
    );
    describe_counter!("mqtt_publish_rejected_total", "QoS1/2 出站交换被对端拒绝数");
    describe_counter!(
        "mqtt_publish_rate_limited_total",
        "按 scope（per_conn/global）统计被入口限速丢弃的应用消息数"
    );
    describe_counter!(
        "mqtt_packet_too_large_dropped_total",
        "超过接收方报文长度上限的本地丢弃数"
    );
    describe_counter!(
        "mqtt_bytes_total",
        "已接受及成功写出消息的载荷字节数，按 direction 区分"
    );
    describe_counter!("mqtt_store_errors_total", "Broker 存储接口返回错误的次数");
    describe_counter!("mqtt_dropped_outbound_total", "在线队列拒绝的投递次数");
    describe_counter!(
        "mqtt_slow_consumer_disconnects",
        "因慢消费首次请求断开的连接数"
    );
    describe_counter!("mqtt_outbound_refusals_total", "按原因统计在线队列拒绝次数");
    describe_counter!("mqtt_protocol_errors_total", "协议错误计数");
    describe_counter!(
        "mqtt_offline_expired_purged_total",
        "后台 sweep 清理的过期离线消息数"
    );
    describe_counter!(
        "mqtt_retained_quota_rejected_total",
        "保留消息配额超限被拒绝的写入次数"
    );
    describe_counter!(
        "mqtt_retained_expired_purged_total",
        "后台 sweep 清理的过期保留消息数"
    );
}

/// Increment a counter.
pub fn incr_counter(name: &'static str, labels: &[(&'static str, String)]) {
    metrics::counter!(name, labels).increment(1);
}

/// Increment by `by` (batch background sweep removals, Message Expiry purge).
pub fn incr_counter_by(name: &'static str, labels: &[(&'static str, String)], by: u64) {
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
    }
}

/// Count one successfully written outbound PUBLISH using static QoS labels.
pub(crate) fn publish_sent(qos: QoS) {
    match qos {
        QoS::AtMostOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "0").increment(1),
        QoS::AtLeastOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "1").increment(1),
        QoS::ExactlyOnce => metrics::counter!("mqtt_publish_sent_total", "qos" => "2").increment(1),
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
pub fn set_gauge(name: &'static str, value: f64) {
    metrics::gauge!(name).set(value);
}
