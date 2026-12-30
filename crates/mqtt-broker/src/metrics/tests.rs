//! Per-test recorder; never installs process-global state or crosses test threads.

use ::metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
    SharedString, Unit,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Default)]
pub(crate) struct Recorder {
    values: Mutex<BTreeMap<String, Arc<Value>>>,
}

#[derive(Default)]
pub(crate) struct Value {
    pub counter: AtomicU64,
    pub gauge: Mutex<f64>,
    pub histogram: Mutex<Vec<f64>>,
}

impl Recorder {
    pub fn value(&self, name: &str) -> Arc<Value> {
        self.values.lock().entry(name.into()).or_default().clone()
    }
    pub fn count(&self, name: &str) -> u64 {
        self.value(name).counter.load(Ordering::Relaxed)
    }
    pub fn gauge(&self, name: &str) -> f64 {
        *self.value(name).gauge.lock()
    }
}

use crate::metrics;

type RecordedLabels = Vec<(String, String)>;
type RecordedKey = (String, RecordedLabels);

#[derive(Default)]
struct LabelRecorder {
    keys: Mutex<Vec<RecordedKey>>,
}

impl ::metrics::Recorder for LabelRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        self.keys.lock().push((
            key.name().to_owned(),
            key.labels()
                .map(|label| (label.key().to_owned(), label.value().to_owned()))
                .collect(),
        ));
        Counter::from_arc(Arc::new(Value::default()))
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(Value::default()))
    }
    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::new(Value::default()))
    }
}

#[test]
fn hot_path_helpers_preserve_names_and_static_labels() {
    let recorder = LabelRecorder::default();
    ::metrics::with_local_recorder(&recorder, || {
        for qos in [
            mqtt_proto::QoS::AtMostOnce,
            mqtt_proto::QoS::AtLeastOnce,
            mqtt_proto::QoS::ExactlyOnce,
        ] {
            metrics::publish_received(qos);
            metrics::publish_sent(qos);
        }
        metrics::bytes_received(5);
        metrics::bytes_sent(7);
        metrics::bytes_received(0);
        metrics::bytes_sent(0);
        metrics::publish_enqueued();
        metrics::publish_acknowledged();
        metrics::publish_rejected();
        metrics::inbound_persisted();
        metrics::publish_rate_limited(true);
        metrics::publish_rate_limited(false);
        metrics::outbound_dropped();
        metrics::outbound_evicted();
        metrics::outbound_refusal(crate::registry::DeliveryRefusal::ByteLimit);
        metrics::outbound_refusal(crate::registry::DeliveryRefusal::Full);
        metrics::outbound_refusal(crate::registry::DeliveryRefusal::Closed);
    });
    let keys = recorder.keys.lock();
    let expected = [
        ("mqtt_publish_recv_total", vec![("qos", "0")]),
        ("mqtt_publish_recv_total", vec![("qos", "1")]),
        ("mqtt_publish_recv_total", vec![("qos", "2")]),
        ("mqtt_publish_sent_total", vec![("qos", "0")]),
        ("mqtt_publish_sent_total", vec![("qos", "1")]),
        ("mqtt_publish_sent_total", vec![("qos", "2")]),
        ("mqtt_bytes_total", vec![("direction", "received")]),
        ("mqtt_bytes_total", vec![("direction", "sent")]),
        ("mqtt_publish_enqueued_total", vec![]),
        ("mqtt_publish_acknowledged_total", vec![]),
        ("mqtt_publish_rejected_total", vec![]),
        ("mqtt_inbound_persisted_total", vec![]),
        ("mqtt_publish_rate_limited_total", vec![("scope", "global")]),
        (
            "mqtt_publish_rate_limited_total",
            vec![("scope", "per_conn")],
        ),
        ("mqtt_dropped_outbound_total", vec![]),
        ("mqtt_outbound_evicted_total", vec![]),
        (
            "mqtt_outbound_refusals_total",
            vec![("reason", "byte_limit")],
        ),
        ("mqtt_outbound_refusals_total", vec![("reason", "full")]),
        ("mqtt_outbound_refusals_total", vec![("reason", "closed")]),
    ];
    for (name, labels) in expected {
        let want: Vec<(String, String)> = labels
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect();
        assert!(
            keys.iter().any(|(actual_name, actual_labels)| {
                actual_name == name && actual_labels == &want
            }),
            "missing {name} {want:?} in {keys:?}"
        );
    }
    assert_eq!(
        keys.iter()
            .filter(|(name, _)| name == "mqtt_bytes_total")
            .count(),
        2,
        "zero-sized bytes must not register extra samples"
    );
}

impl ::metrics::Recorder for Recorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.value(key.name()))
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.value(key.name()))
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.value(key.name()))
    }
}

impl CounterFn for Value {
    fn increment(&self, value: u64) {
        self.counter.fetch_add(value, Ordering::Relaxed);
    }
    fn absolute(&self, value: u64) {
        self.counter.fetch_max(value, Ordering::Relaxed);
    }
}
impl GaugeFn for Value {
    fn increment(&self, value: f64) {
        *self.gauge.lock() += value;
    }
    fn decrement(&self, value: f64) {
        *self.gauge.lock() -= value;
    }
    fn set(&self, value: f64) {
        *self.gauge.lock() = value;
    }
}
impl HistogramFn for Value {
    fn record(&self, value: f64) {
        self.histogram.lock().push(value);
    }
}
