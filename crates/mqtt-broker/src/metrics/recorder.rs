//! An observable in-memory metrics recorder.
//!
//! The broker records `mqtt_*` counters and gauges through the `metrics` crate, but a
//! process only reports them when a [`metrics::Recorder`] is installed — otherwise every
//! record is a no-op. [`SnapshotRecorder`] is a lightweight default that accumulates values
//! and exposes them via [`SnapshotRecorder::snapshot`], so `--metrics` makes the counters
//! observable without pulling in a full exporter.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
    SharedString, Unit,
};
use parking_lot::Mutex;

/// A cheaply-clonable, shareable snapshot handle.
#[derive(Clone)]
pub struct SnapshotRecorder {
    inner: Arc<Inner>,
}

impl Default for SnapshotRecorder {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                values: Mutex::new(BTreeMap::new()),
            }),
        }
    }
}

struct Inner {
    values: Mutex<BTreeMap<String, Arc<Value>>>,
}

struct Value {
    counter: AtomicU64,
    gauge: Mutex<f64>,
    histogram_records: AtomicU64,
    histogram_sum: Mutex<f64>,
}

/// A single metric's observed state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MetricSnapshot {
    /// Total of all `increment`/`absolute` calls.
    pub counter: u64,
    /// Last `set` (or running `increment`/`decrement`) gauge value.
    pub gauge: f64,
    /// Number of histogram samples recorded.
    pub histogram_records: u64,
    /// Sum of recorded histogram samples.
    pub histogram_sum: f64,
}

impl SnapshotRecorder {
    /// Create an empty recorder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Install this recorder as the process-global `metrics` recorder.
    ///
    /// Returns a shareable handle for [`snapshot`](Self::snapshot). Fails (once per
    /// process) if a global recorder is already installed.
    pub fn install_global(
        self,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync + 'static>> {
        let global: Box<dyn metrics::Recorder + Send + Sync> = Box::new(self.clone());
        metrics::set_global_recorder(global)
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync + 'static> { Box::new(e) })?;
        Ok(self)
    }

    /// All recorded values, keyed by metric name (labels included in the key).
    pub fn snapshot(&self) -> BTreeMap<String, MetricSnapshot> {
        let values = self.inner.values.lock();
        values
            .iter()
            .map(|(name, value)| {
                (
                    name.clone(),
                    MetricSnapshot {
                        counter: value.counter.load(Ordering::Relaxed),
                        gauge: *value.gauge.lock(),
                        histogram_records: value.histogram_records.load(Ordering::Relaxed),
                        histogram_sum: *value.histogram_sum.lock(),
                    },
                )
            })
            .collect()
    }
}

impl metrics::Recorder for SnapshotRecorder {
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

impl SnapshotRecorder {
    fn value(&self, name: &str) -> Arc<Value> {
        self.inner
            .values
            .lock()
            .entry(name.to_string())
            .or_insert_with(|| {
                Arc::new(Value {
                    counter: AtomicU64::new(0),
                    gauge: Mutex::new(0.0),
                    histogram_records: AtomicU64::new(0),
                    histogram_sum: Mutex::new(0.0),
                })
            })
            .clone()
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
        self.histogram_records.fetch_add(1, Ordering::Relaxed);
        *self.histogram_sum.lock() += value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_reflects_recorded_values() {
        let rec = SnapshotRecorder::new();
        let counter = metrics::Counter::from_arc(rec.value("mqtt_publish_enqueued_total"));
        counter.increment(3);
        counter.absolute(5);
        let gauge = metrics::Gauge::from_arc(rec.value("mqtt_queue_depth"));
        gauge.set(42.0);
        let hist = metrics::Histogram::from_arc(rec.value("mqtt_route_match_duration_seconds"));
        hist.record(0.5);
        hist.record(1.5);

        let snap = rec.snapshot();
        assert_eq!(
            snap["mqtt_publish_enqueued_total"].counter, 5,
            "absolute wins over the running increment"
        );
        assert_eq!(snap["mqtt_queue_depth"].gauge, 42.0);
        assert_eq!(
            snap["mqtt_route_match_duration_seconds"].histogram_records,
            2
        );
        assert_eq!(snap["mqtt_route_match_duration_seconds"].histogram_sum, 2.0);
    }

    #[test]
    fn fresh_recorder_is_empty() {
        assert!(SnapshotRecorder::new().snapshot().is_empty());
    }
}
