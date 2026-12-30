//! An observable in-memory metrics recorder.
//!
//! The broker records `mqtt_*` counters and gauges through the `metrics` crate, but a
//! process only reports them when a [`metrics::Recorder`] is installed — otherwise every
//! record is a no-op. [`SnapshotRecorder`] accumulates values as labelled series and exposes
//! them via [`SnapshotRecorder::snapshot`] or the broker operations HTTP endpoint.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata,
    SharedString, Unit,
};
use parking_lot::{Mutex, RwLock};

/// A cheaply-clonable, shareable snapshot handle.
#[derive(Clone)]
pub struct SnapshotRecorder {
    inner: Arc<Inner>,
}

impl Default for SnapshotRecorder {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                values: RwLock::new(HashMap::new()),
            }),
        }
    }
}

struct Inner {
    /// Stored by `metrics::Key`'s precomputed hash so registration avoids
    /// rebuilding owned name/label strings on every metric call.
    values: RwLock<HashMap<u64, Vec<Series>>>,
}

struct Series {
    key: Key,
    value: Arc<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricKey {
    name: String,
    labels: Vec<(String, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

struct Value {
    kind: MetricKind,
    counter: AtomicU64,
    gauge: Mutex<f64>,
    histogram_records: AtomicU64,
    histogram_sum: Mutex<f64>,
}

impl Value {
    fn snapshot(&self) -> MetricSnapshot {
        MetricSnapshot {
            counter: self.counter.load(Ordering::Relaxed),
            gauge: *self.gauge.lock(),
            histogram_records: self.histogram_records.load(Ordering::Relaxed),
            histogram_sum: *self.histogram_sum.lock(),
        }
    }
}

/// Metric series kind used by the OTLP exporter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetricSeriesKind {
    /// Monotonic cumulative counter.
    Counter,
    /// Instantaneous gauge.
    Gauge,
    /// Summary-style histogram with count and sum.
    Histogram,
}

/// One labelled metric series with its current snapshot.
#[derive(Debug, Clone)]
pub(crate) struct MetricSeries {
    pub(crate) name: String,
    pub(crate) labels: Vec<(String, String)>,
    pub(crate) kind: MetricSeriesKind,
    pub(crate) snapshot: MetricSnapshot,
}

/// A single metric series' observed state.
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

    /// All recorded series, keyed by the canonical `name{label="value",...}` identifier.
    ///
    /// Series with different labels remain distinct entries; labels are sorted by key.
    pub fn snapshot(&self) -> BTreeMap<String, MetricSnapshot> {
        let values = self.inner.values.read();
        sorted_entries(&values)
            .into_iter()
            .map(|(key, value)| (key.canonical(), value.snapshot()))
            .collect()
    }

    pub(crate) fn series(&self) -> Vec<MetricSeries> {
        let values = self.inner.values.read();
        sorted_entries(&values)
            .into_iter()
            .map(|(key, value)| MetricSeries {
                name: key.name,
                labels: key.labels,
                kind: match value.kind {
                    MetricKind::Counter => MetricSeriesKind::Counter,
                    MetricKind::Gauge => MetricSeriesKind::Gauge,
                    MetricKind::Histogram => MetricSeriesKind::Histogram,
                },
                snapshot: value.snapshot(),
            })
            .collect()
    }

    /// Prometheus text exposition for all recorded series.
    pub(crate) fn render_prometheus(&self) -> String {
        let values = self.inner.values.read();
        let entries = sorted_entries(&values);
        let mut out = String::new();
        let mut family: Option<&str> = None;
        for (key, value) in &entries {
            if family != Some(key.name.as_str()) {
                family = Some(key.name.as_str());
                let kind = match value.kind {
                    MetricKind::Counter => "counter",
                    MetricKind::Gauge => "gauge",
                    MetricKind::Histogram => "summary",
                };
                let _ = writeln!(out, "# TYPE {} {kind}", key.name);
            }
            let labels = key.labels_text();
            match value.kind {
                MetricKind::Counter => {
                    let _ = writeln!(
                        out,
                        "{}{labels} {}",
                        key.name,
                        value.counter.load(Ordering::Relaxed)
                    );
                }
                MetricKind::Gauge => {
                    let _ = writeln!(
                        out,
                        "{}{labels} {}",
                        key.name,
                        format_float(*value.gauge.lock())
                    );
                }
                MetricKind::Histogram => {
                    let _ = writeln!(
                        out,
                        "{}_count{labels} {}",
                        key.name,
                        value.histogram_records.load(Ordering::Relaxed)
                    );
                    let _ = writeln!(
                        out,
                        "{}_sum{labels} {}",
                        key.name,
                        format_float(*value.histogram_sum.lock())
                    );
                }
            }
        }
        out
    }

    fn value(&self, key: &Key, kind: MetricKind) -> Arc<Value> {
        let hash = key.get_hash();
        if let Some(value) = find_series(&self.inner.values.read(), hash, key) {
            return value;
        }
        let mut values = self.inner.values.write();
        let bucket = values.entry(hash).or_default();
        if let Some(series) = bucket.iter().find(|series| series.key == *key) {
            return Arc::clone(&series.value);
        }
        let value = Arc::new(Value {
            kind,
            counter: AtomicU64::new(0),
            gauge: Mutex::new(0.0),
            histogram_records: AtomicU64::new(0),
            histogram_sum: Mutex::new(0.0),
        });
        bucket.push(Series {
            key: key.to_retained(),
            value: Arc::clone(&value),
        });
        value
    }
}

fn find_series(values: &HashMap<u64, Vec<Series>>, hash: u64, key: &Key) -> Option<Arc<Value>> {
    values
        .get(&hash)?
        .iter()
        .find(|series| series.key == *key)
        .map(|series| Arc::clone(&series.value))
}

fn sorted_entries(values: &HashMap<u64, Vec<Series>>) -> Vec<(MetricKey, &Arc<Value>)> {
    let mut entries: Vec<_> = values
        .values()
        .flatten()
        .map(|series| (MetricKey::from_key(&series.key), &series.value))
        .collect();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    entries
}

impl MetricKey {
    fn from_key(key: &Key) -> Self {
        let mut labels: Vec<(String, String)> = key
            .labels()
            .map(|label| (label.key().to_owned(), label.value().to_owned()))
            .collect();
        labels.sort();
        Self {
            name: key.name().to_owned(),
            labels,
        }
    }

    fn canonical(&self) -> String {
        format!("{}{}", self.name, self.labels_text())
    }

    fn labels_text(&self) -> String {
        if self.labels.is_empty() {
            return String::new();
        }
        let mut out = String::from("{");
        for (index, (key, value)) in self.labels.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(key);
            out.push_str("=\"");
            escape_label_value(&mut out, value);
            out.push('"');
        }
        out.push('}');
        out
    }
}

fn escape_label_value(out: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
}

fn format_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "+Inf".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_owned()
    } else {
        value.to_string()
    }
}

impl metrics::Recorder for SnapshotRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.value(key, MetricKind::Counter))
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.value(key, MetricKind::Gauge))
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.value(key, MetricKind::Histogram))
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
mod tests;
