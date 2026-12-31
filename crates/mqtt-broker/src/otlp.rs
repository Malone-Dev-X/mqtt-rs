//! Native OTLP/HTTP protobuf exporter for metrics, logs, and traces.

mod capture;
mod encode;
mod http;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::broker_shared::BrokerShared;
use crate::config::OtlpConfig;
use crate::error::BrokerError;
use crate::metrics::SnapshotRecorder;

pub use capture::OtlpLayer;

const MAX_CAPTURED_LOGS: usize = 2048;
const MAX_CAPTURED_TRACES: usize = 2048;

/// Return the tracing capture layer that feeds the process-global OTLP runtime.
///
/// The layer is a no-op until [`PreparedOtlp::start`] registers a runtime.
#[must_use]
pub fn capture_layer() -> OtlpLayer {
    OtlpLayer::global()
}

pub(crate) struct RuntimeInner {
    pub(crate) config: OtlpConfig,
    pub(crate) recorder: SnapshotRecorder,
    pub(crate) shared: Arc<BrokerShared>,
    pub(crate) client: http::OtlpClient,
    pub(crate) start_time: u64,
    pub(crate) logs: Mutex<VecDeque<LogRecord>>,
    pub(crate) traces: Mutex<VecDeque<Span>>,
}

/// Validated OTLP exporter configuration and HTTPS connection pool.
pub struct PreparedOtlp {
    config: OtlpConfig,
    client: http::OtlpClient,
}

impl PreparedOtlp {
    /// Validate runtime-only OTLP material (such as the custom CA) before listeners bind.
    ///
    /// # Errors
    /// Return [`BrokerError::Otlp`] when the CA or exporter setup is invalid.
    pub fn prepare(config: &OtlpConfig) -> Result<Self, BrokerError> {
        config
            .validate()
            .map_err(|error| BrokerError::Otlp(error.to_string()))?;
        let client = http::OtlpClient::new(config)?;
        Ok(Self {
            config: config.clone(),
            client,
        })
    }

    /// Start the background export task and register the global tracing capture target.
    #[must_use]
    pub fn start(self, shared: Arc<BrokerShared>, recorder: SnapshotRecorder) -> OtlpRuntime {
        let inner = Arc::new(RuntimeInner {
            config: self.config,
            recorder,
            shared,
            client: self.client,
            start_time: unix_nanos(),
            logs: Mutex::new(VecDeque::new()),
            traces: Mutex::new(VecDeque::new()),
        });
        capture::set_global(Arc::clone(&inner));
        let (stop, mut stop_rx) = watch::channel(false);
        let task_inner = Arc::clone(&inner);
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(task_inner.config.export_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            flush(&task_inner).await;
                            break;
                        }
                    }
                    _ = interval.tick() => flush(&task_inner).await,
                }
            }
        });
        OtlpRuntime {
            inner,
            stop,
            task: Some(task),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Handle for a running OTLP exporter task.
pub struct OtlpRuntime {
    inner: Arc<RuntimeInner>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    timeout: Duration,
}

impl OtlpRuntime {
    /// Flush pending telemetry within a bounded timeout and stop the exporter task.
    pub async fn shutdown(mut self) {
        let _ = self.stop.send(true);
        if let Some(mut task) = self.task.take() {
            let deadline = self.inner.config.timeout + self.timeout;
            if tokio::time::timeout(deadline, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        capture::clear_global(&self.inner);
    }
}

impl Drop for OtlpRuntime {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        capture::clear_global(&self.inner);
    }
}

impl RuntimeInner {
    pub(crate) fn push_log(&self, record: LogRecord) {
        let mut queue = self
            .logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if queue.len() >= MAX_CAPTURED_LOGS {
            queue.pop_front();
        }
        queue.push_back(record);
    }

    pub(crate) fn push_span(&self, span: Span) {
        let mut queue = self
            .traces
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if queue.len() >= MAX_CAPTURED_TRACES {
            queue.pop_front();
        }
        queue.push_back(span);
    }

    fn drain_logs(&self) -> Vec<LogRecord> {
        let mut queue = self
            .logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.drain(..).collect()
    }

    fn drain_traces(&self) -> Vec<Span> {
        let mut queue = self
            .traces
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.drain(..).collect()
    }
}

async fn flush(inner: &Arc<RuntimeInner>) {
    if inner.config.metrics {
        let request = encode::metrics_request(inner);
        let body = request.encode_to_vec();
        if let Err(error) = inner.client.post("/v1/metrics", &body).await {
            tracing::warn!(signal = "metrics", %error, "OTLP export failed");
        }
    }
    if inner.config.logs {
        let records = inner.drain_logs();
        if !records.is_empty() {
            let request = encode::logs_request(inner, records);
            let body = request.encode_to_vec();
            if let Err(error) = inner.client.post("/v1/logs", &body).await {
                tracing::warn!(signal = "logs", %error, "OTLP export failed");
            }
        }
    }
    if inner.config.traces {
        let spans = inner.drain_traces();
        if !spans.is_empty() {
            let request = encode::traces_request(inner, spans);
            let body = request.encode_to_vec();
            if let Err(error) = inner.client.post("/v1/traces", &body).await {
                tracing::warn!(signal = "traces", %error, "OTLP export failed");
            }
        }
    }
}

pub(crate) fn unix_nanos() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0);
    LAST.fetch_max(now, Ordering::Relaxed).max(now)
}

#[cfg(test)]
mod tests;
