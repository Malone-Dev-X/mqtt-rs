//! Share recorder handles per connection; each queued value only owns its charge.

use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct QueueMetrics {
    depth: ::metrics::Gauge,
    bytes: ::metrics::Gauge,
}

impl QueueMetrics {
    pub(crate) fn new() -> Self {
        Self {
            depth: ::metrics::gauge!("mqtt_queue_depth"),
            bytes: ::metrics::gauge!("mqtt_queue_bytes"),
        }
    }

    pub(crate) fn charge(self: &Arc<Self>, bytes: usize) -> QueueCharge {
        self.depth.increment(1.0);
        self.bytes.increment(bytes as f64);
        QueueCharge {
            metrics: self.clone(),
            bytes,
        }
    }
}

#[derive(Debug)]
pub(crate) struct QueueCharge {
    metrics: Arc<QueueMetrics>,
    bytes: usize,
}

impl Drop for QueueCharge {
    fn drop(&mut self) {
        self.metrics.depth.decrement(1.0);
        self.metrics.bytes.decrement(self.bytes as f64);
    }
}
