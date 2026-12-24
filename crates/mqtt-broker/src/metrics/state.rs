//! Gauge ownership follows held state, including error and cancellation exits.

use mqtt_session::session::Session;

#[derive(Debug)]
pub(crate) struct GaugeValue {
    gauge: ::metrics::Gauge,
    value: f64,
}

impl GaugeValue {
    pub(crate) fn new(name: &'static str, value: usize) -> Self {
        let gauge = ::metrics::gauge!(name);
        gauge.increment(value as f64);
        Self {
            gauge,
            value: value as f64,
        }
    }

    fn set(&mut self, value: usize) {
        let value = value as f64;
        self.gauge.increment(value - self.value);
        self.value = value;
    }
}

impl Drop for GaugeValue {
    fn drop(&mut self) {
        self.gauge.decrement(self.value);
    }
}

pub(crate) struct SessionState {
    inflight: GaugeValue,
    queued: GaugeValue,
    bytes: GaugeValue,
}

impl SessionState {
    pub(crate) fn new() -> Self {
        Self {
            inflight: GaugeValue::new("mqtt_inflight", 0),
            queued: GaugeValue::new("mqtt_session_queue_depth", 0),
            bytes: GaugeValue::new("mqtt_session_buffered_bytes", 0),
        }
    }

    pub(crate) fn update(&mut self, session: &Session) {
        self.inflight
            .set(session.outbound_inflight() + session.inbound_inflight());
        self.queued.set(session.queued());
        self.bytes.set(session.buffered_bytes());
    }
}
