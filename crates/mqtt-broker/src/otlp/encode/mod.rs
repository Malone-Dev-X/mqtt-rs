//! OTLP protobuf request construction from broker metrics and captured telemetry.

mod common;
mod metrics;
mod points;
mod signals;

pub(super) use metrics::metrics_request;
pub(super) use signals::{logs_request, traces_request};
