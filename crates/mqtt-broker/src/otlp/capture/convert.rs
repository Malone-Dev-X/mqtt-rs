//! Conversion of captured tracing fields into OTLP log records and spans.

use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, SeverityNumber};
use opentelemetry_proto::tonic::trace::v1::span::SpanKind;
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{Span, Status};
use tracing::{Event, Level};

use super::fields::FieldCollector;
use super::layer::SpanState;

pub(super) fn key_values(attributes: Vec<(String, String)>) -> Vec<KeyValue> {
    attributes
        .into_iter()
        .map(|(key, value)| KeyValue {
            key,
            value: Some(AnyValue {
                value: Some(Value::StringValue(value)),
            }),
            key_strindex: 0,
        })
        .collect()
}

fn severity(level: &Level) -> (SeverityNumber, &'static str) {
    match *level {
        Level::ERROR => (SeverityNumber::Error, "ERROR"),
        Level::WARN => (SeverityNumber::Warn, "WARN"),
        Level::INFO => (SeverityNumber::Info, "INFO"),
        Level::DEBUG => (SeverityNumber::Debug, "DEBUG"),
        Level::TRACE => (SeverityNumber::Trace, "TRACE"),
    }
}

pub(super) fn random_trace_id() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&rand::random::<u64>().to_le_bytes());
    bytes.extend_from_slice(&rand::random::<u64>().to_le_bytes());
    if bytes.iter().all(|byte| *byte == 0) {
        bytes[0] = 1;
    }
    bytes
}

pub(super) fn random_span_id() -> Vec<u8> {
    let mut bytes = rand::random::<u64>().to_le_bytes().to_vec();
    if bytes.iter().all(|byte| *byte == 0) {
        bytes[0] = 1;
    }
    bytes
}

pub(super) fn log_record(
    event: &Event<'_>,
    collector: FieldCollector,
    trace_id: Vec<u8>,
    span_id: Vec<u8>,
    now: u64,
) -> LogRecord {
    let (severity_number, severity_text) = severity(event.metadata().level());
    let mut attributes = collector.attributes;
    if attributes.len() < 32 {
        attributes.push(("target".to_owned(), event.metadata().target().to_owned()));
    }
    LogRecord {
        time_unix_nano: now,
        observed_time_unix_nano: now,
        severity_number: severity_number as i32,
        severity_text: severity_text.to_owned(),
        body: Some(AnyValue {
            value: Some(Value::StringValue(
                collector
                    .message
                    .unwrap_or_else(|| event.metadata().name().to_owned()),
            )),
        }),
        attributes: key_values(attributes),
        dropped_attributes_count: 0,
        flags: 0,
        trace_id,
        span_id,
        event_name: event.metadata().name().to_owned(),
    }
}

pub(super) fn span_record(state: SpanState, end: u64) -> Span {
    let end = end.max(state.start_time);
    let status = Status {
        message: String::new(),
        code: if state.has_error {
            StatusCode::Error as i32
        } else {
            StatusCode::Ok as i32
        },
    };
    Span {
        trace_id: state.trace_id,
        span_id: state.span_id,
        trace_state: String::new(),
        parent_span_id: state.parent_span_id,
        flags: 0,
        name: state.name,
        kind: SpanKind::Internal as i32,
        start_time_unix_nano: state.start_time,
        end_time_unix_nano: end,
        attributes: key_values(state.attributes),
        dropped_attributes_count: 0,
        events: Vec::new(),
        dropped_events_count: 0,
        links: Vec::new(),
        dropped_links_count: 0,
        status: Some(status),
    }
}
