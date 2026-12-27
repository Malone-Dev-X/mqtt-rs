//! Tracing layer that captures structured events and spans for the OTLP exporter.

use std::sync::{Arc, OnceLock, RwLock};

use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, SeverityNumber};
use opentelemetry_proto::tonic::trace::v1::span::SpanKind;
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{Span, Status};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use super::{RuntimeInner, unix_nanos};

static GLOBAL: OnceLock<RwLock<Option<Arc<RuntimeInner>>>> = OnceLock::new();

pub(crate) fn set_global(inner: Arc<RuntimeInner>) {
    let slot = GLOBAL.get_or_init(|| RwLock::new(None));
    *slot
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(inner);
}

fn global_runtime() -> Option<Arc<RuntimeInner>> {
    GLOBAL
        .get()?
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Tracing layer that forwards events and spans to the active OTLP runtime.
#[derive(Clone, Default)]
pub struct OtlpLayer {
    inner: Option<Arc<RuntimeInner>>,
    global: bool,
}

impl OtlpLayer {
    pub(crate) fn global() -> Self {
        Self {
            inner: None,
            global: true,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_runtime(inner: Arc<RuntimeInner>) -> Self {
        Self {
            inner: Some(inner),
            global: false,
        }
    }

    fn runtime(&self) -> Option<Arc<RuntimeInner>> {
        if let Some(inner) = &self.inner {
            return Some(Arc::clone(inner));
        }
        if self.global {
            return global_runtime();
        }
        None
    }
}

#[derive(Clone)]
struct SpanState {
    trace_id: Vec<u8>,
    span_id: Vec<u8>,
    parent_span_id: Vec<u8>,
    name: String,
    start_time: u64,
    attributes: Vec<(String, String)>,
    has_error: bool,
}

struct FieldCollector {
    message: Option<String>,
    attributes: Vec<(String, String)>,
    has_error: bool,
}

impl FieldCollector {
    fn new() -> Self {
        Self {
            message: None,
            attributes: Vec::new(),
            has_error: false,
        }
    }

    fn record(&mut self, field: &Field, value: String) {
        let name = field.name();
        if name == "message" {
            self.message = Some(truncate(&value, 4096));
            return;
        }
        if is_sensitive(name) {
            return;
        }
        if name == "error" || name == "error_count" {
            self.has_error = true;
        }
        let value = truncate(&value, 1024);
        if let Some((_, existing)) = self
            .attributes
            .iter_mut()
            .find(|(existing, _)| existing == name)
        {
            *existing = value;
        } else if self.attributes.len() < 32 {
            self.attributes.push((name.to_owned(), value));
        }
    }
}

impl Visit for FieldCollector {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record(field, value.to_owned());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record(field, value.to_string());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record(field, value.to_string());
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record(field, value.to_string());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record(field, value.to_string());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record(field, format!("{value:?}"));
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.record(field, value.to_string());
    }
}

fn is_sensitive(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.contains("password")
        || lower.contains("token")
        || lower.contains("secret")
        || lower.contains("authorization")
        || lower.contains("auth_data")
        || lower.contains("authentication_data")
        || lower.contains("header")
}

fn truncate(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_owned();
    }
    value.chars().take(max_chars).collect()
}

fn key_values(attributes: Vec<(String, String)>) -> Vec<KeyValue> {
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

fn random_trace_id() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&rand::random::<u64>().to_le_bytes());
    bytes.extend_from_slice(&rand::random::<u64>().to_le_bytes());
    if bytes.iter().all(|byte| *byte == 0) {
        bytes[0] = 1;
    }
    bytes
}

fn random_span_id() -> Vec<u8> {
    let mut bytes = rand::random::<u64>().to_le_bytes().to_vec();
    if bytes.iter().all(|byte| *byte == 0) {
        bytes[0] = 1;
    }
    bytes
}

impl<S> Layer<S> for OtlpLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: Context<'_, S>,
    ) {
        let Some(runtime) = self.runtime() else {
            return;
        };
        if !runtime.config.logs && !runtime.config.traces {
            return;
        }
        let mut collector = FieldCollector::new();
        attrs.record(&mut collector);
        let parent = ctx
            .span(id)
            .and_then(|span| span.parent())
            .and_then(|parent| {
                let extensions = parent.extensions();
                extensions
                    .get::<SpanState>()
                    .map(|state| (state.trace_id.clone(), state.span_id.clone()))
            });
        let (trace_id, parent_span_id) = parent.unwrap_or_else(|| (random_trace_id(), Vec::new()));
        let state = SpanState {
            trace_id,
            span_id: random_span_id(),
            parent_span_id,
            name: attrs.metadata().name().to_owned(),
            start_time: unix_nanos(),
            attributes: collector.attributes,
            has_error: collector.has_error,
        };
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(state);
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        ctx: Context<'_, S>,
    ) {
        if self.runtime().is_none() {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut collector = FieldCollector::new();
        values.record(&mut collector);
        let mut extensions = span.extensions_mut();
        let Some(state) = extensions.get_mut::<SpanState>() else {
            return;
        };
        if collector.has_error {
            state.has_error = true;
        }
        for (key, value) in collector.attributes {
            if let Some((_, existing)) = state
                .attributes
                .iter_mut()
                .find(|(existing, _)| existing == &key)
            {
                *existing = value;
            } else if state.attributes.len() < 32 {
                state.attributes.push((key, value));
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(runtime) = self.runtime() else {
            return;
        };
        if !runtime.config.logs {
            return;
        }
        let mut collector = FieldCollector::new();
        event.record(&mut collector);
        let now = unix_nanos();
        let (severity_number, severity_text) = severity(event.metadata().level());
        let (trace_id, span_id) = ctx
            .lookup_current()
            .and_then(|span| {
                let extensions = span.extensions();
                extensions
                    .get::<SpanState>()
                    .map(|state| (state.trace_id.clone(), state.span_id.clone()))
            })
            .unwrap_or_default();
        let mut attributes = collector.attributes;
        if attributes.len() < 32 {
            attributes.push(("target".to_owned(), event.metadata().target().to_owned()));
        }
        let record = LogRecord {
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
        };
        runtime.push_log(record);
    }

    fn on_close(&self, id: tracing::span::Id, ctx: Context<'_, S>) {
        let Some(runtime) = self.runtime() else {
            return;
        };
        if !runtime.config.traces {
            return;
        }
        let state = ctx
            .span(&id)
            .and_then(|span| span.extensions_mut().remove::<SpanState>());
        let Some(state) = state else {
            return;
        };
        let end = unix_nanos().max(state.start_time);
        let status = Status {
            message: String::new(),
            code: if state.has_error {
                StatusCode::Error as i32
            } else {
                StatusCode::Ok as i32
            },
        };
        runtime.push_span(Span {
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
        });
    }
}
