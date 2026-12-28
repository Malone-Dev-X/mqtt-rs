//! `tracing_subscriber` layer forwarding events and spans to the active OTLP runtime.

use std::sync::Arc;

use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use super::convert::{log_record, random_span_id, random_trace_id, span_record};
use super::fields::{FieldCollector, merge_attribute};
use super::global_runtime;
use crate::otlp::{RuntimeInner, unix_nanos};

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
pub(super) struct SpanState {
    pub(super) trace_id: Vec<u8>,
    pub(super) span_id: Vec<u8>,
    pub(super) parent_span_id: Vec<u8>,
    pub(super) name: String,
    pub(super) start_time: u64,
    pub(super) attributes: Vec<(String, String)>,
    pub(super) has_error: bool,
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
            merge_attribute(&mut state.attributes, key, value);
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
        let (trace_id, span_id) = ctx
            .lookup_current()
            .and_then(|span| {
                let extensions = span.extensions();
                extensions
                    .get::<SpanState>()
                    .map(|state| (state.trace_id.clone(), state.span_id.clone()))
            })
            .unwrap_or_default();
        runtime.push_log(log_record(event, collector, trace_id, span_id, now));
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
        runtime.push_span(span_record(state, unix_nanos()));
    }
}
