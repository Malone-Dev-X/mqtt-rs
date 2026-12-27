//! OTLP protobuf request construction from broker metrics and captured telemetry.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, metric::Data,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

use super::{RuntimeInner, unix_nanos};
use crate::metrics::recorder::MetricSeriesKind;

const SCOPE_NAME: &str = "mqtt-rs";

enum Accumulator {
    Counter(Vec<NumberDataPoint>),
    Gauge(Vec<NumberDataPoint>),
    Summary(Vec<SummaryDataPoint>),
}

pub(super) fn metrics_request(inner: &RuntimeInner) -> ExportMetricsServiceRequest {
    let now = unix_nanos();
    let start = inner.start_time;
    let mut groups: BTreeMap<String, Accumulator> = BTreeMap::new();
    for series in inner.recorder.series() {
        let attributes = attributes_from_labels(&series.labels);
        match series.kind {
            MetricSeriesKind::Counter => {
                push_number_point(
                    &mut groups,
                    &series.name,
                    MetricSeriesKind::Counter,
                    number_point(
                        attributes,
                        start,
                        now,
                        series.snapshot.counter as f64,
                        false,
                    ),
                );
            }
            MetricSeriesKind::Gauge => {
                push_number_point(
                    &mut groups,
                    &series.name,
                    MetricSeriesKind::Gauge,
                    number_point(attributes, start, now, series.snapshot.gauge, true),
                );
            }
            MetricSeriesKind::Histogram => {
                let entry = groups
                    .entry(series.name)
                    .or_insert_with(|| Accumulator::Summary(Vec::new()));
                if let Accumulator::Summary(points) = entry {
                    points.push(SummaryDataPoint {
                        attributes,
                        start_time_unix_nano: start,
                        time_unix_nano: now,
                        count: series.snapshot.histogram_records,
                        sum: series.snapshot.histogram_sum,
                        quantile_values: Vec::new(),
                        flags: 0,
                    });
                }
            }
        }
    }
    add_sys_metric(
        &mut groups,
        "mqtt_sys_connections",
        MetricSeriesKind::Gauge,
        inner.shared.registry.len() as f64,
        start,
        now,
    );
    add_sys_metric(
        &mut groups,
        "mqtt_sys_messages_received_total",
        MetricSeriesKind::Counter,
        inner.shared.sys_messages_recv.load(Ordering::Relaxed) as f64,
        start,
        now,
    );
    add_sys_metric(
        &mut groups,
        "mqtt_sys_messages_sent_total",
        MetricSeriesKind::Counter,
        inner.shared.sys_messages_sent.load(Ordering::Relaxed) as f64,
        start,
        now,
    );
    add_sys_metric(
        &mut groups,
        "mqtt_sys_bytes_received_total",
        MetricSeriesKind::Counter,
        inner.shared.sys_bytes_recv.load(Ordering::Relaxed) as f64,
        start,
        now,
    );
    add_sys_metric(
        &mut groups,
        "mqtt_sys_bytes_sent_total",
        MetricSeriesKind::Counter,
        inner.shared.sys_bytes_sent.load(Ordering::Relaxed) as f64,
        start,
        now,
    );

    let metrics = groups
        .into_iter()
        .map(|(name, accumulator)| {
            let data = match accumulator {
                Accumulator::Counter(points) => Data::Sum(Sum {
                    data_points: points,
                    aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    is_monotonic: true,
                }),
                Accumulator::Gauge(points) => Data::Gauge(Gauge {
                    data_points: points,
                }),
                Accumulator::Summary(points) => Data::Summary(Summary {
                    data_points: points,
                }),
            };
            Metric {
                name,
                description: String::new(),
                unit: String::new(),
                metadata: Vec::new(),
                data: Some(data),
            }
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(resource(inner)),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(scope()),
                metrics,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn add_sys_metric(
    groups: &mut BTreeMap<String, Accumulator>,
    name: &str,
    kind: MetricSeriesKind,
    value: f64,
    start: u64,
    now: u64,
) {
    let is_gauge = matches!(kind, MetricSeriesKind::Gauge);
    let point = number_point(Vec::new(), start, now, value, is_gauge);
    push_number_point(groups, name, kind, point);
}

fn push_number_point(
    groups: &mut BTreeMap<String, Accumulator>,
    name: &str,
    kind: MetricSeriesKind,
    point: NumberDataPoint,
) {
    let entry = groups.entry(name.to_owned()).or_insert_with(|| match kind {
        MetricSeriesKind::Counter => Accumulator::Counter(Vec::new()),
        MetricSeriesKind::Gauge | MetricSeriesKind::Histogram => Accumulator::Gauge(Vec::new()),
    });
    match entry {
        Accumulator::Counter(points) | Accumulator::Gauge(points) => points.push(point),
        Accumulator::Summary(_) => {}
    }
}

fn number_point(
    attributes: Vec<KeyValue>,
    start: u64,
    now: u64,
    value: f64,
    gauge: bool,
) -> NumberDataPoint {
    let value = if gauge {
        NumberValue::AsDouble(value)
    } else {
        NumberValue::AsInt(value.max(0.0).min(i64::MAX as f64) as i64)
    };
    NumberDataPoint {
        attributes,
        start_time_unix_nano: start,
        time_unix_nano: now,
        exemplars: Vec::new(),
        flags: 0,
        value: Some(value),
    }
}

pub(super) fn logs_request(
    inner: &RuntimeInner,
    records: Vec<LogRecord>,
) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource(inner)),
            scope_logs: vec![ScopeLogs {
                scope: Some(scope()),
                log_records: records,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

pub(super) fn traces_request(inner: &RuntimeInner, spans: Vec<Span>) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource(inner)),
            scope_spans: vec![ScopeSpans {
                scope: Some(scope()),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn resource(inner: &RuntimeInner) -> Resource {
    Resource {
        attributes: vec![
            string_kv("service.name".to_owned(), inner.config.service_name.clone()),
            string_kv(
                "service.version".to_owned(),
                env!("CARGO_PKG_VERSION").to_owned(),
            ),
        ],
        dropped_attributes_count: 0,
        entity_refs: Vec::new(),
    }
}

fn scope() -> InstrumentationScope {
    InstrumentationScope {
        name: SCOPE_NAME.to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        attributes: Vec::new(),
        dropped_attributes_count: 0,
    }
}

fn attributes_from_labels(labels: &[(String, String)]) -> Vec<KeyValue> {
    labels
        .iter()
        .map(|(key, value)| string_kv(key.clone(), value.clone()))
        .collect()
}

fn string_kv(key: String, value: String) -> KeyValue {
    KeyValue {
        key,
        value: Some(AnyValue {
            value: Some(Value::StringValue(value)),
        }),
        key_strindex: 0,
    }
}
