//! OTLP metrics request assembly from recorded series and live `$SYS` counters.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Metric, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, metric::Data,
};

use super::common::attributes_from_labels;
use super::points::{Accumulator, add_sys_metric, number_point, push_number_point};
use super::signals::{resource, scope};
use crate::metrics::MetricSeriesKind;
use crate::otlp::{RuntimeInner, unix_nanos};

pub(in crate::otlp) fn metrics_request(inner: &RuntimeInner) -> ExportMetricsServiceRequest {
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
