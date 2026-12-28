//! OTLP metric accumulator and number/summary data point construction.

use std::collections::BTreeMap;

use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{NumberDataPoint, SummaryDataPoint};

use crate::metrics::MetricSeriesKind;

pub(super) enum Accumulator {
    Counter(Vec<NumberDataPoint>),
    Gauge(Vec<NumberDataPoint>),
    Summary(Vec<SummaryDataPoint>),
}

pub(super) fn add_sys_metric(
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

pub(super) fn push_number_point(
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

pub(super) fn number_point(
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
