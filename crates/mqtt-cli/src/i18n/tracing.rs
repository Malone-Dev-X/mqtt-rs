//! Event formatter uses stable message identifiers attached by domain libraries.
use mqtt_i18n::{Value, sanitize_diagnostic};
use std::fmt;
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    fmt::{FmtContext, FormatEvent, FormatFields, format::Writer},
    registry::LookupSpan,
};

#[cfg(test)]
mod tests;

pub struct Localized;
#[derive(Default)]
struct Fields {
    id: Option<String>,
    message: Option<String>,
    values: Vec<(String, String)>,
}

impl Fields {
    fn record_value(&mut self, field: &Field, value: String) {
        let value = sanitize_diagnostic(&value);
        // Quoting keeps credential fields containing whitespace a single value.
        let labeled = format!("{}={value:?}", field.name());
        let sanitized = sanitize_diagnostic(&labeled);
        let value = if sanitized == labeled {
            value
        } else {
            sanitized[field.name().len() + 1..]
                .trim_matches('"')
                .to_owned()
        };
        self.values.push((field.name().into(), value));
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "i18n_id" {
            self.id = Some(value.into());
        } else if field.name() == "message" {
            self.message = Some(sanitize_diagnostic(value));
        } else {
            self.record_value(field, value.into());
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(sanitize_diagnostic(&format!("{value:?}")));
        } else {
            self.record_value(field, format!("{value:?}"));
        }
    }
}
impl<S, N> FormatEvent<S, N> for Localized
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let level = match *event.metadata().level() {
            tracing::Level::ERROR => "cli-log-error",
            tracing::Level::WARN => "cli-log-warn",
            tracing::Level::INFO => "cli-log-info",
            tracing::Level::DEBUG => "cli-log-debug",
            _ => "cli-log-trace",
        };
        let args: Vec<_> = fields
            .values
            .iter()
            .map(|(k, v)| (k.as_str(), Value::Text(v)))
            .collect();
        let message = match fields.id.as_deref() {
            Some(id) => super::f(id, &args),
            None => fields.message.unwrap_or_else(|| super::t("cli-log-event")),
        };
        write!(writer, "{} {}", super::t(level), message)?;
        for (name, value) in &fields.values {
            write!(writer, " {name}={value}")?;
        }
        writeln!(writer)
    }
}
