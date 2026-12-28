//! Structured tracing field collection, truncation, and sensitive-field filtering.

use tracing::field::{Field, Visit};

pub(super) struct FieldCollector {
    pub(super) message: Option<String>,
    pub(super) attributes: Vec<(String, String)>,
    pub(super) has_error: bool,
}

impl FieldCollector {
    pub(super) fn new() -> Self {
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
        merge_attribute(
            &mut self.attributes,
            name.to_owned(),
            truncate(&value, 1024),
        );
    }
}

pub(super) fn merge_attribute(attributes: &mut Vec<(String, String)>, key: String, value: String) {
    if let Some((_, existing)) = attributes.iter_mut().find(|(existing, _)| existing == &key) {
        *existing = value;
    } else if attributes.len() < 32 {
        attributes.push((key, value));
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
