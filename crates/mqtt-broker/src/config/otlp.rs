//! OTLP/HTTP exporter configuration type, defaults, and redacted Debug output.

use std::time::Duration;

use serde::Deserialize;

/// Native OTLP/HTTP protobuf exporter configuration.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpConfig {
    /// Base endpoint URL (`http://` or `https://`); signal paths `/v1/metrics`, `/v1/logs`,
    /// and `/v1/traces` are appended. Credentials must use `headers`, not URL userinfo.
    #[serde(default)]
    pub endpoint: String,
    /// OpenTelemetry resource `service.name` attribute.
    #[serde(default = "default_otlp_service_name")]
    pub service_name: String,
    /// Export broker metrics (`mqtt_*` and `$SYS` series).
    #[serde(default = "default_otlp_signal")]
    pub metrics: bool,
    /// Export structured broker tracing events as OTLP logs.
    #[serde(default = "default_otlp_signal")]
    pub logs: bool,
    /// Export broker tracing spans as OTLP traces.
    #[serde(default = "default_otlp_signal")]
    pub traces: bool,
    /// Delay between export batches.
    #[serde(default = "default_otlp_export_interval")]
    pub export_interval: Duration,
    /// Per-request export timeout.
    #[serde(default = "default_otlp_timeout")]
    pub timeout: Duration,
    /// Additional HTTP request headers (values are redacted from `Debug` and diagnostics).
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Optional custom CA certificate (PEM) path for `https://` endpoints.
    #[serde(default)]
    pub tls_ca: Option<String>,
}

fn default_otlp_service_name() -> String {
    "mqtt-rs".to_owned()
}

const fn default_otlp_signal() -> bool {
    true
}

const fn default_otlp_export_interval() -> Duration {
    Duration::from_secs(10)
}

const fn default_otlp_timeout() -> Duration {
    Duration::from_secs(10)
}

impl Default for OtlpConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            service_name: default_otlp_service_name(),
            metrics: true,
            logs: true,
            traces: true,
            export_interval: default_otlp_export_interval(),
            timeout: default_otlp_timeout(),
            headers: std::collections::BTreeMap::new(),
            tls_ca: None,
        }
    }
}

impl std::fmt::Debug for OtlpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpConfig")
            .field("endpoint", &redacted_endpoint(&self.endpoint))
            .field("service_name", &self.service_name)
            .field("metrics", &self.metrics)
            .field("logs", &self.logs)
            .field("traces", &self.traces)
            .field("export_interval", &self.export_interval)
            .field("timeout", &self.timeout)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .field("tls_ca", &self.tls_ca)
            .finish()
    }
}

fn redacted_endpoint(endpoint: &str) -> String {
    let Ok(mut url) = url::Url::parse(endpoint) else {
        return "<invalid>".to_owned();
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}
