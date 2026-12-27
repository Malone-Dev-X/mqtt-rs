//! Broker runtime configuration and resource limits.
//!
//! Limits and overflow policies for connections, subscriptions, outbound queues, and offline buffers.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

/// Slow-consumer overflow policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OverflowPolicy {
    /// Drop the new message.
    DropNew,
    /// Drop the oldest message.
    DropOld,
    /// Disconnect (default).
    Disconnect,
}

/// Broker configuration.
///
/// # Examples
///
/// ```
/// use mqtt_broker::BrokerConfig;
///
/// let config = BrokerConfig::default();
/// assert!(config.validate().is_ok());
/// assert_eq!(config.listeners.len(), 1);
/// ```
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct BrokerConfig {
    /// Listener addresses (mqtt:// mqtts:// ws:// wss://).
    pub listeners: Vec<String>,
    /// Maximum concurrent clients.
    pub max_clients: usize,
    /// Global transport handshake concurrency, shared by all listeners.
    pub max_pending_connections: usize,
    /// Per-connection outbound queue limit (bounded).
    pub outbound_queue: usize,
    /// Held QoS exchanges per Session, independent of the delivery channel and send window.
    pub max_outbound_entries: usize,
    /// Data bytes held by each delivery queue and, separately, each Session.
    pub outbound_queue_max_bytes: usize,
    /// Per-session offline queue entry limit.
    pub offline_queue_max_entries: usize,
    /// Per-session offline queue byte limit.
    pub offline_queue_max_bytes: usize,
    /// Global Will notification outbox entry budget (redb only).
    pub will_outbox_max_entries: usize,
    /// Global encoded Will notification outbox byte budget (redb only).
    pub will_outbox_max_bytes: usize,
    /// Global retained-topic budget across the running broker. Zero disables this dimension.
    pub retained_max_entries: usize,
    /// Global retained data-byte budget (UTF-8 topic, payload and dynamic properties). Zero disables it.
    pub retained_max_bytes: usize,
    /// Slow-consumer overflow policy.
    pub overflow_policy: OverflowPolicy,
    /// TCP accept→CONNECT timeout (slowloris protection).
    pub connect_timeout: Duration,
    /// Maximum complete inbound MQTT packet size in bytes (default 1 MiB).
    pub max_packet_size: u32,
    /// Local Receive Maximum.
    pub receive_maximum: u16,
    /// Local Topic Alias Maximum (bidirectional aliases; 0 = unsupported/not advertised, conservative default;
    /// >0 advertises `TopicAliasMaximum` in CONNACK and limits inbound alias resolution, ADR-0017).
    pub topic_alias_max: u16,
    /// Per-session subscription limit.
    pub max_subscriptions: usize,
    /// Optional TLS certificate path.
    pub tls_cert: Option<String>,
    /// Optional TLS private key path.
    pub tls_key: Option<String>,
    /// Optional mTLS client CA path (mqtts/wss listeners require client certificates during handshake).
    pub tls_client_ca: Option<String>,
    /// Authentication switch (None = allow-all, dev only).
    pub require_auth: bool,
    /// Credentials file: `--auth-file` path; loading also enables `require_auth` in the CLI.
    pub auth_file: Option<String>,
    /// Principal-specific publish/subscribe grants file (`--acl-file`).
    pub acl_file: Option<String>,
    /// Per-listener authentication/TLS overrides keyed by listener URI.
    ///
    /// An entry matches a listener only when its key equals the entry in [`Self::listeners`].
    /// Omitted entries inherit the global authentication and TLS configuration.
    pub listener_security: std::collections::BTreeMap<String, ListenerSecurityConfig>,
    /// Background Session Expiry sweep interval (ADR-0011).
    pub expiry_sweep_interval: Duration,
    /// Broker runtime worker threads (worker concurrency; 0 = tokio default = available system cores).
    ///
    /// Explicit configuration supports reproducible benchmarks: total process threads ≈ this value + 4
    /// (signal driver, timer, blocking pool overhead); record this value in benchmark reports.
    pub worker_threads: usize,
    /// Storage backend (default memory, optional crash-persistent redb, ADR-0012).
    pub store_backend: StoreBackend,
    /// Per-connection ingress PUBLISH rate limit (messages/second). `None`/`0` disables it.
    pub publish_rate_limit_per_conn: Option<u32>,
    /// Global ingress PUBLISH rate limit (messages/second). `None`/`0` disables it.
    pub publish_rate_limit_global: Option<u32>,
    /// Optional HTTP operations listener (`/metrics`, `/healthz`, `/readyz`); `None` disables it.
    pub ops_listen: Option<SocketAddr>,
    /// Optional bearer-token file protecting all operations endpoints (including the management API).
    pub ops_auth_token_file: Option<String>,
    /// Optional operations HTTPS server certificate path; must be paired with `ops_tls_key`.
    pub ops_tls_cert: Option<String>,
    /// Optional operations HTTPS private key path; must be paired with `ops_tls_cert`.
    pub ops_tls_key: Option<String>,
    /// Optional native OTLP/HTTP protobuf exporter configuration; `None` disables export.
    pub otlp: Option<OtlpConfig>,
    /// Explicit opt-out from the library-level production-safety guard on listeners (default `false`).
    ///
    /// When `false`, [`crate::actor::accept_loop`] and [`crate::actor::accept_loop_tls`] reject a
    /// configuration that is not [`BrokerConfig::is_production_safe`] (unauthenticated and/or public
    /// plaintext). Set to `true` only for local development and tests; the CLI sets it for its
    /// development path after its own `--production` gate and warning.
    pub allow_insecure_listener: bool,
}

/// Optional per-listener authentication and TLS override.
///
/// Values are paths/config switches scoped to one listener URI. Fields left as
/// `None` inherit the corresponding global broker field.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ListenerSecurityConfig {
    /// Require authentication for connections accepted by this listener.
    pub require_auth: Option<bool>,
    /// Credentials file for this listener; loading enables authentication for it.
    pub auth_file: Option<String>,
    /// Server certificate path for this listener.
    pub tls_cert: Option<String>,
    /// Server private key path for this listener.
    pub tls_key: Option<String>,
    /// Client CA path enabling mTLS for this listener.
    pub tls_client_ca: Option<String>,
}

/// Storage backend selection (default memory, optional crash-persistent redb).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoreBackend {
    /// Default memory backend (no crash persistence).
    #[default]
    Memory,
    /// redb file (inflight replay after crashes, ADR-0012; requires `redb-store`).
    Redb(PathBuf),
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            listeners: vec!["mqtt://127.0.0.1:1883".into()],
            max_clients: 50_000,
            max_pending_connections: 128,
            outbound_queue: 1024,
            max_outbound_entries: mqtt_proto::reason::DEFAULT_OUTBOUND_QUEUE_MAX_ENTRIES,
            outbound_queue_max_bytes: mqtt_proto::reason::DEFAULT_OUTBOUND_QUEUE_MAX_BYTES,
            offline_queue_max_entries: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES,
            offline_queue_max_bytes: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES,
            will_outbox_max_entries: mqtt_proto::reason::DEFAULT_WILL_OUTBOX_MAX_ENTRIES,
            will_outbox_max_bytes: mqtt_proto::reason::DEFAULT_WILL_OUTBOX_MAX_BYTES,
            retained_max_entries: mqtt_proto::DEFAULT_RETAINED_MAX_ENTRIES,
            retained_max_bytes: mqtt_proto::DEFAULT_RETAINED_MAX_BYTES,
            overflow_policy: OverflowPolicy::Disconnect,
            connect_timeout: Duration::from_secs(10),
            max_packet_size: mqtt_proto::DEFAULT_MAX_PACKET_SIZE,
            receive_maximum: mqtt_proto::DEFAULT_RECEIVE_MAXIMUM,
            topic_alias_max: 0,
            max_subscriptions: 1024,
            tls_cert: None,
            tls_key: None,
            tls_client_ca: None,
            require_auth: false,
            auth_file: None,
            acl_file: None,
            listener_security: std::collections::BTreeMap::new(),
            expiry_sweep_interval: Duration::from_secs(30),
            worker_threads: 0,
            store_backend: StoreBackend::Memory,
            publish_rate_limit_per_conn: None,
            publish_rate_limit_global: None,
            ops_listen: None,
            ops_auth_token_file: None,
            ops_tls_cert: None,
            ops_tls_key: None,
            otlp: None,
            allow_insecure_listener: false,
        }
    }
}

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

impl OtlpConfig {
    /// Validate endpoint, signals, timing, headers, and CA path.
    ///
    /// # Errors
    /// Return a typed configuration error naming the invalid OTLP field.
    pub fn validate(&self) -> Result<(), BrokerConfigError> {
        let parsed =
            url::Url::parse(&self.endpoint).map_err(|_| BrokerConfigError::OtlpEndpoint)?;
        if !matches!(parsed.scheme(), "http" | "https")
            || parsed.host_str().is_none()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(BrokerConfigError::OtlpEndpoint);
        }
        if self.service_name.trim().is_empty() {
            return Err(BrokerConfigError::OtlpServiceName);
        }
        if !self.metrics && !self.logs && !self.traces {
            return Err(BrokerConfigError::OtlpNoSignals);
        }
        if self.export_interval.is_zero() {
            return Err(BrokerConfigError::OtlpExportInterval);
        }
        if self.timeout.is_zero() {
            return Err(BrokerConfigError::OtlpTimeout);
        }
        for (name, value) in &self.headers {
            let lower = name.to_ascii_lowercase();
            if name.is_empty()
                || !name.bytes().all(is_http_token_char)
                || matches!(
                    lower.as_str(),
                    "host" | "content-length" | "content-type" | "connection" | "transfer-encoding"
                )
                || value
                    .bytes()
                    .any(|byte| byte != b'\t' && !(0x20..=0x7e).contains(&byte))
            {
                return Err(BrokerConfigError::OtlpHeader);
            }
        }
        if let Some(path) = &self.tls_ca {
            if path.trim().is_empty() {
                return Err(BrokerConfigError::OtlpTlsCa);
            }
            let bytes = std::fs::read(path).map_err(|_| BrokerConfigError::OtlpTlsCa)?;
            validate_ca_pem(&bytes)?;
        }
        Ok(())
    }
}

fn validate_ca_pem(bytes: &[u8]) -> Result<(), BrokerConfigError> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;

    if bytes.is_empty() {
        return Err(BrokerConfigError::OtlpTlsCa);
    }
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0usize;
    for cert in CertificateDer::pem_slice_iter(bytes) {
        let cert = cert.map_err(|_| BrokerConfigError::OtlpTlsCa)?;
        roots.add(cert).map_err(|_| BrokerConfigError::OtlpTlsCa)?;
        count += 1;
    }
    if count == 0 {
        return Err(BrokerConfigError::OtlpTlsCa);
    }
    Ok(())
}

fn is_http_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

/// A rejected broker configuration entry.
///
/// Carries the field name so diagnostics can localize it without matching
/// English error text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BrokerConfigError {
    /// `max_clients` must be positive.
    #[error("max_clients must be > 0")]
    MaxClients,
    /// `max_pending_connections` must be positive.
    #[error("max_pending_connections must be > 0")]
    MaxPendingConnections,
    /// `outbound_queue` must be positive.
    #[error("outbound_queue must be > 0")]
    OutboundQueue,
    /// `max_outbound_entries` must be positive.
    #[error("max_outbound_entries must be > 0")]
    MaxOutboundEntries,
    /// `outbound_queue_max_bytes` must be in `1..=u32::MAX`.
    #[error("outbound_queue_max_bytes must be in 1..=u32::MAX")]
    OutboundQueueMaxBytes,
    /// `max_packet_size` must be positive.
    #[error("max_packet_size must be > 0")]
    MaxPacketSize,
    /// `receive_maximum` must be nonzero.
    #[error("receive_maximum must be > 0")]
    ReceiveMaximum,
    /// `max_subscriptions` must be positive.
    #[error("max_subscriptions must be > 0")]
    MaxSubscriptions,
    /// `expiry_sweep_interval` must be positive.
    #[error("expiry_sweep_interval must be > 0")]
    ExpirySweepInterval,
    /// `tls_cert` and `tls_key` must be provided together.
    #[error("tls_cert and tls_key must be provided together")]
    TlsMaterialPair,
    /// Listener override key does not name a configured listener.
    #[error("listener_security key does not match a configured listener: {0}")]
    UnknownListenerOverride(String),
    /// Listener requires authentication but has no credentials or ACL source.
    #[error("listener requires authentication but has no auth source")]
    ListenerAuthSource,
    /// `ops_tls_cert` and `ops_tls_key` must be provided together.
    #[error("ops_tls_cert and ops_tls_key must be provided together")]
    OpsTlsMaterialPair,
    /// `ops_auth_token_file` must not be an empty path.
    #[error("ops_auth_token_file must not be empty")]
    OpsAuthTokenFile,
    /// `otlp.endpoint` must be a valid HTTP(S) URL without userinfo, query, or fragment.
    #[error("otlp.endpoint must be a valid HTTP(S) URL")]
    OtlpEndpoint,
    /// `otlp.service_name` must not be empty.
    #[error("otlp.service_name must not be empty")]
    OtlpServiceName,
    /// At least one of `otlp.metrics`, `otlp.logs`, or `otlp.traces` must be enabled.
    #[error("at least one OTLP signal must be enabled")]
    OtlpNoSignals,
    /// `otlp.export_interval` must be positive.
    #[error("otlp.export_interval must be > 0")]
    OtlpExportInterval,
    /// `otlp.timeout` must be positive.
    #[error("otlp.timeout must be > 0")]
    OtlpTimeout,
    /// `otlp.headers` contains an invalid HTTP header name or value.
    #[error("otlp.headers contains an invalid header")]
    OtlpHeader,
    /// `otlp.tls_ca` is missing, unreadable, or not a usable CA file.
    #[error("otlp.tls_ca is unreadable or invalid")]
    OtlpTlsCa,
}

impl BrokerConfigError {
    /// Configuration field name for localized diagnostics.
    #[must_use]
    pub fn field(&self) -> &'static str {
        match self {
            Self::MaxClients => "max_clients",
            Self::MaxPendingConnections => "max_pending_connections",
            Self::OutboundQueue => "outbound_queue",
            Self::MaxOutboundEntries => "max_outbound_entries",
            Self::OutboundQueueMaxBytes => "outbound_queue_max_bytes",
            Self::MaxPacketSize => "max_packet_size",
            Self::ReceiveMaximum => "receive_maximum",
            Self::MaxSubscriptions => "max_subscriptions",
            Self::ExpirySweepInterval => "expiry_sweep_interval",
            Self::TlsMaterialPair => "tls_cert / tls_key",
            Self::UnknownListenerOverride(_) => "listener_security",
            Self::ListenerAuthSource => "listener_security.require_auth",
            Self::OpsTlsMaterialPair => "ops_tls_cert / ops_tls_key",
            Self::OpsAuthTokenFile => "ops_auth_token_file",
            Self::OtlpEndpoint => "otlp.endpoint",
            Self::OtlpServiceName => "otlp.service_name",
            Self::OtlpNoSignals => "otlp",
            Self::OtlpExportInterval => "otlp.export_interval",
            Self::OtlpTimeout => "otlp.timeout",
            Self::OtlpHeader => "otlp.headers",
            Self::OtlpTlsCa => "otlp.tls_ca",
        }
    }
}

impl BrokerConfig {
    /// Validate configuration consistency (reject invalid combinations).
    ///
    /// # Errors
    /// Return the first invalid entry, with both a display message and its
    /// [`BrokerConfigError::field`] name.
    pub fn validate(&self) -> Result<(), BrokerConfigError> {
        self.validate_with_injected_listeners(&std::collections::HashSet::new())
    }

    pub(crate) fn validate_with_injected_listeners(
        &self,
        injected: &std::collections::HashSet<String>,
    ) -> Result<(), BrokerConfigError> {
        if self.max_clients == 0 {
            return Err(BrokerConfigError::MaxClients);
        }
        if self.max_pending_connections == 0 {
            return Err(BrokerConfigError::MaxPendingConnections);
        }
        if self.outbound_queue == 0 {
            return Err(BrokerConfigError::OutboundQueue);
        }
        if self.max_outbound_entries == 0 {
            return Err(BrokerConfigError::MaxOutboundEntries);
        }
        if self.outbound_queue_max_bytes == 0 || self.outbound_queue_max_bytes > u32::MAX as usize {
            return Err(BrokerConfigError::OutboundQueueMaxBytes);
        }
        if self.max_packet_size == 0 {
            return Err(BrokerConfigError::MaxPacketSize);
        }
        if self.receive_maximum == 0 {
            return Err(BrokerConfigError::ReceiveMaximum);
        }
        if self.max_subscriptions == 0 {
            return Err(BrokerConfigError::MaxSubscriptions);
        }
        if self.expiry_sweep_interval.is_zero() {
            return Err(BrokerConfigError::ExpirySweepInterval);
        }
        if (self.tls_cert.is_some()) != (self.tls_key.is_some()) {
            return Err(BrokerConfigError::TlsMaterialPair);
        }
        for (listener, security) in &self.listener_security {
            if !self.listeners.contains(listener) {
                return Err(BrokerConfigError::UnknownListenerOverride(listener.clone()));
            }
            if (security.tls_cert.is_some()) != (security.tls_key.is_some()) {
                return Err(BrokerConfigError::TlsMaterialPair);
            }
            if security.require_auth == Some(true)
                && !injected.contains(listener)
                && !security
                    .auth_file
                    .as_deref()
                    .is_some_and(|path| !path.trim().is_empty())
                && !self
                    .auth_file
                    .as_deref()
                    .is_some_and(|path| !path.trim().is_empty())
            {
                return Err(BrokerConfigError::ListenerAuthSource);
            }
        }
        let ops_cert = self
            .ops_tls_cert
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        let ops_key = self
            .ops_tls_key
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        if ops_cert.is_some() != ops_key.is_some() {
            return Err(BrokerConfigError::OpsTlsMaterialPair);
        }
        if self
            .ops_auth_token_file
            .as_deref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err(BrokerConfigError::OpsAuthTokenFile);
        }
        if let Some(otlp) = &self.otlp {
            otlp.validate()?;
        }
        Ok(())
    }
}

mod safety;
#[cfg(test)]
mod tests;
