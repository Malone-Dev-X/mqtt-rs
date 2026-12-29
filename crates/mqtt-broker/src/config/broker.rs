//! Broker runtime limits, security fields, and defaults.

use std::net::SocketAddr;
use std::time::Duration;

use serde::Deserialize;

use super::otlp::OtlpConfig;
use super::types::{ListenerSecurityConfig, OverflowPolicy, StoreBackend};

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
#[serde(default, deny_unknown_fields)]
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
