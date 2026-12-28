//! Typed broker configuration validation errors.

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
