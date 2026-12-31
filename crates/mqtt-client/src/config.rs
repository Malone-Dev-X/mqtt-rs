//! Client connection, session, reconnect, and buffering configuration.

use std::time::Duration;

use crate::auth::EnhancedAuth;
use mqtt_proto::ProtocolVersion;
use mqtt_proto::packet::LastWill;
use mqtt_transport::TransportConfig;

/// Client connection, reconnect, capability, and buffering configuration.
///
/// # Examples
///
/// ```
/// use mqtt_client::ClientConfig;
///
/// let config = ClientConfig::new("mqtt://127.0.0.1:1883", "demo")
///     .keep_alive(30)
///     .clean_start(true);
/// assert_eq!(config.client_id, "demo");
/// assert_eq!(config.keep_alive, 30);
/// ```
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Broker URI (mqtt://, mqtts://, ws://, wss://)
    pub uri: String,
    /// Client identifier.
    pub client_id: String,
    /// Protocol version (default V3.1.1; V5 negotiates MQTT 5.0 with properties/reason codes).
    pub protocol_version: ProtocolVersion,
    /// Heartbeat interval in seconds (0=disabled).
    pub keep_alive: u16,
    /// Clean start / cleanSession
    pub clean_start: bool,
    /// Username and password.
    pub username: Option<String>,
    /// Optional password; set together with `username`.
    pub password: Option<String>,
    /// MQTT 5 authentication factory for initial connections and reauthentication.
    pub enhanced_auth: Option<EnhancedAuth>,
    /// Optional client Will, sent in CONNECT.
    pub will: Option<LastWill>,
    /// Initial reconnect backoff.
    pub reconnect_initial: Duration,
    /// Maximum reconnect backoff.
    pub reconnect_max: Duration,
    /// Offline queue entry limit.
    pub offline_queue_max_entries: usize,
    /// Offline queue byte limit (offline_queue_max_bytes, default 64 MiB).
    pub offline_queue_max_bytes: u64,
    /// Held online QoS publications, including exchanges waiting for acknowledgment.
    pub outbound_queue_max_entries: usize,
    /// Data-byte limit for held publications and, independently, staged commands (topics and properties included).
    pub outbound_queue_max_bytes: usize,
    /// Local Receive Maximum (advertised in v5 CONNECT; ignored in v3).
    pub receive_maximum: u16,
    /// Local maximum accepted packet size in bytes (also advertised in v5 CONNECT).
    pub max_packet_size: u32,
    /// Session Expiry Interval in seconds (v5; None = not advertised; default 0 discards on disconnect).
    pub session_expiry_interval: Option<u32>,
    /// Local Topic Alias Maximum (v5; None = not advertised; >0 accepts broker aliases).
    pub topic_alias_max: Option<u16>,
    /// Optional local persistence file for offline publications, session exchanges, and subscriptions.
    ///
    /// `None` keeps state only in memory. A configured path survives client restarts and is bound
    /// to the client identity and broker URI. Opening the store holds an OS advisory lock on a
    /// sibling `.lock` file so another process using the same path fails with `WouldBlock`.
    pub persistence_path: Option<std::path::PathBuf>,
    /// Transport configuration (TLS CA / client certificate+key; Default = no TLS).
    pub transport_config: TransportConfig,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            uri: "mqtt://127.0.0.1:1883".into(),
            client_id: String::new(),
            protocol_version: ProtocolVersion::V311,
            keep_alive: mqtt_proto::DEFAULT_KEEP_ALIVE,
            clean_start: true,
            username: None,
            password: None,
            enhanced_auth: None,
            will: None,
            reconnect_initial: Duration::from_millis(500),
            reconnect_max: Duration::from_secs(30),
            offline_queue_max_entries: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES,
            offline_queue_max_bytes: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES as u64,
            outbound_queue_max_entries: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES,
            outbound_queue_max_bytes: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES,
            receive_maximum: mqtt_proto::DEFAULT_RECEIVE_MAXIMUM,
            max_packet_size: mqtt_proto::DEFAULT_MAX_PACKET_SIZE,
            session_expiry_interval: None,
            topic_alias_max: None,
            persistence_path: None,
            transport_config: TransportConfig::default(),
        }
    }
}

impl ClientConfig {
    /// Create a configuration for the given broker URI and client identifier, keeping defaults elsewhere.
    pub fn new(uri: impl Into<String>, client_id: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            client_id: client_id.into(),
            ..Default::default()
        }
    }

    /// Set the keep-alive interval in seconds; 0 disables it.
    pub fn keep_alive(mut self, secs: u16) -> Self {
        self.keep_alive = secs;
        self
    }

    /// Protocol version (default V3.1.1); `ProtocolVersion::V5` negotiates MQTT 5.0.
    pub fn protocol_version(mut self, v: ProtocolVersion) -> Self {
        self.protocol_version = v;
        self
    }

    /// Set clean start / cleanSession.
    pub fn clean_start(mut self, clean: bool) -> Self {
        self.clean_start = clean;
        self
    }

    /// v5 Session Expiry Interval (seconds); None = not advertised (broker defaults to 0).
    pub fn session_expiry_interval(mut self, secs: Option<u32>) -> Self {
        self.session_expiry_interval = secs;
        self
    }

    /// v5 Topic Alias Maximum; None = not advertised; Some(0) = disabled; Some(n>0) = accept broker aliases.
    pub fn topic_alias_max(mut self, max: Option<u16>) -> Self {
        self.topic_alias_max = max;
        self
    }

    /// Local v5 Receive Maximum (advertised in CONNECT; ignored in v3).
    pub fn receive_maximum(mut self, n: u16) -> Self {
        self.receive_maximum = n;
        self
    }

    /// Local maximum accepted packet size in bytes (also advertised in v5 CONNECT).
    pub fn max_packet_size(mut self, n: u32) -> Self {
        self.max_packet_size = n;
        self
    }

    /// Set username and password credentials.
    pub fn credentials(mut self, user: impl Into<String>, pass: impl Into<String>) -> Self {
        self.username = Some(user.into());
        self.password = Some(pass.into());
        self
    }

    /// Configure enhanced authentication and reauthentication; requires `ProtocolVersion::V5`.
    pub fn enhanced_auth(mut self, auth: EnhancedAuth) -> Self {
        self.enhanced_auth = Some(auth);
        self
    }

    /// Set the optional Will (equivalent to Paho-style `set_will`).
    #[must_use]
    pub fn set_will(mut self, will: LastWill) -> Self {
        self.will = Some(will);
        self
    }

    /// Set initial reconnect backoff.
    pub fn reconnect_initial(mut self, d: Duration) -> Self {
        self.reconnect_initial = d;
        self
    }

    /// Set maximum reconnect backoff.
    pub fn reconnect_max(mut self, d: Duration) -> Self {
        self.reconnect_max = d;
        self
    }

    /// Set the username.
    pub fn username(mut self, u: impl Into<String>) -> Self {
        self.username = Some(u.into());
        self
    }

    /// Set the password.
    pub fn password(mut self, p: impl Into<String>) -> Self {
        self.password = Some(p.into());
        self
    }

    /// Set the maximum number of queued offline publications.
    pub fn offline_queue_max(mut self, max: usize) -> Self {
        self.offline_queue_max_entries = max;
        self
    }

    /// Set the maximum bytes for queued offline publications.
    pub fn offline_queue_max_bytes(mut self, max: u64) -> Self {
        self.offline_queue_max_bytes = max;
        self
    }

    /// Configure a local persistence file for restart recovery of session and queued state.
    pub fn persistence_path(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.persistence_path = Some(path.into());
        self
    }
}
