//! Session role and negotiated flow-control configuration.

use super::{DEFAULT_RECEIVE_MAXIMUM, DEFAULT_SEND_QUOTA};
use crate::time::Duration;
use mqtt_proto::{ProtocolVersion, ServerCapabilities};

/// Session role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionRole {
    /// Client-side session state machine.
    Client,
    /// Server-side session state machine.
    Server,
}

/// Session configuration.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Whether this endpoint acts as client or server.
    pub role: SessionRole,
    /// Wire version for exact publication sizing; defaults to MQTT 5.
    pub protocol_version: ProtocolVersion,
    /// Peer's complete outbound packet limit; defaults to the protocol maximum.
    pub max_packet_size: u32,
    /// Local Receive Maximum (inbound quota).
    pub receive_maximum: u16,
    /// Peer Receive Maximum (outbound quota; 0 = unlimited; negotiated by server/client).
    pub send_quota: u16,
    /// Keep Alive (0 = disabled).
    pub keep_alive: Duration,
    /// Peer Topic Alias Maximum for outbound PUBLISH (0 = disabled).
    pub topic_alias_max: u16,
    /// Local Topic Alias Maximum for inbound PUBLISH (0 = disabled).
    pub inbound_topic_alias_max: u16,
    /// Server feature availability for client publications and subscriptions.
    pub server_capabilities: ServerCapabilities,
    /// Maximum held outbound messages, including exchanges waiting for ACK.
    pub max_outbound_entries: usize,
    /// Maximum held outbound data bytes, including topic and properties.
    pub max_outbound_bytes: usize,
}

impl SessionConfig {
    /// Create default configuration for the given role.
    #[must_use]
    pub const fn new(role: SessionRole) -> Self {
        Self {
            role,
            protocol_version: ProtocolVersion::V5,
            max_packet_size: u32::MAX,
            receive_maximum: DEFAULT_RECEIVE_MAXIMUM,
            send_quota: DEFAULT_SEND_QUOTA,
            keep_alive: Duration::ZERO,
            topic_alias_max: 0,
            inbound_topic_alias_max: 0,
            server_capabilities: ServerCapabilities::unrestricted(),
            max_outbound_entries: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES,
            max_outbound_bytes: mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES,
        }
    }

    /// Set local Receive Maximum (inbound quota).
    #[must_use]
    pub fn receive_maximum(mut self, n: u16) -> Self {
        self.receive_maximum = n;
        self
    }

    /// Set peer Receive Maximum (outbound quota).
    #[must_use]
    pub fn send_quota(mut self, n: u16) -> Self {
        self.send_quota = n;
        self
    }

    /// Set Keep Alive (0 = disabled).
    #[must_use]
    pub fn keep_alive(mut self, d: Duration) -> Self {
        self.keep_alive = d;
        self
    }

    /// Set peer Topic Alias Maximum for outbound PUBLISH (0 = disabled).
    #[must_use]
    pub fn topic_alias_max(mut self, n: u16) -> Self {
        self.topic_alias_max = n;
        self
    }

    /// Set the peer's Maximum Packet Size for this connection.
    #[must_use]
    pub fn max_packet_size(mut self, max: u32) -> Self {
        self.max_packet_size = max;
        self
    }
}
