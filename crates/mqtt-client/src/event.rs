//! Client events: Message, Connected, Disconnected, Published, and PublishRejected.

use mqtt_proto::Message;
use mqtt_proto::reason::ReasonCode;

/// Publish result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublishResult {
    /// Sent (QoS0 immediately; QoS1/2 entered the send window).
    Sent,
    /// Queued offline (disconnected; replay after reconnect).
    QueuedOffline,
}

/// A connection attempt that failed before [`ClientEvent::Connected`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectFailure {
    /// MQTT reason code when the broker rejected CONNECT.
    pub reason: Option<ReasonCode>,
    /// Human-readable detail for logs and CLI diagnostics.
    pub detail: String,
}

/// Client event (applications consume the `events` channel).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ClientEvent {
    /// Message received from the broker (QoS delivery).
    Message(Message),
    /// Connection established (initial or reconnect).
    Connected,
    /// A connection attempt failed terminally; the driver stopped retrying.
    ConnectFailed(ConnectFailure),
    /// Disconnected (automatic reconnect will be attempted).
    Disconnected {
        /// Optional server reason code.
        reason: Option<ReasonCode>,
    },
    /// Successful write for QoS 0, PUBACK for QoS 1, or PUBCOMP for QoS 2.
    Published {
        /// Packet identifier that completed; `None` for QoS 0.
        packet_id: Option<u16>,
        /// Completed publication.
        message: Message,
    },
    /// Broker rejected a QoS 1/2 publication with an MQTT 5 negative acknowledgment.
    PublishRejected {
        /// Rejected publication packet identifier.
        packet_id: u16,
        /// Broker rejection reason code.
        reason: ReasonCode,
        /// Optional broker reason string.
        reason_string: Option<String>,
    },
}
