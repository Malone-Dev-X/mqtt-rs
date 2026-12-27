//! Typed client errors using thiserror.

use mqtt_proto::error::ProtoError;

/// Transport connection failures before the first CONNECT completes.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientConnectError {
    /// Transport-level failure while connecting.
    #[error("{0}")]
    Transport(#[from] mqtt_transport::TransportError),
    /// Opaque connection failure detail.
    #[error("{0}")]
    Opaque(String),
}

impl From<String> for ClientConnectError {
    fn from(message: String) -> Self {
        Self::Opaque(message)
    }
}

impl From<&str> for ClientConnectError {
    fn from(message: &str) -> Self {
        Self::Opaque(message.to_owned())
    }
}

/// Codec or session failures while framing or processing packets.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientCodecError {
    /// Framing or encoding/decoding error.
    #[error("{0}")]
    Codec(#[from] mqtt_codec::CodecError),
    /// Session state-machine error.
    #[error("{0}")]
    Session(#[from] mqtt_session::SessionError),
    /// Opaque codec or session detail.
    #[error("{0}")]
    Opaque(String),
}

/// Typed client operation failures.
///
/// The five `Reauthentication*` variants require updates to exhaustive matches
/// written against earlier pre-1.0 versions.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    /// MQTT 5 enhanced authentication was not configured.
    #[error("reauthentication requires MQTT 5 enhanced authentication")]
    ReauthenticationUnavailable,
    /// Another exchange is active on this connection.
    #[error("reauthentication is already in progress")]
    ReauthenticationInProgress,
    /// The complete exchange exceeded ten seconds.
    #[error("reauthentication timed out after 10 seconds")]
    ReauthenticationTimeout,
    /// The broker disconnected during reauthentication.
    #[error("broker rejected reauthentication: {reason:?}")]
    ReauthenticationRejected {
        /// Reason from the broker's DISCONNECT packet.
        reason: mqtt_proto::ReasonCode,
    },
    /// A callback failed or produced invalid authentication data.
    #[error("reauthentication failed")]
    ReauthenticationFailed,
    /// Transport connection failed.
    #[error("transport connect failed: {0}")]
    Connect(#[source] ClientConnectError),
    /// Broker rejected CONNECT with a reason code.
    #[error("broker rejected connection: {reason:?}")]
    Rejected {
        /// Broker rejection reason.
        reason: mqtt_proto::ReasonCode,
    },
    /// Command requires a feature disabled by broker capabilities.
    #[error("feature unavailable according to server capabilities: {reason:?}")]
    UnsupportedByServer {
        /// Capability reason code.
        reason: mqtt_proto::ReasonCode,
    },
    /// Broker rejected SUBSCRIBE.
    #[error("broker rejected subscription: {reason:?}")]
    SubscriptionRejected {
        /// Broker rejection reason.
        reason: mqtt_proto::ReasonCode,
    },
    /// Waiting for SUBACK timed out.
    #[error("timed out waiting for SUBACK")]
    SubscriptionTimeout,
    /// Broker rejected UNSUBSCRIBE.
    #[error("broker rejected unsubscription: {reason:?}")]
    UnsubscriptionRejected {
        /// Broker rejection reason.
        reason: mqtt_proto::ReasonCode,
    },
    /// Waiting for UNSUBACK timed out.
    #[error("timed out waiting for UNSUBACK")]
    UnsubscriptionTimeout,
    /// Client is not connected.
    #[error("not connected")]
    NotConnected,
    /// Offline queue reached its entry limit.
    #[error("offline queue full ({max})")]
    OfflineQueueFull {
        /// Maximum offline queue entries.
        max: usize,
    },
    /// Outbound held-message limit reached.
    #[error("outbound queue full ({max})")]
    OutboundQueueFull {
        /// Maximum held outbound entries.
        max: usize,
    },
    /// Publication exceeds the peer Maximum Packet Size.
    #[error("packet size {size} exceeds peer maximum {max} bytes")]
    PacketTooLarge {
        /// Complete packet size.
        size: usize,
        /// Peer maximum packet size.
        max: u32,
    },
    /// Underlying I/O error.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// Protocol validation error.
    #[error("protocol: {0}")]
    Proto(#[from] ProtoError),
    /// Nested codec or session error.
    #[error("codec: {0}")]
    Codec(#[source] ClientCodecError),
    /// Client is shutting down.
    #[error("shutting down")]
    ShuttingDown,
    /// Peer violated the MQTT protocol.
    #[error("peer violated the MQTT protocol")]
    ProtocolViolation,
}

impl From<mqtt_codec::CodecError> for ClientError {
    fn from(error: mqtt_codec::CodecError) -> Self {
        match error {
            mqtt_codec::CodecError::PacketTooLarge { size, max } => {
                Self::PacketTooLarge { size, max }
            }
            mqtt_codec::CodecError::Io(error) => Self::Io(error),
            mqtt_codec::CodecError::Proto(error) => Self::Proto(error),
            error => Self::Codec(ClientCodecError::Codec(error)),
        }
    }
}

impl From<mqtt_session::SessionError> for ClientError {
    fn from(error: mqtt_session::SessionError) -> Self {
        match error {
            mqtt_session::SessionError::PacketTooLarge { size, max } => {
                Self::PacketTooLarge { size, max }
            }
            mqtt_session::SessionError::Proto(error) => Self::Proto(error),
            error => Self::Codec(ClientCodecError::Session(error)),
        }
    }
}

impl From<mqtt_transport::TransportError> for ClientError {
    fn from(error: mqtt_transport::TransportError) -> Self {
        Self::Connect(ClientConnectError::Transport(error))
    }
}

#[cfg(test)]
mod tests;
