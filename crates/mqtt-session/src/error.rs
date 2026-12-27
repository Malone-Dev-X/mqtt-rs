//! mqtt-session error types.

use mqtt_proto::{PacketId, QoS, error::ProtoError};

/// Session-layer errors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SessionError {
    /// Protocol validation failure.
    #[error(transparent)]
    Proto(#[from] ProtoError),
    /// ACK referenced a packet identifier that is not in flight.
    #[error("packet id {} not in flight", .0.get())]
    PacketIdNotInFlight(PacketId),
    /// Inbound exchange count exceeded the local Receive Maximum.
    #[error("receive maximum exceeded (quota {quota})")]
    ReceiveMaximumExceeded {
        /// Configured local Receive Maximum.
        quota: u16,
    },
    /// Outbound message budget is full.
    #[error("outbound message budget exceeded")]
    OutboundQueueFull,
    /// Publication exceeds the negotiated Maximum Packet Size.
    #[error("packet size {size} exceeds maximum size {max} bytes")]
    PacketTooLarge {
        /// Complete packet size.
        size: usize,
        /// Maximum packet size limit.
        max: u32,
    },
    /// Packet identifier is already in flight.
    #[error("packet id {} in use", .0.get())]
    PacketIdInUse(PacketId),
    /// Delivery QoS exceeds the subscription's granted QoS.
    #[error("delivery qos {delivered:?} exceeds subscription {subscribed:?}")]
    QosEscalation {
        /// QoS requested for delivery.
        delivered: QoS,
        /// QoS granted by the subscription.
        subscribed: QoS,
    },
    /// Protocol violation with a static description.
    #[error("protocol error: {0}")]
    ProtocolError(&'static str),
}
