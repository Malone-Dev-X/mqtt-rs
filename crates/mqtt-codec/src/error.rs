//! Codec errors (typed errors for malformed frames, no panic).

use mqtt_proto::PacketKind;
use mqtt_proto::error::{MalformedErrorDetail, ProtoError};
use mqtt_proto::properties::PropertyId;
use mqtt_proto::reason::ReasonCode;

/// Codec errors mapped to v5 Reason Codes for upper-layer connection closure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    /// Invalid Remaining Length (>4 bytes or 268,435,455).
    #[error("malformed remaining length")]
    MalformedRemainingLength,
    /// Maximum Packet Size exceeded.
    #[error("packet size {size} exceeds maximum size {max} bytes")]
    PacketTooLarge {
        /// Complete packet size that exceeded the limit.
        size: usize,
        /// Configured maximum allowed packet size.
        max: u32,
    },
    /// Fixed-header flags do not match the packet type.
    #[error("invalid fixed header flags 0b{flags:04b} for {kind:?}")]
    InvalidFlags {
        /// Lower four fixed-header flag bits.
        flags: u8,
        /// Packet type the flags were checked against.
        kind: PacketKind,
    },
    /// Payload or field exceeds the Remaining Length (truncated).
    #[error("truncated packet body")]
    Truncated,
    /// Underlying protocol error (reuses proto validation errors).
    #[error(transparent)]
    Proto(#[from] ProtoError),
    /// I/O passthrough required by tokio-util Codec (trait placeholder; codecs perform no I/O).
    #[error("io error")]
    Io(#[from] std::io::Error),
}

impl CodecError {
    /// Map to a v5 DISCONNECT/CONNACK Reason Code.
    ///
    /// Structural decoding failures are Malformed Packet; semantic property, option, packet-ID
    /// and reason-code violations are Protocol Error. Invalid Topic Alias values use the specific
    /// Topic Alias invalid code, and oversized frames retain Packet too large.
    #[must_use]
    pub const fn v5_reason(&self) -> ReasonCode {
        match self {
            Self::MalformedRemainingLength | Self::InvalidFlags { .. } | Self::Truncated => {
                ReasonCode::MalformedPacket
            }
            Self::PacketTooLarge { .. } => ReasonCode::PacketTooLarge,
            Self::Io(_) => ReasonCode::UnspecifiedError,
            Self::Proto(error) => match error {
                ProtoError::ZeroPacketId
                | ProtoError::ReasonNotAllowed { .. }
                | ProtoError::PropertyNotAllowed(_)
                | ProtoError::DuplicateProperty(_)
                | ProtoError::ProtocolError(_) => ReasonCode::ProtocolError,
                ProtoError::MalformedProperty(PropertyId::TopicAlias) => {
                    ReasonCode::TopicAliasInvalid
                }
                ProtoError::MalformedProperty(_) => ReasonCode::ProtocolError,
                ProtoError::Malformed(
                    MalformedErrorDetail::InvalidSubscriptionOptions
                    | MalformedErrorDetail::PayloadFormatIndicatorOutOfRange,
                ) => ReasonCode::ProtocolError,
                ProtoError::UnsupportedProtocol { .. } | ProtoError::LegacyMqtt31Rejected => {
                    ReasonCode::UnsupportedProtocolVersion
                }
                ProtoError::ClientIdNotValid => ReasonCode::ClientIdNotValid,
                ProtoError::WildcardInTopicName(_)
                | ProtoError::InvalidTopicLayer(_)
                | ProtoError::InvalidHashPosition(_)
                | ProtoError::InvalidUtf8
                | ProtoError::StringTooLong
                | ProtoError::MalformedVarint
                | ProtoError::Malformed(_) => ReasonCode::MalformedPacket,
                _ => ReasonCode::MalformedPacket,
            },
        }
    }
}
