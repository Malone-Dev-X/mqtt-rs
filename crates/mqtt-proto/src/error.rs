//! Protocol type and validation errors.
//!
//! Typed malformed-packet errors mapped to v5 Reason Codes (see `ReasonCode`).

use alloc::string::String;
use thiserror::Error;

/// Protocol errors that occur after a packet has been parsed.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtocolErrorDetail {
    /// Topic exceeds the maximum number of levels.
    #[error("topic layer limit exceeded")]
    TopicLayerLimitExceeded,
    /// Topic filter exceeds the maximum number of levels.
    #[error("topic filter layer limit exceeded")]
    TopicFilterLayerLimitExceeded,
    /// PUBLISH used the reserved QoS value 3.
    #[error("PUBLISH QoS=3 is forbidden")]
    PublishQosReserved,
    /// Strict QoS parsing received a value other than 0, 1, or 2.
    #[error("invalid QoS value (must be 0, 1, or 2)")]
    InvalidQosValue,
    /// No packet identifier is available for a subscription control packet.
    #[error("no available subscription packet id")]
    NoSubscriptionPacketId,
}

/// Malformed-packet details mapped to MQTT 5 `MalformedPacket`.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MalformedErrorDetail {
    /// Reserved two-bit QoS value 3 was decoded.
    #[error("unreachable qos bits")]
    UnreachableQosBits,
    /// PUBLISH used the reserved QoS value 3.
    #[error("PUBLISH QoS=3 is forbidden")]
    PublishQosReserved,
    /// Fixed-header packet type is not defined.
    #[error("unknown packet type")]
    UnknownPacketType,
    /// MQTT 5 property identifier is not recognized.
    #[error("unknown property id")]
    UnknownPropertyId,
    /// Payload Format Indicator is greater than 1.
    #[error("payload format indicator value is greater than 1")]
    PayloadFormatIndicatorOutOfRange,
    /// CONNECT reserved fixed-header flag is set.
    #[error("CONNECT reserved flag is set")]
    ConnectReservedFlag,
    /// MQTT 3 sets the Password Flag without the User Name Flag.
    #[error("CONNECT sets Password Flag without User Name Flag")]
    ConnectPasswordWithoutUsername,
    /// Will QoS or Will Retain is set without the Will flag.
    #[error("CONNECT Will QoS/Retain set without the Will flag")]
    ConnectWillFlagsWithoutWill,
    /// CONNACK reserved acknowledge flags are set.
    #[error("CONNACK reserved flags are set")]
    ConnackReservedFlags,
    /// CONNACK reason code is invalid for the connection.
    #[error("invalid CONNACK reason code")]
    ConnackReasonCode,
    /// SUBSCRIBE options contain reserved bits.
    #[error("SUBSCRIBE reserved option bits are set")]
    SubscribeReservedBits,
    /// SUBACK or UNSUBACK reason code is unknown.
    #[error("unknown SUBACK/UNSUBACK reason code")]
    UnknownSubackReasonCode,
    /// SUBACK or UNSUBACK reason code is out of range for MQTT 3.1.1.
    #[error("SUBACK/UNSUBACK reason code is out of range for MQTT 3.1.1")]
    SubackReasonCodeOutOfRange,
    /// SUBACK entry count does not match the SUBSCRIBE request.
    #[error("SUBACK entry count does not match SUBSCRIBE")]
    SubackEntryCountMismatch,
    /// UNSUBACK entry count does not match the UNSUBSCRIBE request.
    #[error("UNSUBACK entry count does not match UNSUBSCRIBE")]
    UnsubackEntryCountMismatch,
    /// AUTH packet appeared in an MQTT version below 5.0.
    #[error("AUTH packet is MQTT 5.0 only")]
    AuthV5Only,
    /// QoS > 0 PUBLISH is missing a packet identifier.
    #[error("PUBLISH QoS>0 requires a packet id")]
    PublishPacketIdRequired,
    /// PUBLISH sets DUP with QoS 0.
    #[error("PUBLISH QoS 0 forbids the DUP flag")]
    PublishDupWithQos0,
    /// CONNACK sets Session Present with a non-success reason.
    #[error("CONNACK Session Present requires a success reason code")]
    ConnackSessionPresentWithError,
    /// Packet body contains bytes after the decoded fields.
    #[error("unconsumed packet body bytes")]
    TrailingPacketData,
    /// SUBSCRIBE or UNSUBSCRIBE contains no entries.
    #[error("subscription packet requires at least one entry")]
    EmptySubscriptionPayload,
    /// Subscription options violate reserved-bit or No Local rules.
    #[error("invalid subscription options")]
    InvalidSubscriptionOptions,
}

/// Typed MQTT protocol validation errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtoError {
    /// Publish topic contains `+` or `#`; carries the rejected topic.
    #[error("topic name must not contain wildcards: {0:?}")]
    WildcardInTopicName(String),
    /// Topic contains an empty layer or a trailing `+`; carries the rejected topic.
    #[error("invalid topic: empty layer or trailing '+': {0:?}")]
    InvalidTopicLayer(String),
    /// `#` is not the final or only filter level; carries the rejected filter.
    #[error("'#' wildcard must be last or sole layer: {0:?}")]
    InvalidHashPosition(String),
    /// UTF-8 string contains invalid code points or U+0000.
    #[error("UTF-8 string contains U+0000 or invalid code point")]
    InvalidUtf8,
    /// UTF-8 string length exceeds the 16-bit MQTT limit.
    #[error("string exceeds 65535 bytes")]
    StringTooLong,
    /// Variable byte integer is malformed or exceeds four bytes.
    #[error("remaining length exceeds 268435455 or malformed varint")]
    MalformedVarint,
    /// Packet identifier must be non-zero.
    #[error("packet id must be non-zero")]
    ZeroPacketId,
    /// CONNECT protocol name and level pair is unsupported.
    #[error("unsupported protocol name/level: {name}/{level}")]
    UnsupportedProtocol {
        /// Protocol name from the CONNECT variable header.
        name: String,
        /// Protocol level byte from the CONNECT variable header.
        level: u8,
    },
    /// MQTT 3.1 (`MQIsdp`, level 3) was rejected by configuration.
    #[error("legacy MQTT 3.1 (MQIsdp/3) rejected by default (§5.1)")]
    LegacyMqtt31Rejected,
    /// Reason code is not allowed for the given packet type.
    #[error("reason code {code} not valid for this packet type")]
    ReasonNotAllowed {
        /// Reason code byte.
        code: u8,
        /// Packet kind or context description.
        kind: &'static str,
    },
    /// Property is not allowed in this packet type.
    #[error("property {0:?} not allowed in this packet")]
    PropertyNotAllowed(PropertyId),
    /// Duplicate single-value property was decoded.
    #[error("duplicate property {0:?}")]
    DuplicateProperty(PropertyId),
    /// Property value is malformed or outside its allowed range.
    #[error("malformed property value for {0:?}")]
    MalformedProperty(PropertyId),
    /// Protocol-level validation failure; carries its detail.
    #[error("protocol error: {0}")]
    ProtocolError(ProtocolErrorDetail),
    /// Malformed packet failure; carries its detail.
    #[error("malformed packet: {0}")]
    Malformed(MalformedErrorDetail),
    /// Client identifier is invalid for the negotiated protocol version.
    #[error("client id not valid")]
    ClientIdNotValid,
}

use crate::properties::PropertyId;
