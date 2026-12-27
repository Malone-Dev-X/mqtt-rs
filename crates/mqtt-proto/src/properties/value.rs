use alloc::string::String;
use bytes::Bytes;

use super::PropertyId;
use crate::error::ProtoError;
use crate::validate::validate_utf8_string;

/// One validated property value.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Property {
    /// Payload Format Indicator (0/1)
    PayloadFormatIndicator(bool),
    /// Message Expiry Interval (seconds, 4 bytes).
    MessageExpiryInterval(u32),
    /// Content Type (UTF-8)
    ContentType(String),
    /// Response Topic (UTF-8; upper layers reject wildcards).
    ResponseTopic(String),
    /// Correlation Data (binary, zero-copy).
    CorrelationData(Bytes),
    /// Subscription Identifier (varint)
    SubscriptionIdentifier(u32),
    /// Session Expiry Interval (4 bytes).
    SessionExpiryInterval(u32),
    /// Assigned Client Identifier (UTF-8)
    AssignedClientIdentifier(String),
    /// Server Keep Alive (2 bytes).
    ServerKeepAlive(u16),
    /// Authentication Method (UTF-8)
    AuthenticationMethod(String),
    /// Authentication Data (binary).
    AuthenticationData(Bytes),
    /// Request Problem Information (0/1)
    RequestProblemInformation(bool),
    /// Will Delay Interval (4 bytes).
    WillDelayInterval(u32),
    /// Request Response Information (0/1)
    RequestResponseInformation(bool),
    /// Response Information (UTF-8)
    ResponseInformation(String),
    /// Server Reference (UTF-8)
    ServerReference(String),
    /// Reason String (UTF-8)
    ReasonString(String),
    /// Receive Maximum (2 bytes).
    ReceiveMaximum(u16),
    /// Topic Alias Maximum (2 bytes).
    TopicAliasMaximum(u16),
    /// Topic Alias (2 bytes, nonzero).
    TopicAlias(u16),
    /// Maximum QoS (0 or 1).
    MaximumQoS(u8),
    /// Retain Available (0/1)
    RetainAvailable(bool),
    /// User Property (key, value); multiple values allowed.
    UserProp(UserProperty),
    /// Maximum Packet Size (4 bytes).
    MaximumPacketSize(u32),
    /// Wildcard Subscription Available (0/1)
    WildcardSubscriptionAvailable(bool),
    /// Subscription Identifier Available (0/1)
    SubscriptionIdentifierAvailable(bool),
    /// Shared Subscription Available (0/1)
    SharedSubscriptionAvailable(bool),
}

impl Property {
    /// Return the identifier corresponding to this value variant.
    pub fn id(&self) -> PropertyId {
        match self {
            Self::PayloadFormatIndicator(_) => PropertyId::PayloadFormatIndicator,
            Self::MessageExpiryInterval(_) => PropertyId::MessageExpiryInterval,
            Self::ContentType(_) => PropertyId::ContentType,
            Self::ResponseTopic(_) => PropertyId::ResponseTopic,
            Self::CorrelationData(_) => PropertyId::CorrelationData,
            Self::SubscriptionIdentifier(_) => PropertyId::SubscriptionIdentifier,
            Self::SessionExpiryInterval(_) => PropertyId::SessionExpiryInterval,
            Self::AssignedClientIdentifier(_) => PropertyId::AssignedClientIdentifier,
            Self::ServerKeepAlive(_) => PropertyId::ServerKeepAlive,
            Self::AuthenticationMethod(_) => PropertyId::AuthenticationMethod,
            Self::AuthenticationData(_) => PropertyId::AuthenticationData,
            Self::RequestProblemInformation(_) => PropertyId::RequestProblemInformation,
            Self::WillDelayInterval(_) => PropertyId::WillDelayInterval,
            Self::RequestResponseInformation(_) => PropertyId::RequestResponseInformation,
            Self::ResponseInformation(_) => PropertyId::ResponseInformation,
            Self::ServerReference(_) => PropertyId::ServerReference,
            Self::ReasonString(_) => PropertyId::ReasonString,
            Self::ReceiveMaximum(_) => PropertyId::ReceiveMaximum,
            Self::TopicAliasMaximum(_) => PropertyId::TopicAliasMaximum,
            Self::TopicAlias(_) => PropertyId::TopicAlias,
            Self::MaximumQoS(_) => PropertyId::MaximumQoS,
            Self::RetainAvailable(_) => PropertyId::RetainAvailable,
            Self::UserProp(_) => PropertyId::UserProperty,
            Self::MaximumPacketSize(_) => PropertyId::MaximumPacketSize,
            Self::WildcardSubscriptionAvailable(_) => PropertyId::WildcardSubscriptionAvailable,
            Self::SubscriptionIdentifierAvailable(_) => PropertyId::SubscriptionIdentifierAvailable,
            Self::SharedSubscriptionAvailable(_) => PropertyId::SharedSubscriptionAvailable,
        }
    }
}

/// User Property (key, value). Multiple values allowed; UTF-8 validated on construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UserProperty {
    /// Property key.
    pub key: String,
    /// Property value.
    pub value: String,
}

impl UserProperty {
    /// Construct a validated User Property pair, rejecting invalid UTF-8 in either string.
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Result<Self, ProtoError> {
        let key = key.into();
        let value = value.into();
        validate_utf8_string(key.as_bytes())?;
        validate_utf8_string(value.as_bytes())?;
        Ok(Self { key, value })
    }
}
