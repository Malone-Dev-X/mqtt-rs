/// v5 property ID (byte value = protocol Property Identifier).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PropertyId {
    /// Payload Format Indicator: 0 = unspecified bytes, 1 = UTF-8 (0x01).
    PayloadFormatIndicator = 0x01,
    /// Message Expiry Interval in seconds (0x02).
    MessageExpiryInterval = 0x02,
    /// Content Type UTF-8 string (0x03).
    ContentType = 0x03,
    /// Response Topic UTF-8 string (0x08).
    ResponseTopic = 0x08,
    /// Correlation Data binary value (0x09).
    CorrelationData = 0x09,
    /// Subscription Identifier variable-byte integer (0x0B).
    SubscriptionIdentifier = 0x0B,
    /// Session Expiry Interval in seconds (0x11).
    SessionExpiryInterval = 0x11,
    /// Assigned Client Identifier UTF-8 string (0x12).
    AssignedClientIdentifier = 0x12,
    /// Server Keep Alive in seconds (0x13).
    ServerKeepAlive = 0x13,
    /// Authentication Method UTF-8 string (0x15).
    AuthenticationMethod = 0x15,
    /// Authentication Data binary value (0x16).
    AuthenticationData = 0x16,
    /// Request Problem Information 0/1 (0x17).
    RequestProblemInformation = 0x17,
    /// Will Delay Interval in seconds (0x18).
    WillDelayInterval = 0x18,
    /// Request Response Information 0/1 (0x19).
    RequestResponseInformation = 0x19,
    /// Response Information UTF-8 string (0x1A).
    ResponseInformation = 0x1A,
    /// Server Reference UTF-8 string (0x1C).
    ServerReference = 0x1C,
    /// Reason String UTF-8 string (0x1F).
    ReasonString = 0x1F,
    /// Receive Maximum 2-byte integer (0x21).
    ReceiveMaximum = 0x21,
    /// Topic Alias Maximum 2-byte integer (0x22).
    TopicAliasMaximum = 0x22,
    /// Topic Alias 2-byte integer (0x23).
    TopicAlias = 0x23,
    /// Maximum QoS 0/1 (0x24).
    MaximumQoS = 0x24,
    /// Retain Available 0/1 (0x25).
    RetainAvailable = 0x25,
    /// User Property key/value UTF-8 pair (0x26).
    UserProperty = 0x26,
    /// Maximum Packet Size 4-byte integer (0x27).
    MaximumPacketSize = 0x27,
    /// Wildcard Subscription Available 0/1 (0x28).
    WildcardSubscriptionAvailable = 0x28,
    /// Subscription Identifier Available 0/1 (0x29).
    SubscriptionIdentifierAvailable = 0x29,
    /// Shared Subscription Available 0/1 (0x2A).
    SharedSubscriptionAvailable = 0x2A,
}

impl PropertyId {
    /// Map a wire property identifier byte to its enum value; unknown IDs return `None`.
    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0x01 => Self::PayloadFormatIndicator,
            0x02 => Self::MessageExpiryInterval,
            0x03 => Self::ContentType,
            0x08 => Self::ResponseTopic,
            0x09 => Self::CorrelationData,
            0x0B => Self::SubscriptionIdentifier,
            0x11 => Self::SessionExpiryInterval,
            0x12 => Self::AssignedClientIdentifier,
            0x13 => Self::ServerKeepAlive,
            0x15 => Self::AuthenticationMethod,
            0x16 => Self::AuthenticationData,
            0x17 => Self::RequestProblemInformation,
            0x18 => Self::WillDelayInterval,
            0x19 => Self::RequestResponseInformation,
            0x1A => Self::ResponseInformation,
            0x1C => Self::ServerReference,
            0x1F => Self::ReasonString,
            0x21 => Self::ReceiveMaximum,
            0x22 => Self::TopicAliasMaximum,
            0x23 => Self::TopicAlias,
            0x24 => Self::MaximumQoS,
            0x25 => Self::RetainAvailable,
            0x26 => Self::UserProperty,
            0x27 => Self::MaximumPacketSize,
            0x28 => Self::WildcardSubscriptionAvailable,
            0x29 => Self::SubscriptionIdentifierAvailable,
            0x2A => Self::SharedSubscriptionAvailable,
            _ => return None,
        })
    }

    /// Whether this is a UTF-8 string requiring strict validation.
    pub fn is_utf8(self) -> bool {
        matches!(
            self,
            Self::ContentType
                | Self::ResponseTopic
                | Self::AssignedClientIdentifier
                | Self::AuthenticationMethod
                | Self::ResponseInformation
                | Self::ServerReference
                | Self::ReasonString
        )
    }

    /// Whether this is binary (exempt from UTF-8 validation).
    pub fn is_binary(self) -> bool {
        matches!(self, Self::CorrelationData | Self::AuthenticationData)
    }

    /// User Property and Subscription Identifier may repeat; reject other duplicates.
    pub fn allows_multiple(self) -> bool {
        matches!(self, Self::UserProperty | Self::SubscriptionIdentifier)
    }
}
