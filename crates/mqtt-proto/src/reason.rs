//! MQTT 5.0 Reason Codes, allowed sets, and resource defaults.
//!
//! Each packet type allows a subset; codecs validate it and report protocol errors for invalid values.

use crate::PacketKind;
use crate::error::ProtoError;

/// Default Receive Maximum (64 locally).
pub const DEFAULT_RECEIVE_MAXIMUM: u16 = 64;
/// Default maximum packet size (1 MiB).
pub const DEFAULT_MAX_PACKET_SIZE: u32 = 1024 * 1024;
/// Default Keep Alive (60 seconds).
pub const DEFAULT_KEEP_ALIVE: u16 = 60;
/// Default offline queue entry limit.
pub const DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES: usize = 10_000;
/// Default offline queue byte limit (64 MiB; usize, cast `as u64` by the client).
pub const DEFAULT_OFFLINE_QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Default per-connection outbound queue entry limit (distinct from the offline queue budget).
pub const DEFAULT_OUTBOUND_QUEUE_MAX_ENTRIES: usize = 10_000;
/// Default per-connection outbound queue byte limit (64 MiB; distinct from the offline queue budget).
pub const DEFAULT_OUTBOUND_QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Default global Will-notification outbox entry limit (redb only; distinct from the offline queue budget).
pub const DEFAULT_WILL_OUTBOX_MAX_ENTRIES: usize = 10_000;
/// Default global encoded Will-notification outbox byte limit (redb only: 64 MiB; distinct from the offline queue budget).
pub const DEFAULT_WILL_OUTBOX_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Default retained-message entry limit (distinct from the offline queue budget).
pub const DEFAULT_RETAINED_MAX_ENTRIES: usize = 10_000;
/// Default retained-message byte limit (64 MiB; distinct from the offline queue budget).
pub const DEFAULT_RETAINED_MAX_BYTES: usize = 64 * 1024 * 1024;

/// MQTT 5.0 Reason Code values, restricted by packet type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ReasonCode {
    /// 0x00: Success / Granted QoS 0 / Complete
    Success = 0x00,
    /// 0x01: Granted QoS 1 (SUBACK).
    GrantedQoS1 = 0x01,
    /// 0x02: Granted QoS 2 (SUBACK).
    GrantedQoS2 = 0x02,
    /// 0x04: Disconnect with Will Message (DISCONNECT).
    DisconnectWithWill = 0x04,
    /// 0x10: No Matching Subscribers (PUBACK/PUBREC).
    NoMatchingSubscribers = 0x10,
    /// 0x11: No Subscription Existed (UNSUBACK).
    NoSubscriptionExisted = 0x11,
    /// 0x18: Continue Authentication (AUTH).
    ContinueAuthentication = 0x18,
    /// 0x19: Re-authenticate (AUTH).
    Reauthenticate = 0x19,
    /// 0x80: Unspecified Error.
    UnspecifiedError = 0x80,
    /// 0x81: Malformed Packet.
    MalformedPacket = 0x81,
    /// 0x82: Protocol Error.
    ProtocolError = 0x82,
    /// 0x83: Implementation Specific Error.
    ImplementationSpecificError = 0x83,
    /// 0x84: Unsupported Protocol Version (CONNACK).
    UnsupportedProtocolVersion = 0x84,
    /// 0x85: Client Identifier Not Valid (CONNACK).
    ClientIdNotValid = 0x85,
    /// 0x86: Bad User Name or Password (CONNACK).
    BadUserNamePassword = 0x86,
    /// 0x87: Not Authorized.
    NotAuthorized = 0x87,
    /// 0x88: Server Unavailable (CONNACK).
    ServerUnavailable = 0x88,
    /// 0x89: Server Busy (CONNACK).
    ServerBusy = 0x89,
    /// 0x8A: Banned (CONNACK).
    Banned = 0x8A,
    /// 0x8B: Server Shutting Down (DISCONNECT).
    ServerShuttingDown = 0x8B,
    /// 0x8C: Bad Authentication Method.
    BadAuthenticationMethod = 0x8C,
    /// 0x8D: Keep Alive Timeout (DISCONNECT).
    KeepAliveTimeout = 0x8D,
    /// 0x8E: Session Taken Over (DISCONNECT).
    SessionTakenOver = 0x8E,
    /// 0x8F: Topic Filter Invalid.
    TopicFilterInvalid = 0x8F,
    /// 0x90: Topic Name Invalid.
    TopicNameInvalid = 0x90,
    /// 0x91: Packet Identifier in Use.
    PacketIdInUse = 0x91,
    /// 0x92: Packet Identifier Not Found.
    PacketIdNotFound = 0x92,
    /// 0x93: Receive Maximum Exceeded.
    ReceiveMaximumExceeded = 0x93,
    /// 0x94: Topic Alias Invalid.
    TopicAliasInvalid = 0x94,
    /// 0x95: Packet Too Large.
    PacketTooLarge = 0x95,
    /// 0x96: Message Rate Too High.
    MessageRateTooHigh = 0x96,
    /// 0x97: Quota Exceeded.
    QuotaExceeded = 0x97,
    /// 0x98: Administrative Action.
    AdministrativeAction = 0x98,
    /// 0x99: Payload Format Invalid.
    PayloadFormatInvalid = 0x99,
    /// 0x9A: Retain Not Supported (CONNACK/DISCONNECT).
    RetainNotSupported = 0x9A,
    /// 0x9B: QoS Not Supported (CONNACK/DISCONNECT).
    QoSNotSupported = 0x9B,
    /// 0x9C: Use Another Server (CONNACK/DISCONNECT).
    UseAnotherServer = 0x9C,
    /// 0x9D: Server Moved (CONNACK/DISCONNECT).
    ServerMoved = 0x9D,
    /// 0x9E: Shared Subscriptions Not Supported (CONNACK/DISCONNECT).
    SharedSubscriptionsNotSupported = 0x9E,
    /// 0x9F: Connection Rate Exceeded (CONNACK/DISCONNECT).
    ConnectionRateExceeded = 0x9F,
    /// 0xA0: Maximum Connect Time (DISCONNECT).
    MaximumConnectTime = 0xA0,
    /// 0xA1: Subscription Identifiers Not Supported (CONNACK/DISCONNECT).
    SubscriptionIdsNotSupported = 0xA1,
    /// 0xA2: Wildcard Subscriptions Not Supported (CONNACK/DISCONNECT).
    WildcardSubscriptionsNotSupported = 0xA2,
}

impl ReasonCode {
    /// Parse a wire reason code byte; unknown values return `ReasonNotAllowed`.
    pub fn from_u8(v: u8) -> Result<Self, ProtoError> {
        Ok(match v {
            0x00 => Self::Success,
            0x01 => Self::GrantedQoS1,
            0x02 => Self::GrantedQoS2,
            0x04 => Self::DisconnectWithWill,
            0x10 => Self::NoMatchingSubscribers,
            0x11 => Self::NoSubscriptionExisted,
            0x18 => Self::ContinueAuthentication,
            0x19 => Self::Reauthenticate,
            0x80 => Self::UnspecifiedError,
            0x81 => Self::MalformedPacket,
            0x82 => Self::ProtocolError,
            0x83 => Self::ImplementationSpecificError,
            0x84 => Self::UnsupportedProtocolVersion,
            0x85 => Self::ClientIdNotValid,
            0x86 => Self::BadUserNamePassword,
            0x87 => Self::NotAuthorized,
            0x88 => Self::ServerUnavailable,
            0x89 => Self::ServerBusy,
            0x8A => Self::Banned,
            0x8B => Self::ServerShuttingDown,
            0x8C => Self::BadAuthenticationMethod,
            0x8D => Self::KeepAliveTimeout,
            0x8E => Self::SessionTakenOver,
            0x8F => Self::TopicFilterInvalid,
            0x90 => Self::TopicNameInvalid,
            0x91 => Self::PacketIdInUse,
            0x92 => Self::PacketIdNotFound,
            0x93 => Self::ReceiveMaximumExceeded,
            0x94 => Self::TopicAliasInvalid,
            0x95 => Self::PacketTooLarge,
            0x96 => Self::MessageRateTooHigh,
            0x97 => Self::QuotaExceeded,
            0x98 => Self::AdministrativeAction,
            0x99 => Self::PayloadFormatInvalid,
            0x9A => Self::RetainNotSupported,
            0x9B => Self::QoSNotSupported,
            0x9C => Self::UseAnotherServer,
            0x9D => Self::ServerMoved,
            0x9E => Self::SharedSubscriptionsNotSupported,
            0x9F => Self::ConnectionRateExceeded,
            0xA0 => Self::MaximumConnectTime,
            0xA1 => Self::SubscriptionIdsNotSupported,
            0xA2 => Self::WildcardSubscriptionsNotSupported,
            _ => {
                return Err(ProtoError::ReasonNotAllowed {
                    code: v,
                    kind: "unknown",
                });
            }
        })
    }

    /// Validate this Reason Code for the given packet type (per-packet allowed sets).
    pub fn validate_for(self, kind: PacketKind) -> Result<(), ProtoError> {
        let v = self as u8;
        let ok = match kind {
            PacketKind::Puback => matches!(
                v,
                0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
            ),
            PacketKind::Pubrec => matches!(
                v,
                0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
            ),
            PacketKind::Pubrel => matches!(v, 0x00 | 0x92),
            PacketKind::Pubcomp => matches!(v, 0x00 | 0x92),
            PacketKind::Suback => matches!(
                v,
                0x00 | 0x01 | 0x02 | 0x80 | 0x83 | 0x87 | 0x8F | 0x91 | 0x97 | 0x9E | 0xA1 | 0xA2
            ),
            PacketKind::Unsuback => matches!(v, 0x00 | 0x11 | 0x80 | 0x83 | 0x87 | 0x8F | 0x91),
            PacketKind::Connack => matches!(
                v,
                0x00 | 0x80..=0x8A | 0x8C | 0x90 | 0x95 | 0x97 | 0x99..=0x9D | 0x9F
            ),
            PacketKind::Disconnect => matches!(
                v,
                0x00 | 0x04 | 0x80..=0x83 | 0x87 | 0x89 | 0x8B..=0x90 | 0x93..=0xA2
            ),
            PacketKind::Auth => matches!(v, 0x00 | 0x18 | 0x19),
            _ => v == 0x00,
        };
        if ok {
            Ok(())
        } else {
            Err(ProtoError::ReasonNotAllowed {
                code: v,
                kind: "packet",
            })
        }
    }
}

#[cfg(test)]
mod tests;
