//! mqtt-proto: MQTT protocol types, packet models, and validation.
//!
//! Packet types, value objects, and validation. **No codec logic, I/O, networking, or tokio.**
//! Constraints: pure logic, zero-copy (`bytes::Bytes`), `thiserror`, no `unwrap`/`panic`, `forbid(unsafe_code)`.
//!
//! One model supports MQTT 3.1, 3.1.1, and 5.0: all packet variants carry `props: Properties` (empty in v3).

#![forbid(unsafe_code)]
#![warn(missing_docs)]
// Constrained targets: `--no-default-features` selects `#![no_std] + alloc` (types/validation, no I/O).
// The default (`std` enabled) uses std, matching the rest of the workspace.
#![cfg_attr(not(feature = "std"), no_std)]
// Unconditional: harmless with std (alloc is in sysroot), enabling `use alloc::...` in both modes.
extern crate alloc;

// `&str::to_owned` needs `ToOwned` in no_std (in the std prelude; harmless in both modes).
use alloc::borrow::ToOwned;

mod buffer;
mod capabilities;
pub mod error;
pub mod packet;
pub mod properties;
pub mod qos;
pub mod reason;
pub mod topic;
pub mod validate;
mod wire;

#[cfg(test)]
mod tests;

pub use capabilities::ServerCapabilities;
pub use error::{MalformedErrorDetail, ProtoError, ProtocolErrorDetail};
pub use packet::{
    Auth, Connack, Connect, Disconnect, LastWill, Message, Packet, PacketId, Puback, Pubcomp,
    Publish, Pubrec, Pubrel, SubRequest, Suback, SubackEntry, Subscribe, SubscribeOptions,
    Unsuback, UnsubackReason, Unsubscribe,
};
pub use properties::{Properties, Property, PropertyId, UserProperty};
pub use qos::QoS;
pub use reason::{
    DEFAULT_KEEP_ALIVE, DEFAULT_MAX_PACKET_SIZE, DEFAULT_OFFLINE_QUEUE_MAX_BYTES,
    DEFAULT_OFFLINE_QUEUE_MAX_ENTRIES, DEFAULT_RECEIVE_MAXIMUM, DEFAULT_RETAINED_MAX_BYTES,
    DEFAULT_RETAINED_MAX_ENTRIES, ReasonCode,
};
pub use topic::{TopicFilter, TopicLevel, TopicName};

/// MQTT protocol negotiation values: 3.1 (MQIsdp/3), 3.1.1 (MQTT/4), and 5.0 (MQTT/5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ProtocolVersion {
    /// "MQIsdp"/3 — MQTT 3.1 (legacy)
    V31 = 3,
    /// "MQTT"/4
    V311 = 4,
    /// "MQTT"/5
    V5 = 5,
}

impl ProtocolVersion {
    /// Derive from the CONNECT protocol name and level.
    pub fn from_name_and_level(name: &str, level: u8) -> Result<Self, ProtoError> {
        match (name, level) {
            ("MQIsdp", 3) => Ok(Self::V31),
            ("MQTT", 4) => Ok(Self::V311),
            ("MQTT", 5) => Ok(Self::V5),
            _ => Err(ProtoError::UnsupportedProtocol {
                name: name.to_owned(),
                level,
            }),
        }
    }
}

/// Packet type (upper 4 fixed-header bits), used for codec dispatch and flag validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum PacketKind {
    /// CONNECT (1): client connection request.
    Connect = 1,
    /// CONNACK (2): connection acknowledgment.
    Connack = 2,
    /// PUBLISH (3): application message.
    Publish = 3,
    /// PUBACK (4): QoS 1 publication acknowledgment.
    Puback = 4,
    /// PUBREC (5): QoS 2 publication received.
    Pubrec = 5,
    /// PUBREL (6): QoS 2 publication release.
    Pubrel = 6,
    /// PUBCOMP (7): QoS 2 publication complete.
    Pubcomp = 7,
    /// SUBSCRIBE (8): subscription request.
    Subscribe = 8,
    /// SUBACK (9): subscription acknowledgment.
    Suback = 9,
    /// UNSUBSCRIBE (10): unsubscription request.
    Unsubscribe = 10,
    /// UNSUBACK (11): unsubscription acknowledgment.
    Unsuback = 11,
    /// PINGREQ (12): keep-alive ping request.
    Pingreq = 12,
    /// PINGRESP (13): keep-alive ping response.
    Pingresp = 13,
    /// DISCONNECT (14): connection termination.
    Disconnect = 14,
    /// AUTH (15): MQTT 5 enhanced authentication exchange.
    Auth = 15,
}

impl PacketKind {
    /// Required lower four bits (PUBREL/SUBSCRIBE/UNSUBSCRIBE require 0010; others require 0).
    pub fn required_flags(self) -> u8 {
        match self {
            Self::Pubrel | Self::Subscribe | Self::Unsubscribe => 0b0010,
            _ => 0,
        }
    }

    /// Parse the packet type from the upper four fixed-header bits.
    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            1 => Self::Connect,
            2 => Self::Connack,
            3 => Self::Publish,
            4 => Self::Puback,
            5 => Self::Pubrec,
            6 => Self::Pubrel,
            7 => Self::Pubcomp,
            8 => Self::Subscribe,
            9 => Self::Suback,
            10 => Self::Unsubscribe,
            11 => Self::Unsuback,
            12 => Self::Pingreq,
            13 => Self::Pingresp,
            14 => Self::Disconnect,
            15 => Self::Auth,
            _ => return None,
        })
    }
}

impl From<PacketKind> for u8 {
    fn from(k: PacketKind) -> Self {
        k as u8
    }
}
