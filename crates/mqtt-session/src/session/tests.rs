// Session state machine tests, included by `#[cfg(test)] mod tests;` at the end of `session.rs`.
// Located under `session/` as a child module to retain access to private `Session` fields
// (`outbound`/`alias_out`) and `alloc_packet_id`; theme submodules reuse `session.rs` imports below.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use crate::session::{
    Action, CloseReason, Event, PersistRecord, Session, SessionConfig, SessionRole,
};
use crate::time::{Duration, Instant};
#[cfg(not(feature = "std"))]
use alloc::{vec, vec::Vec};
use mqtt_proto::packet::Publish;
use mqtt_proto::properties::Properties;
use mqtt_proto::qos::QoS;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{Message, Packet, PacketId};

use mqtt_proto::packet::Puback;
use mqtt_proto::reason::ReasonCode;

mod aliases;
mod basic_errors;
mod basics;
mod capabilities;
mod capacity;
mod control;
mod outbound_preflight;
mod packet_size;
mod persistence;
mod publishing_acks;
mod recovery;
mod restore;
mod timers;

#[cfg(feature = "std")]
fn base() -> Instant {
    Instant::now()
}

// The benchmark drives send/ACK cycles and does not inspect timers, so a fixed injected
// epoch is enough when the crate has no std clock.
#[cfg(not(feature = "std"))]
fn base() -> Instant {
    Instant(0)
}

/// Helper: QoS0 PUBLISH with a topic and an optional Topic Alias property.
fn alias_publish(topic: &str, alias: Option<u16>) -> Packet {
    let mut props = Properties::new();
    if let Some(a) = alias {
        let _ = props.insert(mqtt_proto::properties::Property::TopicAlias(a));
    }
    Packet::Publish(
        Publish::new(
            TopicName::new(topic).unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        )
        .props(props),
    )
}

/// Helper: QoS0 PUBLISH with empty topic and the given Topic Alias.
fn empty_topic_alias(alias: u16) -> Packet {
    let mut props = Properties::new();
    let _ = props.insert(mqtt_proto::properties::Property::TopicAlias(alias));
    Packet::Publish(
        Publish::new(
            TopicName::from_utf8_unchecked(""),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        )
        .props(props),
    )
}
