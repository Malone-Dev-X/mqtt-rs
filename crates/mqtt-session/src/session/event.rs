//! Protocol events and ordered actions exchanged with the actor.

use alloc::{string::String, vec::Vec};
use mqtt_proto::packet::SubRequest;
use mqtt_proto::{Message, Packet, PacketId, TopicFilter};

use super::PersistRecord;

/// Action produced by the state machine, executed by the Actor.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Action {
    /// Send a packet.
    Send(Packet),
    /// Deliver to upper layers (application/routing).
    Deliver(Message),
    /// Persist a record (persist before acknowledging).
    Persist(PersistRecord),
    /// Close the connection.
    Close(CloseReason),
    /// Notify upper layers (e.g. Will trigger, session status).
    Notify(SessionNotice),
}

/// Close reason (maps to a v5 Reason Code).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// Local normal closure.
    Normal,
    /// Keep-alive deadline elapsed.
    KeepAliveTimeout,
    /// Peer violated the protocol.
    ProtocolError,
    /// Peer exceeded the local Receive Maximum.
    ReceiveMaximumExceeded,
    /// Inbound Topic Alias was zero or above the advertised maximum.
    TopicAliasInvalid,
    /// Outbound queue budget exhausted.
    OutboundQueueFull,
}

/// Session notification.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionNotice {
    /// Inbound quota exhausted warning.
    QuotaExhausted,
    /// Original publication completed; QoS 0 has no wire packet identifier.
    Published {
        /// Packet identifier that completed; `None` for QoS 0.
        packet_id: Option<PacketId>,
        /// Completed publication.
        message: Message,
    },
    /// The broker rejected an outbound QoS 1/2 publication.
    PublishRejected {
        /// Rejected publication packet identifier.
        packet_id: PacketId,
        /// Broker rejection reason code.
        reason: mqtt_proto::reason::ReasonCode,
        /// Optional reason string from the rejection.
        reason_string: Option<String>,
    },
}

/// Event driving the state machine.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Event {
    /// Packet received from the peer.
    Inbound(Packet),
    /// Upper-layer PUBLISH request.
    Send(Message),
    /// Server subscription results (upper layers generate SUBACK).
    Subscribe(Vec<SubRequest>),
    /// Unsubscribe.
    Unsubscribe(Vec<TopicFilter>),
    /// Clock tick (heartbeat/retransmission timeout).
    Tick,
    /// Client only: replay inflight after reconnect (DUP=1).
    Reconnect,
}
