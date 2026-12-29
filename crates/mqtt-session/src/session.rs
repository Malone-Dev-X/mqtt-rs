//! Session state machine: protocol events produce send, persist, and close actions.
//!
//! Roles: `ClientSession` / `ServerSession` share `Session`, distinguished by [`SessionRole`].
//! Injected time: `now: Instant`; `Tick` drives heartbeats, reconnect replays exchanges.

// Session tables are tiny (≤ Receive Maximum) and require no_std (ADR-0016): use `BTreeMap`
// (no hasher, deterministic order, shared std/no_std implementation) over `HashMap`; queue sends in `VecDeque`.
use crate::time::{Duration, Instant};
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec::Vec;

use mqtt_proto::packet::Publish;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{Message, Packet, PacketId};

mod acknowledgements;
mod alias;
mod config;
mod control;
mod event;
mod inbound;
mod outbound;
mod persistence;
mod recovery;
mod timers;
pub use config::{SessionConfig, SessionRole};
pub use control::ControlKind;
pub use event::{Action, CloseReason, Event, SessionNotice};
pub use persistence::{OutboundPhase, PersistRecord, StoredOutbound};

/// Default inbound Receive Maximum (64 locally, SSOT = `mqtt_proto::DEFAULT_RECEIVE_MAXIMUM`).
pub use mqtt_proto::DEFAULT_RECEIVE_MAXIMUM;
/// Default outbound window = local Receive Maximum.
pub const DEFAULT_SEND_QUOTA: u16 = DEFAULT_RECEIVE_MAXIMUM;

/// Outbound inflight entry.
#[derive(Debug, Clone)]
struct OutboundEntry {
    state: StoredOutbound,
    bytes: usize,
}

/// Inbound inflight entry (QoS1 delivers immediately; QoS2 stores PUBLISH for delivery).
#[derive(Debug, Clone)]
struct InboundEntry {
    /// Pending QoS2 PUBLISH (deliver on PUBREL, delivery-timing ADR).
    pending: Option<Publish>,
}

impl Session {
    /// Clear a pending inbound QoS 2 exchange after a broker-side rejection (retained quota, 0x97 PUBREC).
    /// Without this, a new PUBLISH reusing the packet ID would hit the duplicate branch and be
    /// acknowledged for the rejected exchange; the durable INBOUND record is cleared by the caller.
    pub fn clear_inbound_exchange(&mut self, pid: PacketId) {
        self.inbound.remove(&pid);
    }
}

/// Session.
#[derive(Debug)]
pub struct Session {
    config: SessionConfig,
    /// PacketId allocator: 1..=65535, never reused before completion.
    next_packet_id: u16,
    next_sequence: u64,
    /// Outbound inflight entries.
    outbound: BTreeMap<PacketId, OutboundEntry>,
    /// Outbound control requests share the publication identifier namespace.
    controls: BTreeMap<PacketId, ControlKind>,
    replay: VecDeque<PacketId>,
    /// Outbound send queue (waiting for quota).
    send_queue: VecDeque<Message>,
    outbound_bytes: usize,
    /// Inbound inflight entries (reserve a slot on QoS>0 receipt).
    inbound: BTreeMap<PacketId, InboundEntry>,
    /// Available outbound quota (peer Receive Maximum).
    send_available: u16,
    /// Last inbound time (Keep Alive).
    last_inbound: Option<Instant>,
    /// Last outbound time (client sends PINGREQ when idle).
    last_outbound: Option<Instant>,
    /// First activity time: keep-alive anchor before anything is sent.
    started: Option<Instant>,
    /// A pending PINGREQ has its own deadline; unrelated traffic cannot satisfy it.
    ping_sent: Option<Instant>,
    /// Inbound Topic Alias map (peer alias → topic, cleared on connection reset).
    alias_in: BTreeMap<u16, TopicName>,
    /// Outbound Topic Alias pool (1-indexed, cleared on reset). Stores topic strings for comparison.
    alias_out: Vec<Option<String>>,
    /// Unknown ACK count (ignore and count unknown PUBACK/PUBREC/PUBCOMP).
    unknown_acks: u32,
}

impl Session {
    /// Create a session state machine with the given configuration.
    #[must_use]
    pub fn new(config: SessionConfig) -> Self {
        let send_available = if config.send_quota == 0 {
            u16::MAX
        } else {
            config.send_quota
        };
        Self {
            config,
            next_packet_id: 1,
            next_sequence: 0,
            outbound: BTreeMap::new(),
            controls: BTreeMap::new(),
            replay: VecDeque::new(),
            send_queue: VecDeque::new(),
            outbound_bytes: 0,
            inbound: BTreeMap::new(),
            send_available,
            last_inbound: None,
            last_outbound: None,
            started: None,
            ping_sent: None,
            alias_in: BTreeMap::new(),
            alias_out: Vec::new(),
            unknown_acks: 0,
        }
    }

    /// Process one event at instant `now` and return the ordered actions for upper layers to execute.
    pub fn handle(&mut self, ev: Event, now: Instant) -> Vec<Action> {
        // Anchor keep-alive at the first activity; later inbound traffic must not move it.
        self.started.get_or_insert(now);
        let actions = match ev {
            Event::Inbound(p) => self.handle_inbound(p, now),
            Event::Send(req) => self.handle_send(req, now),
            Event::Subscribe(_) | Event::Unsubscribe(_) => Vec::new(), // Handled by the broker.
            Event::Tick => self.handle_tick(now),
            Event::Reconnect => self.handle_reconnect(now),
        };
        if actions
            .iter()
            .any(|action| matches!(action, Action::Send(_)))
        {
            self.last_outbound = Some(now);
        }
        actions
    }

    /// Upper layers call this for packets handled outside the state machine.
    pub fn record_inbound(&mut self, now: Instant) {
        self.last_inbound = Some(now);
    }

    /// Record a completed transport write, including SUBSCRIBE and UNSUBSCRIBE.
    pub fn record_outbound(&mut self, now: Instant) {
        self.last_outbound = Some(now);
    }

    /// Server feature availability negotiated for the current connection.
    #[must_use]
    pub fn server_capabilities(&self) -> &mqtt_proto::ServerCapabilities {
        &self.config.server_capabilities
    }

    fn to_delivery(&self, publish: &Publish) -> Message {
        Message {
            topic: publish.topic.clone(),
            payload: publish.payload.clone(),
            qos: publish.qos,
            retain: publish.retain,
            properties: publish.props.clone(),
        }
    }

    /// Current outbound inflight count (metrics/tests).
    #[must_use]
    pub fn outbound_inflight(&self) -> usize {
        self.outbound.len()
    }

    /// Current inbound inflight count.
    #[must_use]
    pub fn inbound_inflight(&self) -> usize {
        self.inbound.len()
    }

    /// Outbound queue length waiting for quota.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.send_queue.len()
    }

    /// Whether a QoS publication can enter an exchange without waiting in memory.
    #[must_use]
    pub fn can_send(&self) -> bool {
        self.send_available > 0
            && self.replay.is_empty()
            && self.send_queue.is_empty()
            && self.has_packet_id()
    }

    /// Remaining outbound publish quota for the active connection.
    #[must_use]
    pub fn send_available(&self) -> usize {
        usize::from(self.send_available)
    }

    /// Unknown ACK count (ignore and count).
    #[must_use]
    pub fn unknown_ack_count(&self) -> u32 {
        self.unknown_acks
    }
}

#[cfg(test)]
mod tests;
