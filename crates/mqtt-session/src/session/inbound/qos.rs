//! Per-QoS inbound PUBLISH handlers selected after alias resolution.

use alloc::vec;
use alloc::vec::Vec;

use mqtt_proto::QoS;
use mqtt_proto::packet::{Packet, Puback, Publish, Pubrec};
use mqtt_proto::properties::Properties;
use mqtt_proto::reason::ReasonCode;

use super::super::{Action, CloseReason, InboundEntry, PersistRecord, Session};

/// Handles one inbound PUBLISH after connection-scoped alias resolution.
pub(super) trait InboundPublishHandler {
    fn handle(&self, session: &mut Session, publish: Publish) -> Vec<Action>;
}

/// Select the inbound handler matching the publication's QoS.
pub(super) fn handler(qos: QoS) -> &'static dyn InboundPublishHandler {
    match qos {
        QoS::AtMostOnce => &AtMostOnceHandler,
        QoS::AtLeastOnce => &AtLeastOnceHandler,
        QoS::ExactlyOnce => &ExactlyOnceHandler,
        _ => &UnsupportedHandler,
    }
}

struct UnsupportedHandler;

impl InboundPublishHandler for UnsupportedHandler {
    fn handle(&self, _session: &mut Session, _publish: Publish) -> Vec<Action> {
        vec![Action::Close(CloseReason::ProtocolError)]
    }
}

fn puback(packet_id: mqtt_proto::PacketId, reason: ReasonCode) -> Action {
    Action::Send(Packet::Puback(Puback {
        packet_id,
        reason,
        props: Properties::new(),
    }))
}

fn pubrec(packet_id: mqtt_proto::PacketId, reason: ReasonCode) -> Action {
    Action::Send(Packet::Pubrec(Pubrec {
        packet_id,
        reason,
        props: Properties::new(),
    }))
}

struct AtMostOnceHandler;

impl InboundPublishHandler for AtMostOnceHandler {
    fn handle(&self, session: &mut Session, publish: Publish) -> Vec<Action> {
        vec![Action::Deliver(session.to_delivery(&publish))]
    }
}

struct AtLeastOnceHandler;

impl InboundPublishHandler for AtLeastOnceHandler {
    fn handle(&self, session: &mut Session, publish: Publish) -> Vec<Action> {
        let Some(pid) = publish.packet_id else {
            return vec![Action::Close(CloseReason::ProtocolError)];
        };
        // Only PUBREL may release a pending QoS 2 exchange with this ID.
        if session.inbound.contains_key(&pid) {
            return if session.config.protocol_version == mqtt_proto::ProtocolVersion::V5 {
                vec![puback(pid, ReasonCode::PacketIdInUse)]
            } else {
                vec![Action::Close(CloseReason::ProtocolError)]
            };
        }
        if session.inbound.len() >= session.config.receive_maximum as usize {
            return vec![Action::Close(CloseReason::ReceiveMaximumExceeded)];
        }
        vec![
            // Persist before PUBACK so a crash cannot lose an acknowledged QoS 1 message.
            Action::Persist(PersistRecord::Inbound(pid, publish.clone())),
            Action::Deliver(session.to_delivery(&publish)),
            puback(pid, ReasonCode::Success),
            Action::Persist(PersistRecord::ClearInbound(pid)),
        ]
    }
}

struct ExactlyOnceHandler;

impl InboundPublishHandler for ExactlyOnceHandler {
    fn handle(&self, session: &mut Session, publish: Publish) -> Vec<Action> {
        let Some(pid) = publish.packet_id else {
            return vec![Action::Close(CloseReason::ProtocolError)];
        };
        if session.inbound.len() >= session.config.receive_maximum as usize
            && !session.inbound.contains_key(&pid)
        {
            return vec![Action::Close(CloseReason::ReceiveMaximumExceeded)];
        }
        if session.inbound.contains_key(&pid) {
            // Idempotent: duplicate PUBLISH resends PUBREC without redelivery.
            return vec![pubrec(pid, ReasonCode::Success)];
        }
        let actions = vec![
            // Persist before PUBREC so the exchange survives a crash and stays answerable to PUBREL.
            Action::Persist(PersistRecord::Inbound(pid, publish.clone())),
            pubrec(pid, ReasonCode::Success),
        ];
        session.inbound.insert(
            pid,
            InboundEntry {
                pending: Some(publish),
            },
        );
        actions
    }
}
