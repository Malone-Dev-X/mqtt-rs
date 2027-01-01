//! Outbound acknowledgement phases, completion notices, and quota release.

use super::*;
use mqtt_proto::properties::Properties;

impl Session {
    pub(super) fn handle_puback(
        &mut self,
        ack: mqtt_proto::packet::Puback,
        now: Instant,
        actions: &mut Vec<Action>,
    ) {
        let pid = ack.packet_id;
        match self.outbound.get(&pid) {
            Some(entry) if entry.state.phase == OutboundPhase::AwaitingPuback => {
                self.complete_outbound_ack(pid, ack.reason, &ack.props, actions, now);
            }
            Some(_) => actions.push(Action::Close(CloseReason::ProtocolError)),
            None => {
                // Stale or duplicate acknowledgements are counted but do not close the connection.
                self.unknown_acks = self.unknown_acks.wrapping_add(1);
            }
        }
    }

    pub(super) fn handle_pubrec(
        &mut self,
        rec: mqtt_proto::packet::Pubrec,
        now: Instant,
        actions: &mut Vec<Action>,
    ) {
        let pid = rec.packet_id;
        match self.outbound.get(&pid).map(|entry| entry.state.phase) {
            Some(OutboundPhase::AwaitingPubrec) if (rec.reason as u8) < 0x80 => {
                if let Some(entry) = self.outbound.get_mut(&pid) {
                    entry.state.phase = OutboundPhase::AwaitingPubcomp;
                    actions.push(Action::Persist(PersistRecord::Outbound(
                        entry.state.clone(),
                    )));
                }
                actions.push(Action::Send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
                    packet_id: pid,
                    reason: mqtt_proto::reason::ReasonCode::Success,
                    props: Properties::new(),
                })));
            }
            Some(OutboundPhase::AwaitingPubrec) => {
                self.complete_outbound_ack(pid, rec.reason, &rec.props, actions, now);
            }
            Some(OutboundPhase::AwaitingPubcomp) if (rec.reason as u8) < 0x80 => {
                actions.push(Action::Send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
                    packet_id: pid,
                    reason: mqtt_proto::reason::ReasonCode::Success,
                    props: Properties::new(),
                })));
            }
            Some(OutboundPhase::AwaitingPubcomp) => {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            Some(OutboundPhase::AwaitingPuback) => {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            None => {
                // Stale or duplicate acknowledgements are counted but do not close the connection.
                self.unknown_acks = self.unknown_acks.wrapping_add(1);
                // A successful PUBREC for an unknown packet identifier is released with
                // Packet Identifier not found in MQTT 5; MQTT 3 has no reason code.
                if (rec.reason as u8) < 0x80 {
                    let reason = if self.config.protocol_version == mqtt_proto::ProtocolVersion::V5
                    {
                        mqtt_proto::reason::ReasonCode::PacketIdNotFound
                    } else {
                        mqtt_proto::reason::ReasonCode::Success
                    };
                    actions.push(Action::Send(Packet::Pubrel(mqtt_proto::packet::Pubrel {
                        packet_id: pid,
                        reason,
                        props: Properties::new(),
                    })));
                }
            }
        }
    }

    pub(super) fn handle_pubcomp(
        &mut self,
        comp: mqtt_proto::packet::Pubcomp,
        now: Instant,
        actions: &mut Vec<Action>,
    ) {
        let pid = comp.packet_id;
        match self.outbound.get(&pid).map(|entry| entry.state.phase) {
            Some(OutboundPhase::AwaitingPubcomp) => {
                self.complete_outbound_ack(pid, comp.reason, &comp.props, actions, now);
            }
            Some(_) => {
                actions.push(Action::Close(CloseReason::ProtocolError));
            }
            None => {
                if self.outbound.contains_key(&pid) {
                    actions.push(Action::Close(CloseReason::ProtocolError));
                } else {
                    // Stale or duplicate acknowledgements are counted but do not close the connection.
                    self.unknown_acks = self.unknown_acks.wrapping_add(1);
                }
            }
        }
    }

    fn complete_outbound_ack(
        &mut self,
        pid: PacketId,
        reason: mqtt_proto::reason::ReasonCode,
        props: &Properties,
        actions: &mut Vec<Action>,
        now: Instant,
    ) {
        let Some(entry) = self.outbound.remove(&pid) else {
            return;
        };
        self.outbound_bytes = self.outbound_bytes.saturating_sub(entry.bytes);
        self.send_available = self
            .send_available
            .saturating_add(1)
            .min(self.initial_quota());
        actions.push(Action::Persist(PersistRecord::ClearOutbound(pid)));
        if (reason as u8) < 0x80 {
            actions.push(Action::Notify(SessionNotice::Published {
                packet_id: Some(pid),
                message: self.to_delivery(&entry.state.publish),
            }));
        } else {
            let reason_string = match props.get(mqtt_proto::properties::PropertyId::ReasonString) {
                Some(mqtt_proto::properties::Property::ReasonString(value)) => Some(value.clone()),
                _ => None,
            };
            actions.push(Action::Notify(SessionNotice::PublishRejected {
                packet_id: pid,
                reason,
                reason_string,
            }));
        }
        self.drain_queue(actions, now);
    }
}
